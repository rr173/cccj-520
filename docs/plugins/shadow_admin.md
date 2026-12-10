# Device Shadow Administration: Rollback Points, Online Compaction and Site Merge

The shadow plugin stores every update as an append-only version row in the
SQLite shadow database. Three local administration capabilities are built on
top of that history:

* **named group rollback points** for recording and restoring a whole set of
  desired settings at a single committed point in time;
* **online history compaction** for reclaiming the disk space occupied by
  shadow versions that are no longer needed, without stopping device traffic;
* **online site merge** for moving one site's whole shadow database into
  another site's database while both MQTT endpoints keep serving, so the old
  database can be decommissioned without dropping a single client connection.

All capabilities live in the same database as the device shadows and are
fully transactional (WAL journal, `synchronous=FULL`), so a crash can never
leave a partially applied rollback, a corrupted rollback point or a
half-copied merge.

## Configuration

Load the administration plugin next to the regular shadow plugin. Both point
at the same SQLite file and - in a multi-site deployment - share the same
`site` identity:

```python
config = {
    "listeners": {"default": {"type": "tcp", "bind": "0.0.0.0:1883"}},
    "plugins": {
        "amqtt.plugins.authentication.AnonymousAuthPlugin": {"allow_anonymous": True},
        "amqtt.contrib.shadows.ShadowPlugin": {
            "connection": "sqlite+aiosqlite:///shadows.db",
            "site": "east",
        },
        "amqtt.contrib.shadows.ShadowAdminPlugin": {
            "connection": "sqlite+aiosqlite:///shadows.db",
            "site": "east",
        },
        # Optional: restrict the $shadow-admin tree to operator accounts.
        "amqtt.contrib.shadows.ShadowAdminTopicAuthPlugin": {
            "operators": ["ops-console"],
        },
    },
}
```

The file database is automatically opened in WAL mode with
`synchronous=FULL`, `busy_timeout=30000` and incremental auto-vacuum.

### Site identity

Every shadow record and rollback point is tagged with the broker's `site`
(default `""`, which keeps single-site deployments unchanged) and all reads
and writes are scoped to it. Clients never see the tag: they keep using the
same `$shadow/<device_id>/<shadow_name>/...` topics, and each broker serves
its own site's records. Two sites can therefore share one database after a
merge while their same-named shadows stay independent records with
independent, strictly increasing version sequences.

When a broker with a configured `site` starts against a database written by
an older version, the existing rows are migrated to that site automatically
(in one transaction, at startup). Treat `site` as immutable once a database
has been created with it; the `site` of `ShadowPlugin` and
`ShadowAdminPlugin` of one broker must always match.

## MQTT administration API

All requests are published under `$shadow-admin`. Every request produces
exactly one reply on the matching `.../accepted` or `.../rejected` topic.
Rejected replies always carry an explicit numeric `code` and human readable
`message` (for example code **404** for an unknown rollback point).

### Register a rollback point

Topic: `$shadow-admin/rollback/register`

```json
{
  "name": "pre-maintenance",
  "shadows": [
    {"device_id": "device-alpha", "shadow_name": "cfg"},
    {"device_id": "device-bravo", "shadow_name": "cfg"}
  ]
}
```

The accepted reply describes the snapshot: the group members, the shadow
version each snapshot was taken from and the creation timestamp. All snapshots
are taken inside one transaction, so the group reflects a single committed
point in time. Registering a duplicate name is rejected with code 409;
referencing a shadow that does not exist is rejected with code 404.

Normal MQTT shadow updates continue unaffected afterwards, and a second point
can be registered after the changes, keeping both the pre- and post-change
points.

### List / get / delete

| Action   | Topic                              | Payload            |
|----------|------------------------------------|--------------------|
| List all | `$shadow-admin/rollback/list`      | `{}`               |
| Get one  | `$shadow-admin/rollback/get`       | `{"name": "..."}`  |
| Delete   | `$shadow-admin/rollback/delete`    | `{"name": "..."}`  |

The `get` reply additionally contains the stored desired document of every
member. Deleting a rollback point never deletes shadow history.

### Apply a rollback point

Topic: `$shadow-admin/rollback/apply` with `{"name": "pre-maintenance"}`.

The whole group is restored in **one transaction**:

* each member's `desired` section is replaced by the registered content, so
  desired fields added after registration are removed;
* the `reported` section is never touched, including reports overlapping keys
  that the rollback restores;
* every affected shadow receives a new, strictly increasing version number -
  versions never go backwards;
* devices retrieve the restored desired settings together with the latest
  reported state through the ordinary `$shadow/.../get` entry point.

If the commit cannot complete, the entire group is left untouched: an
unacknowledged rollback is either fully present or fully absent.

### Online compaction

Topic: `$shadow-admin/compact` (optional payload `{"batch_size": 512}`).

Compaction runs in the background while device MQTT updates keep completing.
It deletes, in short batch transactions, every shadow version that is neither
the current live row of a shadow nor a row captured by a rollback point. It
then checkpoints the WAL and shrinks the database file with
`incremental_vacuum`, returning the reclaimed space to the operating system.
Both rollback points registered before compaction remain queryable and
applicable afterwards. Starting a second compaction while one is running is
rejected with code 409. Compaction is database-wide: after a merge it
reclaims the history of every site stored in the database.

### Online site merge

Topic: `$shadow-admin/merge` with
`{"target": "sqlite+aiosqlite:////path/to/target.db", "batch_size": 512}`
(`batch_size` optional). Topic: `$shadow-admin/merge/status` reports whether
a merge is running plus the last result or error.

The merge moves **this broker's** whole shadow database - all shadow
versions and all rollback points, verbatim, with states and versions
untouched - into the target site's database, and then switches this broker
to the target database at runtime:

1. The request is validated: the broker must have a non-empty `site`
   configured, the target must be a file-backed SQLite database with the
   current schema (a missing file is initialized), and no shadow or rollback
   point may exist in both databases with different content - that would mean
   two deployments share a site identity and is rejected with code 409
   before anything is written.
2. All records are copied in small, short-lived transactions, so device
   updates on *both* sites keep completing within their latency budget.
3. A short final phase - guarded against in-process and external writers -
   copies the rows that changed during the bulk copy, verifies the copy is
   conflict-free and records the merge in the admin operation log of both
   databases, all in one transaction.
4. The broker's storage is switched to the target connection. Existing MQTT
   connections stay up; reads and writes of this site continue on the merged
   database with versions continuing strictly increasing, because the whole
   version history came along.

The `.../merge/accepted` reply is the authoritative result: site, source,
target, how many shadow versions / rollback points / entries were copied and
the duration. When it arrives, the old database file is no longer used and
can be decommissioned. The merge is idempotent - re-running it after a
failure or after completion is safe (a repeated merge reports
`"already_merged": true`) - and it never runs concurrently with a
compaction (each rejects the other with code 409).

After the merge, both brokers keep serving their own MQTT endpoints and
topics; each site's clients read and update their own site's records in the
shared database. Restarting either broker with only the shared database and
its deployment configuration (`connection` to the shared database, its own
`site`) reads back both sites' latest state. Should the merged broker
restart with a *stale* configuration still pointing at the old file, the
committed `merged_away` marker in that file redirects it to the merge target
automatically, so the retired database can never be resurrected by accident.

Note that the merge is initiated on the **source** broker (the site whose
database is being retired); the target broker needs no action and keeps
serving its own traffic throughout.

## Command line administration

The same operations are available locally against the database file, while the
broker is running or stopped:

```bash
python -m amqtt.contrib.shadows.admin_cli register shadows.db \
    --name pre-maintenance --shadow device-alpha/cfg --shadow device-bravo/cfg
python -m amqtt.contrib.shadows.admin_cli list shadows.db
python -m amqtt.contrib.shadows.admin_cli get shadows.db --name pre-maintenance
python -m amqtt.contrib.shadows.admin_cli apply shadows.db --name pre-maintenance
python -m amqtt.contrib.shadows.admin_cli delete shadows.db --name pre-maintenance
python -m amqtt.contrib.shadows.admin_cli compact shadows.db
```

## Crash behavior

Every state-changing operation ends in a single SQLite commit whose WAL
records are fsynced before the success reply is sent. After a forced
termination - even if the last disk write was only partially completed -
SQLite recovery therefore guarantees:

* every successfully registered rollback point is still present;
* every acknowledged shadow change is still present;
* an unacknowledged rollback is applied to the whole group or to none of it;
* a merge is either fully committed in both databases (including its
  operation-log markers) or leaves the source database untouched, ready to
  be merged again;
* both rollback points can be queried and applied, and device reports keep
  being accepted after restart.
