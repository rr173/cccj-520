# Device Shadow Administration: Rollback Points and Online Compaction

The shadow plugin stores every update as an append-only version row in the
SQLite shadow database. Two local administration capabilities are built on top
of that history:

* **named group rollback points** for recording and restoring a whole set of
  desired settings at a single committed point in time;
* **online history compaction** for reclaiming the disk space occupied by
  shadow versions that are no longer needed, without stopping device traffic.

Both capabilities live in the same database as the device shadows and are
fully transactional (WAL journal, `synchronous=FULL`), so a crash can never
leave a partially applied rollback or a corrupted rollback point.

## Configuration

Load the administration plugin next to the regular shadow plugin. Both point
at the same SQLite file:

```python
config = {
    "listeners": {"default": {"type": "tcp", "bind": "0.0.0.0:1883"}},
    "plugins": {
        "amqtt.plugins.authentication.AnonymousAuthPlugin": {"allow_anonymous": True},
        "amqtt.contrib.shadows.ShadowPlugin": {
            "connection": "sqlite+aiosqlite:///shadows.db",
        },
        "amqtt.contrib.shadows.ShadowAdminPlugin": {
            "connection": "sqlite+aiosqlite:///shadows.db",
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
rejected with code 409.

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
* both rollback points can be queried and applied, and device reports keep
  being accepted after restart.
