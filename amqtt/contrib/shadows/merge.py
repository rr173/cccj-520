"""Online merge of one site's shadow database into another site's database.

The merge runs on the **source** broker while both brokers keep serving MQTT
traffic:

1. **Pre-flight checks** - the source broker must have a non-empty ``site``
   configured, the target must be a file-backed SQLite database with the
   current (site-aware) schema, and no key may exist in both databases with
   different content (that would mean two deployments share a site identity).
2. **Bulk copy** - all shadow history and rollback points are copied in
   small, short-lived write transactions (``INSERT OR IGNORE``), so device
   updates on *both* sites keep completing within their latency budget.
3. **Final phase** - behind the storage write permit (which blocks every
   in-process shadow writer) and a fence connection holding the source write
   lock (which blocks any external writer), the remaining rows are copied
   with an anti-join and verified conflict-free. Because WAL does not commit
   atomically across two databases, the phase commits two ordered
   transactions: first the delta copy and the ``merge_received`` marker to
   the target, then the ``merged_away`` marker to the source. Every crash
   window is safe: before the first commit the source stays authoritative,
   between the two the merge is simply run again, and after the second the
   redirect marker heals the restart.
4. **Flip** - the broker's storage is switched to the target connection.
   Existing MQTT connections stay up; subsequent reads and writes of this
   site go to the merged database with versions continuing strictly
   increasing, because the whole version history came along.

The operation is idempotent: rows are keyed by stable identities and copied
with ``INSERT OR IGNORE``, so re-running a failed or completed merge is
safe. Device state and versions are never modified by the copy itself.

After a successful merge the source database file is no longer used and can
be decommissioned. Should the broker restart with a stale configuration
pointing at the old file, the committed ``merged_away`` marker redirects it
to the merge target automatically.
"""

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass
import json
import logging
from pathlib import Path
import time
from typing import Any

import aiosqlite
from sqlalchemy import desc, select
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from amqtt.contrib.shadows.admin import (
    AdminOpLog,
    MergeBusyError,
    MergeConflictError,
    MergeInProgressError,
    MergePreconditionError,
    MergeValidationError,
    _table_columns,
)
from amqtt.contrib.shadows.models import sync_shadow_base
from amqtt.contrib.shadows.storage import (
    ShadowStorageRouter,
    configure_sqlite_engine,
    sqlite_path_from_connection,
    sqlite_path_from_engine,
)

logger = logging.getLogger(__name__)

MERGED_AWAY_OP = "merged_away"
MERGE_RECEIVED_OP = "merge_received"

# table -> (copied columns, conflict key columns)
_MERGE_TABLES: dict[str, tuple[list[str], list[str]]] = {
    "shadows_shadow": (
        ["id", "site", "device_id", "name", "version", "state", "created_at"],
        ["site", "device_id", "name", "version"],
    ),
    "shadows_rollback_point": (
        ["id", "site", "seq", "name", "created_at"],
        ["site", "name"],
    ),
    "shadows_rollback_entry": (
        ["id", "rollback_point_id", "device_id", "shadow_name", "source_version", "desired_document"],
        ["id"],
    ),
}

# Content compared to decide whether a key collision is a harmless duplicate
# of an earlier (partial) merge or a genuine site-identity conflict.
_CONFLICT_COMPARE_COLUMNS: dict[str, list[str]] = {
    "shadows_shadow": ["id", "state", "created_at"],
    "shadows_rollback_point": ["id", "seq", "created_at"],
    "shadows_rollback_entry": [
        "rollback_point_id",
        "device_id",
        "shadow_name",
        "source_version",
        "desired_document",
    ],
}


@dataclass
class MergeResult:
    """Outcome of a successful merge (also the MQTT reply payload)."""

    site: str
    source: str
    target: str
    shadow_versions_copied: int
    rollback_points_copied: int
    rollback_entries_copied: int
    already_merged: bool
    duration_ms: int


async def read_merged_away_target(engine: AsyncEngine) -> str | None:
    """Return the merge target recorded in this database, if it was merged.

    Used at broker startup: a database that was merged into another one
    redirects the broker to the merge target, so a stale configuration can
    never resurrect the old database.
    """
    async with engine.connect() as conn:
        result = await conn.execute(
            select(AdminOpLog.detail)
            .where(AdminOpLog.op == MERGED_AWAY_OP, AdminOpLog.status == "committed")
            .order_by(desc(AdminOpLog.id))
            .limit(1)
        )
        row = result.first()
    if row is None:
        return None
    target = row[0].get("target")
    return target if isinstance(target, str) and target else None


async def ensure_merge_target(db_path: str) -> None:
    """Make sure the merge target exists and has the current schema.

    A missing/empty file is initialized with the current schema. A database
    whose shadow table predates the site-aware layout is rejected: only the
    target *broker* may backfill its rows with its own site, so it must be
    restarted on the current version first.
    """
    async with aiosqlite.connect(db_path, isolation_level=None) as conn:
        columns = await _table_columns(conn, "shadows_shadow")
    if columns is None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        configure_sqlite_engine(engine)
        try:
            async with engine.begin() as conn:
                await sync_shadow_base(conn)
        finally:
            await engine.dispose()
        return
    if "site" not in columns:
        msg = (
            "merge target database schema predates site support; "
            "restart the target broker on the current version first"
        )
        raise MergePreconditionError(msg)


class ShadowMergeService:
    """Merge this broker's shadow database into another site's database."""

    def __init__(self, storage: ShadowStorageRouter) -> None:
        self._storage = storage
        self.last_result: MergeResult | None = None
        self.last_error: str | None = None

    async def merge_into(
        self,
        target_connection: str,
        *,
        batch_size: int = 512,
        progress_cb: Any | None = None,
    ) -> MergeResult:
        """Merge the current database into *target_connection* and switch over.

        The reply of this coroutine is the authoritative merge result: when
        it resolves, the source database is fully merged and this broker
        reads and writes the target database from then on.
        """
        storage = self._storage
        if storage.merging:
            raise MergeInProgressError
        if storage.compacting:
            raise MergeBusyError
        site = storage.site
        if not site:
            msg = "source broker must configure a non-empty 'site' before merging"
            raise MergeValidationError(msg)
        source_path = sqlite_path_from_engine(storage.engine)
        if source_path is None:
            msg = "merge requires a file-backed SQLite source database"
            raise MergeValidationError(msg)
        target_path = sqlite_path_from_connection(target_connection)
        if target_path is None:
            msg = f"merge target '{target_connection}' is not a file-backed SQLite connection"
            raise MergeValidationError(msg)

        if Path(source_path).resolve() == Path(target_path).resolve():
            if await self._already_received(site):
                result = MergeResult(
                    site=site,
                    source=storage.connection,
                    target=target_connection,
                    shadow_versions_copied=0,
                    rollback_points_copied=0,
                    rollback_entries_copied=0,
                    already_merged=True,
                    duration_ms=0,
                )
                self.last_result = result
                return result
            msg = "merge target is the database this broker already uses"
            raise MergeValidationError(msg)

        storage.merging = True
        started = time.monotonic()
        source_connection = storage.connection
        try:
            await ensure_merge_target(target_path)
            copied = await self._copy_and_switch(
                source_path, target_path, target_connection, site, batch_size, progress_cb
            )
        except Exception as exc:
            self.last_error = str(exc)
            raise
        else:
            result = MergeResult(
                site=site,
                source=source_connection,
                target=target_connection,
                shadow_versions_copied=copied["shadows_shadow"],
                rollback_points_copied=copied["shadows_rollback_point"],
                rollback_entries_copied=copied["shadows_rollback_entry"],
                already_merged=False,
                duration_ms=int((time.monotonic() - started) * 1000),
            )
            self.last_result = result
            self.last_error = None
            return result
        finally:
            storage.merging = False

    # -- helpers -----------------------------------------------------------

    async def _already_received(self, site: str) -> bool:
        """Check whether the current database already hosts a merge of *site*."""
        async with self._storage.engine.connect() as conn:
            result = await conn.execute(
                select(AdminOpLog.detail).where(
                    AdminOpLog.op == MERGE_RECEIVED_OP,
                    AdminOpLog.status == "committed",
                )
            )
            for (detail,) in result.all():
                if isinstance(detail, dict) and detail.get("source_site") == site:
                    return True
        return False

    async def _copy_and_switch(
        self,
        source_path: str,
        target_path: str,
        target_connection: str,
        site: str,
        batch_size: int,
        progress_cb: Any | None,
    ) -> dict[str, int]:
        copied = dict.fromkeys(_MERGE_TABLES, 0)
        async with aiosqlite.connect(target_path, isolation_level=None) as conn:
            await conn.execute("PRAGMA busy_timeout=30000")
            # FULL matches the durability contract of the broker engines:
            # the merge markers and copied rows are fsynced before the
            # success result is reported.
            await conn.execute("PRAGMA synchronous=FULL")
            await conn.execute("ATTACH DATABASE :source AS merge_src", {"source": source_path})
            try:
                # Refuse to write anything while a key collision proves the
                # two databases share a site identity with different content.
                await self._raise_on_conflicts(conn)

                # Bulk copy: short autocommitted write transactions, so the
                # target broker's own updates keep flowing between batches.
                for table, (columns, _keys) in _MERGE_TABLES.items():
                    copied[table] += await self._bulk_copy_table(
                        conn, table, columns, batch_size, progress_cb
                    )

                # Final phase: no in-process writer may commit to the source
                # while the delta is copied and the storage is switched.
                async with self._storage.write_permit():
                    # The fence connection holds the source write lock for the
                    # whole final phase, fencing off any external (non-plugin)
                    # writer. WAL does not commit atomically across two
                    # databases, so the final phase is two ordered
                    # transactions, each safe on its own:
                    #   T1 commits the delta copy + the received marker to the
                    #     target - after this the target holds everything;
                    #   T2 commits the merged_away marker to the source -
                    #     after this a restart redirects to the target.
                    # A crash before T1 leaves the source authoritative; a
                    # crash between T1 and T2 leaves the source authoritative
                    # (the merge is simply run again); a crash after T2 heals
                    # itself through the redirect marker.
                    async with aiosqlite.connect(source_path, isolation_level=None) as fence:
                        await fence.execute("PRAGMA busy_timeout=30000")
                        await fence.execute("PRAGMA synchronous=FULL")
                        await fence.execute("BEGIN IMMEDIATE")
                        try:
                            # Deferred BEGIN: BEGIN IMMEDIATE would try to
                            # lock *all* attached databases at once - including
                            # the source, which the fence already holds. With a
                            # deferred transaction the connection takes a WAL
                            # read snapshot of the source (compatible with the
                            # fence's write lock) and lazily takes the target
                            # write lock at the first INSERT.
                            await conn.execute("BEGIN")
                            try:
                                for table, (columns, keys) in _MERGE_TABLES.items():
                                    copied[table] += await self._copy_missing_rows(conn, table, columns, keys)
                                await self._raise_on_conflicts(conn)
                                now = int(time.time())
                                await conn.execute(
                                    "INSERT INTO shadows_admin_oplog "
                                    "(op, status, rollback_point, detail, created_at) "
                                    "VALUES (:op, 'committed', NULL, :detail, :now)",
                                    {
                                        "op": MERGE_RECEIVED_OP,
                                        "detail": json.dumps(
                                            {
                                                "source_site": site,
                                                "source": self._storage.connection,
                                                "merged_at": now,
                                            },
                                            sort_keys=True,
                                        ),
                                        "now": now,
                                    },
                                )
                                await conn.execute("COMMIT")
                            except Exception:
                                with contextlib.suppress(Exception):
                                    await conn.execute("ROLLBACK")
                                raise
                            try:
                                await fence.execute(
                                    "INSERT INTO shadows_admin_oplog "
                                    "(op, status, rollback_point, detail, created_at) "
                                    "VALUES (:op, 'committed', NULL, :detail, :now)",
                                    {
                                        "op": MERGED_AWAY_OP,
                                        "detail": json.dumps(
                                            {"site": site, "target": target_connection, "merged_at": now},
                                            sort_keys=True,
                                        ),
                                        "now": now,
                                    },
                                )
                                await fence.execute("COMMIT")
                            except Exception:
                                with contextlib.suppress(Exception):
                                    await fence.execute("ROLLBACK")
                                raise
                        finally:
                            with contextlib.suppress(Exception):
                                await fence.execute("ROLLBACK")
                    # The copy is durable; move this broker's storage over.
                    await self._storage.switch_to(target_connection)
            finally:
                await conn.execute("DETACH DATABASE merge_src")
        return copied

    @staticmethod
    async def _bulk_copy_table(
        conn: aiosqlite.Connection,
        table: str,
        columns: list[str],
        batch_size: int,
        progress_cb: Any | None,
    ) -> int:
        """Copy rows of *table* in rowid batches; misses nothing permanently.

        Rows inserted into the source between batches (or with rowids reused
        after a deletion) are picked up by the final anti-join pass.
        """
        column_list = ", ".join(columns)
        async with conn.execute(f"SELECT COALESCE(MAX(rowid), 0) FROM merge_src.{table}") as cursor:  # noqa: S608
            row = await cursor.fetchone()
        high_water = int(row[0]) if row else 0

        copied = 0
        low = 1
        while low <= high_water:
            high = low + batch_size - 1
            cursor = await conn.execute(
                f"INSERT OR IGNORE INTO {table} ({column_list}) "  # noqa: S608
                f"SELECT {column_list} FROM merge_src.{table} "
                "WHERE rowid BETWEEN :low AND :high",
                {"low": low, "high": high},
            )
            copied += max(cursor.rowcount, 0)
            low = high + 1
            # Let device updates on both brokers interleave between batches.
            await asyncio.sleep(0)
            if progress_cb is not None:
                await _maybe_await(progress_cb(table, copied))
        return copied

    @staticmethod
    async def _copy_missing_rows(
        conn: aiosqlite.Connection,
        table: str,
        columns: list[str],
        key_columns: list[str],
    ) -> int:
        """Copy every source row whose key is not yet in the target.

        The anti-join compares only the small key columns, so the final pass
        stays fast even though state documents are large.
        """
        column_list = ", ".join(columns)
        key_select = ", ".join(key_columns)
        key_join = " AND ".join(f"s.{key} = missing.{key}" for key in key_columns)
        prefixed_columns = ", ".join(f"s.{column}" for column in columns)
        cursor = await conn.execute(
            f"INSERT OR IGNORE INTO {table} ({column_list}) "  # noqa: S608
            f"SELECT {prefixed_columns} FROM merge_src.{table} s "
            "JOIN ("
            f"SELECT {key_select} FROM merge_src.{table} "
            "EXCEPT "
            f"SELECT {key_select} FROM {table}"
            f") missing ON {key_join}"
        )
        return max(cursor.rowcount, 0)

    @staticmethod
    async def _raise_on_conflicts(conn: aiosqlite.Connection) -> None:
        """Abort if any key exists in both databases with different content."""
        conflicts: dict[str, int] = {}
        for table, compare_columns in _CONFLICT_COMPARE_COLUMNS.items():
            key_columns = _MERGE_TABLES[table][1]
            key_join = " AND ".join(f"d.{key} = s.{key}" for key in key_columns)
            differs = " OR ".join(f"d.{column} != s.{column}" for column in compare_columns)
            async with conn.execute(
                f"SELECT COUNT(*) FROM merge_src.{table} s "  # noqa: S608
                f"JOIN {table} d ON {key_join} WHERE {differs}"
            ) as cursor:
                row = await cursor.fetchone()
            count = int(row[0]) if row else 0
            if count:
                conflicts[table] = count
        if conflicts:
            msg = (
                "source and target hold different records for the same keys "
                f"{conflicts}; configure a distinct 'site' identity before merging"
            )
            raise MergeConflictError(msg)


async def _maybe_await(value: Any) -> None:
    if hasattr(value, "__await__"):
        await value
