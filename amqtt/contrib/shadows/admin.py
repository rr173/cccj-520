"""Local administration operations for the SQLite device-shadow deployment.

This module adds two operator-facing capabilities on top of the existing
append-only :class:`~amqtt.contrib.shadows.models.Shadow` history:

* **rollback points** - named, group snapshots of the *desired* settings of a
  set of already existing shadows, taken at a single committed point in time;
* **online history compaction** - reclaiming disk space occupied by shadow
  history that is no longer needed, without stopping MQTT traffic.

All operations are plain SQLite transactions (WAL mode, ``synchronous=FULL``),
so they are atomic with respect to crashes: a transaction is either fully
committed or fully absent after recovery.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, is_dataclass
import json
import logging
import pathlib
import time
from typing import Any
import uuid

import aiosqlite
from sqlalchemy import JSON, ForeignKey, Integer, MetaData, String, UniqueConstraint, delete, func, select
from sqlalchemy.dialects import sqlite as sa_sqlite
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import Mapped, mapped_column, relationship
from sqlalchemy.schema import CreateIndex, CreateTable

from amqtt.contrib.shadows.models import Shadow, ShadowBase, sync_shadow_base
from amqtt.contrib.shadows.states import StateDocument

# configure_sqlite_engine / ensure_incremental_vacuum are re-exported for
# backwards compatibility (they moved to amqtt.contrib.shadows.storage but
# remain importable from here).
from amqtt.contrib.shadows.storage import (  # pylint: disable=unused-import
    LocalShadowStorage,
    ShadowStorageRouter,
    configure_sqlite_engine as configure_sqlite_engine,
    ensure_incremental_vacuum as ensure_incremental_vacuum,
    native_sqlite_path,
    sqlite_path_from_engine,
)

logger = logging.getLogger(__name__)


class RollbackError(Exception):
    """Base class for rollback-point administration errors."""

    code = 500


class UnknownRollbackPointError(RollbackError):
    """Raised when an operation references a rollback point that does not exist."""

    code = 404

    def __init__(self, name: str) -> None:
        super().__init__(f"rollback point '{name}' not found")
        self.name = name


class DuplicateRollbackPointError(RollbackError):
    """Raised when registering a rollback point whose name is already taken."""

    code = 409

    def __init__(self, name: str) -> None:
        super().__init__(f"rollback point '{name}' already exists")
        self.name = name


class RollbackTargetNotFoundError(RollbackError):
    """Raised when a rollback point references a shadow that does not exist."""

    code = 404

    def __init__(self, device_id: str, shadow_name: str) -> None:
        super().__init__(f"shadow '{device_id}/{shadow_name}' not found")
        self.device_id = device_id
        self.shadow_name = shadow_name


class CompactionInProgressError(RollbackError):
    """Raised when a second compaction is started while one is still running."""

    code = 409

    def __init__(self) -> None:
        super().__init__("shadow history compaction is already in progress")


class MergeError(Exception):
    """Base class for database-merge administration errors."""

    code = 500


class MergeInProgressError(MergeError):
    """Raised when a second merge is started while one is still running."""

    code = 409

    def __init__(self) -> None:
        super().__init__("shadow database merge is already in progress")


class MergeBusyError(MergeError):
    """Raised when a merge cannot start because compaction is running."""

    code = 409

    def __init__(self) -> None:
        super().__init__("shadow history compaction is in progress")


class MergeValidationError(MergeError):
    """Raised for malformed merge requests (bad target, missing site, ...)."""

    code = 400


class MergeConflictError(MergeError):
    """Raised when source and target hold different records for one key."""

    code = 409


class MergePreconditionError(MergeError):
    """Raised when the target database is not ready to receive a merge."""

    code = 409


# ---------------------------------------------------------------------------
# Schema migration: pre-'site' databases are rebuilt in place.
# ---------------------------------------------------------------------------

_MIGRATED_TABLES = ("shadows_shadow", "shadows_rollback_point")


async def _table_columns(conn: aiosqlite.Connection, table: str) -> list[str] | None:
    """Return the column names of *table*, or ``None`` if it does not exist."""
    async with conn.execute(f"PRAGMA table_info({table})") as cursor:
        rows = await cursor.fetchall()
    if not rows:
        return None
    return [str(row[1]) for row in rows]


def _renamed_create_table_ddl(table: str, temporary_name: str) -> str:
    """Render the current CREATE TABLE DDL of *table* under a different name."""
    metadata = MetaData()
    clone = ShadowBase.metadata.tables[table].to_metadata(metadata, name=temporary_name)
    return str(CreateTable(clone).compile(dialect=sa_sqlite.dialect()))


def _index_ddls(table: str) -> list[str]:
    """Render CREATE INDEX statements for the explicit indexes of *table*."""
    return [
        str(CreateIndex(index).compile(dialect=sa_sqlite.dialect()))
        for index in ShadowBase.metadata.tables[table].indexes
    ]


async def migrate_shadow_schema(db_path: str, site: str) -> None:
    """Rebuild legacy (pre-``site``) shadow tables, tagging rows with *site*.

    SQLite cannot alter table constraints, so each legacy table is rebuilt:
    create the new-schema table under a temporary name, copy every row with
    the configured site, drop the legacy table and rename the new one. The
    whole rebuild runs in a single transaction with foreign keys temporarily
    disabled (dropping the legacy rollback-point table would otherwise
    cascade-delete its entries), so a crash leaves either the untouched
    legacy schema or the fully migrated one.

    Databases that are already current - or empty - are left alone.
    """
    async with aiosqlite.connect(db_path, isolation_level=None) as conn:
        await conn.execute("PRAGMA busy_timeout=30000")
        await conn.execute("PRAGMA foreign_keys=OFF")
        try:
            # BEGIN IMMEDIATE takes the write lock up front: a concurrently
            # starting second process either waits or sees the finished
            # migration when it re-checks inside its own transaction.
            await conn.execute("BEGIN IMMEDIATE")
            try:
                migrated = False
                for table in _MIGRATED_TABLES:
                    columns = await _table_columns(conn, table)
                    if columns is None or "site" in columns:
                        continue
                    temporary = f"{table}_sitemigration"
                    await conn.execute(_renamed_create_table_ddl(table, temporary))
                    column_list = ", ".join(f'"{column}"' for column in columns)
                    await conn.execute(
                        f'INSERT INTO {temporary} ("site", {column_list}) '  # noqa: S608
                        f"SELECT :site, {column_list} FROM {table}",
                        {"site": site},
                    )
                    await conn.execute(f"DROP TABLE {table}")
                    await conn.execute(f"ALTER TABLE {temporary} RENAME TO {table}")
                    for index_ddl in _index_ddls(table):
                        await conn.execute(index_ddl)
                    migrated = True
                if migrated:
                    logger.info("migrated shadow schema of %s to site-aware layout ('%s')", db_path, site)
                await conn.execute("COMMIT")
            except Exception:
                await conn.execute("ROLLBACK")
                raise
        finally:
            await conn.execute("PRAGMA foreign_keys=ON")


async def ensure_shadow_schema(engine: AsyncEngine, site: str) -> None:
    """Create the current schema, migrating legacy tables if present.

    *site* is the identity existing rows receive when a legacy database is
    migrated; it is ignored for databases that are already current.
    """
    db_path = sqlite_path_from_engine(engine)
    if db_path is not None:
        await migrate_shadow_schema(db_path, site)
    async with engine.begin() as conn:
        await sync_shadow_base(conn)


async def _native_size_info(conn: aiosqlite.Connection) -> tuple[int, int]:
    async with conn.execute("PRAGMA page_size") as cursor:
        row = await cursor.fetchone()
        page_size = int(row[0]) if row else 4096
    async with conn.execute("PRAGMA freelist_count") as cursor:
        row = await cursor.fetchone()
        freelist = int(row[0]) if row else 0
    return page_size, freelist


async def _native_reclaim_space(conn: aiosqlite.Connection) -> None:
    """Shrink the database file after history deletion (native connection).

    ``incremental_vacuum`` can only return free pages that happen to sit at the
    tail of the file. After deleting interleaved history rows, free pages are
    scattered among retained snapshot rows, so a full ``VACUUM`` rebuild is
    required to actually return the space. It is cheap here because the live
    data is small, and a freshly opened connection keeps it outside any
    transaction. Device writers block on ``busy_timeout`` (rather than fail)
    for the brief duration of the rebuild and then complete normally.
    """
    await conn.execute("VACUUM")
    await conn.commit()


async def _native_wal_checkpoint(conn: aiosqlite.Connection) -> bool:
    for _ in range(10):
        async with conn.execute("PRAGMA wal_checkpoint(TRUNCATE)") as cursor:
            row = await cursor.fetchone()
        # Columns: busy, WAL frames, checkpointed frames.
        if row is None:
            return False
        if int(row[0]) == 0:
            return True
    return False


# ---------------------------------------------------------------------------
# ORM models
# ---------------------------------------------------------------------------

class RollbackPoint(ShadowBase):
    """A named group snapshot of desired shadow settings."""

    __tablename__ = "shadows_rollback_point"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    # Site identity of the broker that owns this point; names and sequence
    # numbers are unique per site, so merged databases keep both sites'
    # rollback points independent.
    site: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    # Monotonic registration sequence so listing order is stable even when
    # several points are created within the same second.
    seq: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    created_at: Mapped[int] = mapped_column(Integer, nullable=False, default=lambda: int(time.time()))

    __table_args__ = (
        UniqueConstraint("site", "seq", name="uq_site_seq"),
        UniqueConstraint("site", "name", name="uq_site_name"),
    )

    entries: Mapped[list[RollbackPointEntry]] = relationship(
        back_populates="rollback_point",
        cascade="all, delete-orphan",
        lazy="selectin",
    )


class RollbackPointEntry(ShadowBase):
    """One shadow's desired-state snapshot inside a rollback point."""

    __tablename__ = "shadows_rollback_entry"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    rollback_point_id: Mapped[str] = mapped_column(
        String(36),
        ForeignKey("shadows_rollback_point.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    device_id: Mapped[str] = mapped_column(String(128), nullable=False)
    shadow_name: Mapped[str] = mapped_column(String(128), nullable=False)
    # Version of the shadow that was current when the snapshot was taken.
    source_version: Mapped[int] = mapped_column(Integer, nullable=False)
    # Full desired document (state + metadata) exactly as registered.
    desired_document: Mapped[dict[str, Any]] = mapped_column("desired_document", JSON, nullable=False, default=dict)

    rollback_point: Mapped[RollbackPoint] = relationship(back_populates="entries")


class AdminOpLog(ShadowBase):
    """Append-only administration operation log (audit / crash marker)."""

    __tablename__ = "shadows_admin_oplog"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    op: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    rollback_point: Mapped[str | None] = mapped_column(String(255), nullable=True)
    detail: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    created_at: Mapped[int] = mapped_column(Integer, nullable=False, default=lambda: int(time.time()))


# ---------------------------------------------------------------------------
# DTOs
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class RollbackPointSummary:
    name: str
    created_at: int
    shadows: list[tuple[str, str]]
    source_versions: dict[tuple[str, str], int]


@dataclass(frozen=True)
class RollbackPointDetail(RollbackPointSummary):
    documents: dict[tuple[str, str], dict[str, Any]]


@dataclass
class CompactionResult:
    deleted_versions: int
    reclaimed_bytes: int
    wal_checkpointed: bool
    total_bytes_after: int


# ---------------------------------------------------------------------------
# Administration service
# ---------------------------------------------------------------------------

class ShadowAdminService:
    """Rollback-point and compaction operations bound to a shadow storage."""

    def __init__(
        self,
        session_maker: async_sessionmaker[AsyncSession] | None = None,
        engine: AsyncEngine | None = None,
        *,
        storage: ShadowStorageRouter | LocalShadowStorage | None = None,
    ) -> None:
        if storage is None:
            if session_maker is None or engine is None:
                msg = "ShadowAdminService requires either storage or session_maker + engine"
                raise TypeError(msg)
            storage = LocalShadowStorage(session_maker, engine)
        self._storage = storage
        self._site = storage.site

    # Backwards-compatible accessors: operations always resolve the *current*
    # engine/session maker through the storage, so a runtime database switch
    # (merge) is picked up immediately.
    @property
    def _session_maker(self) -> async_sessionmaker[AsyncSession]:
        return self._storage.session_maker

    @property
    def _engine(self) -> AsyncEngine:
        return self._storage.engine

    @property
    def _compacting(self) -> bool:
        return self._storage.compacting

    @_compacting.setter
    def _compacting(self, value: bool) -> None:
        self._storage.compacting = value

    # -- helpers -----------------------------------------------------------

    @staticmethod
    def _summary(point: RollbackPoint) -> RollbackPointSummary:
        shadows = [(e.device_id, e.shadow_name) for e in point.entries]
        versions = {(e.device_id, e.shadow_name): e.source_version for e in point.entries}
        return RollbackPointSummary(
            name=point.name,
            created_at=point.created_at,
            shadows=shadows,
            source_versions=versions,
        )

    async def _get_point(self, session: AsyncSession, name: str, *, for_update: bool = False) -> RollbackPoint:
        stmt = select(RollbackPoint).where(
            RollbackPoint.site == self._site,
            RollbackPoint.name == name,
        )
        if for_update:
            # No-op rendering on SQLite, kept for portability on other backends.
            stmt = stmt.with_for_update()
        result = await session.execute(stmt)
        point = result.scalar_one_or_none()
        if point is None:
            raise UnknownRollbackPointError(name)
        return point

    async def _next_seq(self, session: AsyncSession) -> int:
        result = await session.execute(
            select(func.coalesce(func.max(RollbackPoint.seq), 0)).where(
                RollbackPoint.site == self._site
            )
        )
        return int(result.scalar_one()) + 1

    # -- rollback point registration / query / delete ----------------------

    async def register_rollback_point(
        self,
        name: str,
        shadows: list[tuple[str, str]],
    ) -> RollbackPointSummary:
        """Register *shadows'* current desired settings under *name*.

        All snapshots are taken inside one transaction, so the whole group
        reflects a single committed point in time.
        """
        if not name:
            msg = "rollback point name must not be empty"
            raise RollbackError(msg)
        if not shadows:
            msg = "at least one shadow must be provided"
            raise RollbackError(msg)

        # Deduplicate while preserving order.
        seen: set[tuple[str, str]] = set()
        unique_shadows: list[tuple[str, str]] = []
        for key in shadows:
            if key not in seen:
                seen.add(key)
                unique_shadows.append(key)

        async with self._storage.write_permit(), self._session_maker() as session, session.begin():
            existing = await session.execute(
                select(RollbackPoint).where(
                    RollbackPoint.site == self._site,
                    RollbackPoint.name == name,
                )
            )
            if existing.scalar_one_or_none() is not None:
                raise DuplicateRollbackPointError(name)

            entries: list[RollbackPointEntry] = []
            for device_id, shadow_name in unique_shadows:
                latest = await Shadow.latest_version(session, device_id, shadow_name, self._site)
                if latest is None:
                    raise RollbackTargetNotFoundError(device_id, shadow_name)
                doc = latest.state
                entries.append(
                    RollbackPointEntry(
                        device_id=device_id,
                        shadow_name=shadow_name,
                        source_version=latest.version,
                        desired_document={
                            "state": {"desired": _jsonable(doc.state.desired)},
                            "metadata": {"desired": _jsonable(doc.metadata.desired)},
                        },
                    )
                )

            point = RollbackPoint(
                site=self._site,
                name=name,
                seq=await self._next_seq(session),
                entries=entries,
            )
            session.add(point)
            session.add(
                AdminOpLog(
                    op="register",
                    status="committed",
                    rollback_point=name,
                    detail={"shadows": [list(key) for key in unique_shadows]},
                )
            )
            await session.flush()
            summary = self._summary(point)
        return summary

    async def list_rollback_points(self) -> list[RollbackPointSummary]:
        async with self._session_maker() as session, session.begin():
            # The monotonic seq column reflects true registration order.
            result = await session.execute(
                select(RollbackPoint)
                .where(RollbackPoint.site == self._site)
                .order_by(RollbackPoint.seq)
            )
            return [self._summary(point) for point in result.scalars().all()]

    async def get_rollback_point(self, name: str) -> RollbackPointDetail:
        async with self._session_maker() as session, session.begin():
            point = await self._get_point(session, name)
            summary = self._summary(point)
            documents = {
                (e.device_id, e.shadow_name): e.desired_document for e in point.entries
            }
            return RollbackPointDetail(
                name=summary.name,
                created_at=summary.created_at,
                shadows=summary.shadows,
                source_versions=summary.source_versions,
                documents=documents,
            )

    async def delete_rollback_point(self, name: str) -> None:
        async with self._storage.write_permit(), self._session_maker() as session, session.begin():
            point = await self._get_point(session, name, for_update=True)
            await session.delete(point)
            session.add(
                AdminOpLog(
                    op="delete",
                    status="committed",
                    rollback_point=name,
                    detail={},
                )
            )

    # -- rollback application ---------------------------------------------

    async def apply_rollback_point(self, name: str) -> dict[tuple[str, str], int]:
        """Restore the group's desired settings as one atomic commit.

        * desired settings are replaced wholesale with the registered content
          (fields added afterwards are removed);
        * reported state is left untouched, including overlapping reports;
        * every touched shadow gets a strictly increasing version number.

        Either the whole group is restored in one transaction or nothing at
        all changes.
        """
        async with self._storage.write_permit(), self._session_maker() as session, session.begin():
            point = await self._get_point(session, name, for_update=True)

            new_versions: dict[tuple[str, str], int] = {}
            for entry in point.entries:
                latest = await Shadow.latest_version(session, entry.device_id, entry.shadow_name, self._site)
                if latest is None:
                    # The shadow existed at registration time and must still
                    # exist; its latest row is never removed by compaction.
                    raise RollbackTargetNotFoundError(entry.device_id, entry.shadow_name)

                current = latest.state
                registered = entry.desired_document
                restored_desired = registered.get("state", {}).get("desired", {})
                restored_desired_meta = registered.get("metadata", {}).get("desired", {})

                # Replace (not merge) the desired section so fields added after
                # registration are removed. Reported is preserved verbatim.
                restored = StateDocument.from_dict(
                    {
                        "state": {
                            "desired": restored_desired,
                            "reported": _jsonable(current.state.reported),
                        }
                    }
                )
                # Keep the timestamps recorded at registration / report time
                # rather than stamping every key with the rollback time.
                restored.metadata.desired.clear()
                restored.metadata.desired.update(_restore_meta(restored_desired_meta))
                restored.metadata.reported.clear()
                restored.metadata.reported.update(_jsonable(current.metadata.reported))

                # Inserting a brand-new Shadow row yields the next version via
                # the existing before_insert listener; versions never go back.
                new_shadow = Shadow(
                    site=self._site,
                    device_id=entry.device_id,
                    name=entry.shadow_name,
                )
                new_shadow.state = restored
                session.add(new_shadow)
                await session.flush()
                new_versions[entry.device_id, entry.shadow_name] = new_shadow.version

            session.add(
                AdminOpLog(
                    op="apply",
                    status="committed",
                    rollback_point=name,
                    detail={"new_versions": {f"{d}/{n}": v for (d, n), v in new_versions.items()}},
                )
            )
        return new_versions

    # -- online history compaction ----------------------------------------

    async def compact_shadow_history(
        self,
        *,
        batch_size: int = 512,
        progress_cb: Any | None = None,
    ) -> CompactionResult:
        """Delete unneeded shadow history and reclaim the disk space.

        The newest row of every shadow is always retained (it is the live
        state). Any row captured by a rollback point is retained as well.
        Everything else is deleted in small, short-lived transactions so that
        device MQTT updates keep completing while compaction runs.

        The delete set is computed in a **single query snapshot**: on
        aiosqlite, separate SELECTs of one session are *not* one transaction
        (each runs in autocommit), so computing protection and candidates in
        separate queries could delete a live row committed in between. A row
        that is history at snapshot time can never become protected later -
        rollback points only ever reference the then-latest row - and rows
        committed after the snapshot are simply left for the next compaction.

        Afterwards the WAL is checkpointed and the database is shrunk with
        ``incremental_vacuum`` so the reclaimed space is returned to the OS.

        Compaction is database-wide: after a merge it reclaims history of
        every site stored in the database. It never runs concurrently with a
        merge of this broker's storage (and vice versa).
        """
        if self._compacting:
            raise CompactionInProgressError
        if self._storage.merging:
            raise MergeInProgressError
        self._compacting = True
        deleted_total = 0
        reclaimed_total = 0
        try:
            db_path = native_sqlite_path(self._engine)
            async with aiosqlite.connect(db_path) as info_conn:
                page_size, freelist_before = await _native_size_info(info_conn)

            async with self._session_maker() as session, session.begin():
                candidate_ids = [
                    row[0]
                    for row in (
                        await session.execute(
                            select(Shadow.id)
                            .where(~Shadow.id.in_(self._protected_ids_select()))
                            .order_by(Shadow.device_id, Shadow.name, Shadow.version)
                        )
                    ).all()
                ]

            while candidate_ids:
                batch, candidate_ids = candidate_ids[:batch_size], candidate_ids[batch_size:]
                async with self._session_maker() as session, session.begin():
                    await session.execute(delete(Shadow).where(Shadow.id.in_(batch)))
                deleted_total += len(batch)
                if progress_cb is not None:
                    await _maybe_await(progress_cb(deleted_total))

            # VACUUM-style maintenance statements are illegal inside a
            # transaction and fail if any cursor is still active on the same
            # connection. Use dedicated, short-lived native connections: one
            # pristine connection for VACUUM, another for checkpoint / sizing.
            async with aiosqlite.connect(db_path) as vacuum_conn:
                await _native_reclaim_space(vacuum_conn)

            async with aiosqlite.connect(db_path) as maint_conn:
                await maint_conn.execute("PRAGMA busy_timeout=30000")
                wal_checkpointed = await _native_wal_checkpoint(maint_conn)
                page_size, freelist_after = await _native_size_info(maint_conn)
                reclaimed_total = max(0, (freelist_before - freelist_after) * page_size)

            total_bytes = self.database_files_total_bytes()
            return CompactionResult(
                deleted_versions=deleted_total,
                reclaimed_bytes=reclaimed_total,
                wal_checkpointed=wal_checkpointed,
                total_bytes_after=total_bytes,
            )
        finally:
            self._compacting = False

    @staticmethod
    def _protected_ids_select() -> Any:
        """Build a SELECT of the ids of every shadow row that must survive.

        Protected are the newest row of every shadow (its live state) and
        every row referenced by a rollback entry; the site of a rollback
        entry comes from its parent rollback point. Used as a subquery so the
        whole delete-set computation happens in one statement/snapshot.
        """
        latest_subq = (
            select(
                func.max(Shadow.version).label("max_version"),
                Shadow.site,
                Shadow.device_id,
                Shadow.name,
            )
            .group_by(Shadow.site, Shadow.device_id, Shadow.name)
            .subquery()
        )
        latest_ids = select(Shadow.id).join(
            latest_subq,
            (Shadow.site == latest_subq.c.site)
            & (Shadow.device_id == latest_subq.c.device_id)
            & (Shadow.name == latest_subq.c.name)
            & (Shadow.version == latest_subq.c.max_version),
        )
        referenced_ids = (
            select(Shadow.id)
            .join(
                RollbackPointEntry,
                (Shadow.device_id == RollbackPointEntry.device_id)
                & (Shadow.name == RollbackPointEntry.shadow_name)
                & (Shadow.version == RollbackPointEntry.source_version),
            )
            .join(
                RollbackPoint,
                (RollbackPointEntry.rollback_point_id == RollbackPoint.id)
                & (Shadow.site == RollbackPoint.site),
            )
        )
        return latest_ids.union(referenced_ids)

    def database_files_total_bytes(self) -> int:
        """Sum lengths of every SQLite-related file used by this feature."""
        db_path = sqlite_path_from_engine(self._engine)
        if db_path is None or not pathlib.Path(db_path).exists():
            return 0
        total = 0
        for suffix in ("", "-wal", "-shm", "-journal"):
            candidate = db_path + suffix
            if pathlib.Path(candidate).exists():
                total += pathlib.Path(candidate).stat().st_size
        return total


# ---------------------------------------------------------------------------
# Small utilities
# ---------------------------------------------------------------------------

def _jsonable(value: Any) -> Any:
    """Convert MetaTimestamp dataclasses inside metadata into plain JSON."""
    if value.__class__.__name__ == "MetaTimestamp" and hasattr(value, "timestamp"):
        return {"timestamp": int(value.timestamp)}
    if isinstance(value, dict):
        return {key: _jsonable(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_jsonable(item) for item in value]
    return value


def _restore_meta(value: Any) -> Any:
    """Rebuild the nested MetaTimestamp structure from stored JSON metadata."""
    if isinstance(value, dict) and set(value.keys()) == {"timestamp"} and isinstance(value["timestamp"], int):
        from amqtt.contrib.shadows.states import MetaTimestamp

        return MetaTimestamp(timestamp=value["timestamp"])
    if isinstance(value, dict):
        return {key: _restore_meta(item) for key, item in value.items()}
    return value


async def _maybe_await(value: Any) -> None:
    if hasattr(value, "__await__"):
        await value


def dumps_result(payload: Any) -> bytes:
    """Encode an admin reply payload, tolerating dataclass structures."""
    return json.dumps(payload, default=_json_default, sort_keys=True).encode("utf-8")


def _json_default(obj: Any) -> Any:
    if isinstance(obj, RollbackPointSummary):
        data = {
            "name": obj.name,
            "created_at": obj.created_at,
            "shadows": [list(key) for key in obj.shadows],
            "source_versions": {f"{d}/{n}": v for (d, n), v in obj.source_versions.items()},
        }
        if isinstance(obj, RollbackPointDetail):
            data["documents"] = {f"{d}/{n}": doc for (d, n), doc in obj.documents.items()}
        return data
    if isinstance(obj, CompactionResult):
        return {
            "deleted_versions": obj.deleted_versions,
            "reclaimed_bytes": obj.reclaimed_bytes,
            "wal_checkpointed": obj.wal_checkpointed,
            "total_bytes_after": obj.total_bytes_after,
        }
    if isinstance(obj, tuple):
        return list(obj)
    if is_dataclass(obj) and not isinstance(obj, type):
        # Plain-data dataclasses (e.g. MergeResult) serialize field-by-field.
        return asdict(obj)
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")
