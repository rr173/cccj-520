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

import json
import logging
import os
import time
import uuid
from dataclasses import dataclass
from typing import Any

import aiosqlite
from sqlalchemy import JSON, ForeignKey, Integer, String, delete, event, func, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import Mapped, mapped_column, relationship

from amqtt.contrib.shadows.models import Shadow, ShadowBase
from amqtt.contrib.shadows.states import StateDocument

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


# ---------------------------------------------------------------------------
# Persistent durability configuration for SQLite file databases.
# ---------------------------------------------------------------------------

def configure_sqlite_engine(engine: AsyncEngine) -> None:
    """Force crash-safe WAL settings on an async SQLite engine.

    In-memory databases (used by some unit tests) are left untouched because
    WAL is not supported on them.
    """
    url_database = getattr(engine.url, "database", "") or ""
    is_memory = url_database in (":memory:", "")

    @event.listens_for(engine.sync_engine, "connect")
    def _set_sqlite_pragma(dbapi_connection: Any, _connection_record: Any) -> None:
        cursor = dbapi_connection.cursor()
        try:
            if is_memory:
                cursor.execute("PRAGMA foreign_keys=ON")
                return
            # auto_vacuum can only change while the database holds no tables,
            # so it must be issued before any DDL / journal-mode switch that
            # materializes the database.
            cursor.execute("PRAGMA auto_vacuum=INCREMENTAL")
            # WAL lets readers and the MQTT writer make progress while a
            # compaction transaction deletes old history.
            cursor.execute("PRAGMA journal_mode=WAL")
            # FULL: every commit fsyncs the WAL, so acknowledged updates and
            # registered rollback points survive SIGKILL / power loss.
            cursor.execute("PRAGMA synchronous=FULL")
            cursor.execute("PRAGMA foreign_keys=ON")
            # Writers wait for the write lock instead of failing immediately
            # when device updates and admin operations interleave.
            cursor.execute("PRAGMA busy_timeout=30000")
            cursor.execute("PRAGMA wal_autocheckpoint=1000")
        finally:
            cursor.close()


def _native_sqlite_path(engine: AsyncEngine) -> str:
    database = getattr(engine.url, "database", "") or ""
    if database in (":memory:", ""):
        msg = "native maintenance connection requires a file-backed SQLite database"
        raise RuntimeError(msg)
    return str(database)


async def ensure_incremental_vacuum(engine: AsyncEngine) -> None:
    """Enable incremental auto-vacuum on an already-created database.

    On an empty/new database the connect-time pragma is enough. A database
    created by an older deployment needs a single ``VACUUM`` rebuild for the
    change to take effect; this runs once during schema synchronization.

    A separate native aiosqlite connection is used because ``VACUUM`` cannot
    run inside a transaction and SQLAlchemy wraps PRAGMAs inconsistently.
    """
    db_path = _native_sqlite_path(engine)
    async with aiosqlite.connect(db_path) as conn:
        await conn.execute("PRAGMA busy_timeout=30000")
        async with conn.execute("PRAGMA auto_vacuum") as cursor:
            row = await cursor.fetchone()
        mode = int(row[0]) if row else 0
        if mode == 2:
            return
        async with conn.execute(
            "SELECT 1 FROM sqlite_schema WHERE type='table' LIMIT 1"
        ) as cursor:
            has_tables = await cursor.fetchone()
        if has_tables is None:
            return
        await conn.execute("VACUUM")
        await conn.commit()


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
    # Monotonic registration sequence so listing order is stable even when
    # several points are created within the same second.
    seq: Mapped[int] = mapped_column(Integer, nullable=False, unique=True, index=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False, unique=True, index=True)
    created_at: Mapped[int] = mapped_column(Integer, nullable=False, default=lambda: int(time.time()))

    entries: Mapped[list["RollbackPointEntry"]] = relationship(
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
    """Rollback-point and compaction operations bound to an async engine."""

    def __init__(self, session_maker: async_sessionmaker[AsyncSession], engine: AsyncEngine) -> None:
        self._session_maker = session_maker
        self._engine = engine
        self._compacting = False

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
        stmt = select(RollbackPoint).where(RollbackPoint.name == name)
        if for_update:
            # No-op rendering on SQLite, kept for portability on other backends.
            stmt = stmt.with_for_update()
        result = await session.execute(stmt)
        point = result.scalar_one_or_none()
        if point is None:
            raise UnknownRollbackPointError(name)
        return point

    @staticmethod
    async def _next_seq(session: AsyncSession) -> int:
        result = await session.execute(select(func.coalesce(func.max(RollbackPoint.seq), 0)))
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

        async with self._session_maker() as session, session.begin():
            existing = await session.execute(
                select(RollbackPoint).where(RollbackPoint.name == name)
            )
            if existing.scalar_one_or_none() is not None:
                raise DuplicateRollbackPointError(name)

            entries: list[RollbackPointEntry] = []
            for device_id, shadow_name in unique_shadows:
                latest = await Shadow.latest_version(session, device_id, shadow_name)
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
                select(RollbackPoint).order_by(RollbackPoint.seq)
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
        async with self._session_maker() as session, session.begin():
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
        async with self._session_maker() as session, session.begin():
            point = await self._get_point(session, name, for_update=True)

            new_versions: dict[tuple[str, str], int] = {}
            for entry in point.entries:
                latest = await Shadow.latest_version(session, entry.device_id, entry.shadow_name)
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
                    device_id=entry.device_id,
                    name=entry.shadow_name,
                )
                new_shadow.state = restored
                session.add(new_shadow)
                await session.flush()
                new_versions[(entry.device_id, entry.shadow_name)] = new_shadow.version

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

        Afterwards the WAL is checkpointed and the database is shrunk with
        ``incremental_vacuum`` so the reclaimed space is returned to the OS.
        """
        if self._compacting:
            raise CompactionInProgressError
        self._compacting = True
        deleted_total = 0
        reclaimed_total = 0
        try:
            db_path = _native_sqlite_path(self._engine)
            async with aiosqlite.connect(db_path) as info_conn:
                page_size, freelist_before = await _native_size_info(info_conn)

            while True:
                async with self._session_maker() as session, session.begin():
                    # Recompute protection inside each batch: a rollback point
                    # registered during compaction must keep its referenced rows.
                    protected_ids = await self._protected_row_ids(session)
                    ids_result = await session.execute(
                        select(Shadow.id).order_by(Shadow.device_id, Shadow.name, Shadow.version)
                    )
                    candidate_ids = [row[0] for row in ids_result.all()]
                    batch = [row_id for row_id in candidate_ids if row_id not in protected_ids][:batch_size]
                    if not batch:
                        break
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

    async def _protected_row_ids(self, session: AsyncSession) -> set[str]:
        """Return ids of shadow rows that must survive compaction."""
        latest_subq = (
            select(func.max(Shadow.version).label("max_version"), Shadow.device_id, Shadow.name)
            .group_by(Shadow.device_id, Shadow.name)
            .subquery()
        )
        latest_rows = await session.execute(
            select(Shadow.id).join(
                latest_subq,
                (Shadow.device_id == latest_subq.c.device_id)
                & (Shadow.name == latest_subq.c.name)
                & (Shadow.version == latest_subq.c.max_version),
            )
        )
        protected: set[str] = {row[0] for row in latest_rows.all()}

        # Every row referenced by a rollback entry. Entries store the source
        # version rather than the row id, so resolve via natural keys.
        entries = await session.execute(
            select(
                RollbackPointEntry.device_id,
                RollbackPointEntry.shadow_name,
                RollbackPointEntry.source_version,
            )
        )
        for device_id, shadow_name, source_version in entries.all():
            row = await session.execute(
                select(Shadow.id).where(
                    Shadow.device_id == device_id,
                    Shadow.name == shadow_name,
                    Shadow.version == source_version,
                )
            )
            row_id = row.scalar_one_or_none()
            if row_id is not None:
                protected.add(row_id)
        return protected

    def database_files_total_bytes(self) -> int:
        """Sum lengths of every SQLite-related file used by this feature."""
        db_path = _sqlite_path_from_engine(self._engine)
        if db_path is None or not os.path.exists(db_path):
            return 0
        total = 0
        for suffix in ("", "-wal", "-shm", "-journal"):
            candidate = db_path + suffix
            if os.path.exists(candidate):
                total += os.path.getsize(candidate)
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


def _sqlite_path_from_engine(engine: AsyncEngine) -> str | None:
    url = getattr(engine, "url", None)
    if url is None or not str(url).startswith("sqlite"):
        return None
    database = getattr(url, "database", "")
    if database in (":memory:", "", None):
        return None
    return str(database)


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
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")
