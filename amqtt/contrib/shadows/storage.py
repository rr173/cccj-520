"""Shared, runtime-switchable SQLite storage for the shadow plugins.

The shadow plugin and the shadow administration plugin of one broker are
configured with the same ``connection``/``site`` pair and therefore share a
single :class:`ShadowStorageRouter`. The router

* hands out the current SQLAlchemy engine / session maker;
* provides a process-wide **write permit** that serializes every
  shadow-writing transaction (device updates, rollback registration and
  application, and the final phase of a database merge). This both prevents
  version conflicts between concurrent updates of the same shadow and gives
  the merge a barrier behind which no in-process writer can still commit to
  the old database;
* can **switch** the whole broker to a different database connection at
  runtime (the merge flip) without disconnecting a single MQTT client.

Standalone tools (the admin CLI, tests, acceptance scenarios) use
:class:`LocalShadowStorage`, a non-shared drop-in with the same interface.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

import aiosqlite
from sqlalchemy import event
from sqlalchemy.engine.url import make_url
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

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


def sqlite_path_from_engine(engine: AsyncEngine) -> str | None:
    """Return the file path of a SQLite engine, or ``None`` for memory/other."""
    url = getattr(engine, "url", None)
    if url is None or not str(url).startswith("sqlite"):
        return None
    database = getattr(url, "database", "")
    if database in (":memory:", "", None):
        return None
    return str(database)


def sqlite_path_from_connection(connection: str) -> str | None:
    """Return the database file path of a SQLAlchemy SQLite connection string."""
    if not connection.startswith("sqlite"):
        return None
    try:
        database = make_url(connection).database
    except Exception:  # noqa: BLE001 - malformed strings are a validation error
        return None
    if database in (":memory:", "", None):
        return None
    return str(database)


def native_sqlite_path(engine: AsyncEngine) -> str:
    """Return the file path or raise if the engine is not file-backed SQLite."""
    database = sqlite_path_from_engine(engine)
    if database is None:
        msg = "native maintenance connection requires a file-backed SQLite database"
        raise RuntimeError(msg)
    return database


async def ensure_incremental_vacuum(engine: AsyncEngine) -> None:
    """Enable incremental auto-vacuum on an already-created database.

    On an empty/new database the connect-time pragma is enough. A database
    created by an older deployment needs a single ``VACUUM`` rebuild for the
    change to take effect; this runs once during schema synchronization.

    A separate native aiosqlite connection is used because ``VACUUM`` cannot
    run inside a transaction and SQLAlchemy wraps PRAGMAs inconsistently.
    """
    db_path = native_sqlite_path(engine)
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


# ---------------------------------------------------------------------------
# Storage implementations
# ---------------------------------------------------------------------------

class ShadowStorageRouter:
    """Process-shared, runtime-switchable storage for one (connection, site)."""

    def __init__(self, connection: str, site: str) -> None:
        self._connection = connection
        self._site = site
        self._engine = self._build_engine(connection)
        self._session_maker: async_sessionmaker[AsyncSession] = async_sessionmaker(
            self._engine, expire_on_commit=False
        )
        self._write_lock = asyncio.Lock()
        self._refcount = 0
        self._registry_key: tuple[str, str] | None = None
        # Mutual-exclusion flags shared by compaction and merge.
        self.compacting = False
        self.merging = False

    @staticmethod
    def _build_engine(connection: str) -> AsyncEngine:
        engine = create_async_engine(connection)
        configure_sqlite_engine(engine)
        return engine

    @property
    def engine(self) -> AsyncEngine:
        return self._engine

    @property
    def session_maker(self) -> async_sessionmaker[AsyncSession]:
        return self._session_maker

    @property
    def connection(self) -> str:
        return self._connection

    @property
    def site(self) -> str:
        return self._site

    @asynccontextmanager
    async def write_permit(self) -> AsyncIterator[None]:
        """Serialize a shadow-writing transaction (also the merge barrier)."""
        async with self._write_lock:
            yield

    async def switch_to(self, connection: str) -> None:
        """Point this storage at a different database connection.

        In-flight sessions on the old engine keep their checked-out
        connections and finish normally; only idle pooled connections are
        closed immediately. Callers hold the write permit while switching, so
        no new transaction can still start on the old database.
        """
        if connection == self._connection:
            return
        new_engine = self._build_engine(connection)
        old_engine = self._engine
        self._engine = new_engine
        self._session_maker = async_sessionmaker(new_engine, expire_on_commit=False)
        self._connection = connection
        await old_engine.dispose()

    def acquire(self) -> ShadowStorageRouter:
        self._refcount += 1
        return self

    async def release(self) -> None:
        """Drop one reference; dispose the engine when the last one goes away."""
        self._refcount -= 1
        if self._refcount > 0:
            return
        if self._registry_key is not None:
            _shared_storages.pop(self._registry_key, None)
            self._registry_key = None
        await self._engine.dispose()


class LocalShadowStorage:
    """Non-shared storage with the router interface (CLI, tests, scenarios)."""

    def __init__(
        self,
        session_maker: async_sessionmaker[AsyncSession],
        engine: AsyncEngine,
        site: str = "",
    ) -> None:
        self._session_maker = session_maker
        self._engine = engine
        self._site = site
        self._write_lock = asyncio.Lock()
        self.compacting = False
        self.merging = False

    @property
    def engine(self) -> AsyncEngine:
        return self._engine

    @property
    def session_maker(self) -> async_sessionmaker[AsyncSession]:
        return self._session_maker

    @property
    def connection(self) -> str:
        return str(self._engine.url)

    @property
    def site(self) -> str:
        return self._site

    @asynccontextmanager
    async def write_permit(self) -> AsyncIterator[None]:
        async with self._write_lock:
            yield


# ---------------------------------------------------------------------------
# Process-wide router registry
# ---------------------------------------------------------------------------

_shared_storages: dict[tuple[str, str], ShadowStorageRouter] = {}


def _is_memory_connection(connection: str) -> bool:
    return sqlite_path_from_connection(connection) is None


def acquire_shared_storage(connection: str, site: str) -> ShadowStorageRouter:
    """Return the shared router for *connection*/*site*, creating it if needed.

    In-memory databases are never shared: every caller gets a private router
    because each engine against ``:memory:`` is a separate database.
    """
    if _is_memory_connection(connection):
        return ShadowStorageRouter(connection, site).acquire()
    key = (connection, site)
    router = _shared_storages.get(key)
    if router is None:
        router = ShadowStorageRouter(connection, site)
        router._registry_key = key  # noqa: SLF001
        _shared_storages[key] = router
    return router.acquire()


async def release_shared_storage(router: ShadowStorageRouter) -> None:
    """Release one reference to *router* (see :func:`acquire_shared_storage`)."""
    await router.release()
