import asyncio
from collections.abc import Sequence
from dataclasses import asdict
import logging
import time
from typing import Any, Optional
import uuid

from sqlalchemy import JSON, CheckConstraint, Integer, String, UniqueConstraint, desc, event, func, inspect, select
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession
from sqlalchemy.orm import (
    DeclarativeBase,
    Mapped,
    Mapper,
    Session,
    make_transient,
    mapped_column,
    object_session,
)

from amqtt.contrib.shadows.states import StateDocument

logger = logging.getLogger(__name__)


class ShadowUpdateError(Exception):
    def __init__(self, message: str = "updating an existing Shadow is not allowed") -> None:
        super().__init__(message)


class ShadowBase(DeclarativeBase):
    pass


# Multiple plugins (shadow + administration) may open separate engines against
# the same SQLite file and sync the schema concurrently. A process-wide lock
# serializes DDL so two create_all() calls cannot race on an empty database.
_schema_sync_locks: dict[str, asyncio.Lock] = {}


def _schema_lock_for(connection: AsyncConnection) -> asyncio.Lock:
    database = getattr(connection.engine.url, "database", "") or ":memory:"
    lock = _schema_sync_locks.get(database)
    if lock is None:
        lock = asyncio.Lock()
        _schema_sync_locks[database] = lock
    return lock


async def sync_shadow_base(connection: AsyncConnection) -> None:
    """Create tables and table schemas, safe under concurrent plugin startup."""
    async with _schema_lock_for(connection):
        # checkfirst skips tables that the racing plugin already created.
        await connection.run_sync(ShadowBase.metadata.create_all, checkfirst=True)


def default_state_document() -> dict[str, Any]:
    """Create a default (empty) state document, factory for model field."""
    return asdict(StateDocument())


class Shadow(ShadowBase):
    __tablename__ = "shadows_shadow"

    id: Mapped[str | None] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))

    # Site identity of the broker that owns this record. Shadows from several
    # sites can share one database after a merge; each broker only ever reads
    # and writes rows carrying its own site, so same-named shadows of two
    # sites stay independent records with independent version sequences.
    site: Mapped[str] = mapped_column(String(64), nullable=False, default="")

    device_id: Mapped[str] = mapped_column(String(128), nullable=False)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    version: Mapped[int] = mapped_column(Integer, nullable=False)

    _state: Mapped[dict[str, Any]] = mapped_column("state", JSON, nullable=False, default=dict)

    created_at: Mapped[int] = mapped_column(Integer, default=lambda: int(time.time()), nullable=False)

    __table_args__ = (
        CheckConstraint("version > 0", name="check_quantity_positive"),
        UniqueConstraint("site", "device_id", "name", "version", name="uq_site_device_id_name_version"),
    )

    @property
    def state(self) -> StateDocument:
        if not self._state:
            return StateDocument()
        return StateDocument.from_dict(self._state)

    @state.setter
    def state(self, value: StateDocument) -> None:
        self._state = asdict(value)

    @classmethod
    async def latest_version(cls, session: AsyncSession, device_id: str, name: str, site: str = "") -> Optional["Shadow"]:
        """Get the latest version of the shadow associated with the device and name."""
        stmt = (
            select(cls).where(
                cls.site == site,
                cls.device_id == device_id,
                cls.name == name
            ).order_by(desc(cls.version)).limit(1)
        )
        result = await session.execute(stmt)
        return result.scalar_one_or_none()

    @classmethod
    async def all(cls, session: AsyncSession, device_id: str, name: str, site: str = "") -> Sequence["Shadow"]:
        """Return a list of all shadows associated with the device and name."""
        stmt = (
                select(cls).where(
                    cls.site == site,
                    cls.device_id == device_id,
                    cls.name == name
                ).order_by(desc(cls.version)))
        result = await session.execute(stmt)
        return result.scalars().all()


@event.listens_for(Shadow, "before_insert")
def assign_incremental_version(_: Mapper[Any], connection: Session, target: "Shadow") -> None:
    """Get the latest version of the state document.

    Versions are assigned per site: two sites sharing a database keep
    independent, strictly increasing sequences for same-named shadows.
    """
    stmt = (
        select(func.max(Shadow.version))
        .where(
            Shadow.site == target.site,
            Shadow.device_id == target.device_id,
            Shadow.name == target.name
        )
    )
    result = connection.execute(stmt).scalar_one_or_none()
    target.version = (result or 0) + 1


@event.listens_for(Shadow, "before_update")
def prevent_update(_mapper: Mapper[Any], _session: Session, instance: "Shadow") -> None:
    """Prevent an existing shadow row from being updated in place.

    A shadow that has already been detached and made transient by
    :func:`convert_update_to_insert` is a brand-new pending row, so it is
    allowed through. Anything else still attached to a session is a genuine
    in-place update and is rejected.
    """
    if object_session(instance) is None or inspect(instance).transient:
        return
    raise ShadowUpdateError


@event.listens_for(Session, "before_flush")
def convert_update_to_insert(session: Session, _flush_context: object, _instances: object | None) -> None:
    """Force a shadow to insert a new version, instead of updating an existing."""
    # Snapshot the dirty set; we mutate the session while iterating.
    for obj in list(session.dirty):
        if not isinstance(obj, Shadow):
            continue

        state = inspect(obj)
        # Already converted to a pending transient insert in an earlier flush.
        if state.transient or state.pending:
            continue

        # Detach the persisted row and turn it into a standalone object that
        # will be re-inserted as the next version. No is_modified() shortcut:
        # a crash-recovered / identity-mapped object can carry changes that the
        # modification flag does not surface.
        session.expunge(obj)
        make_transient(obj)
        obj.id = str(uuid.uuid4())  # fresh primary key for the new version row
        obj.version = (obj.version or 0) + 1
        session.add(obj)


_listener_example = '''#
# @event.listens_for(Shadow, "before_insert")
# def convert_state_document_to_json(_1: Mapper[Any], _2: Session, target: "Shadow") -> None:
#     """Listen for insertion and convert state document to json."""
#     if not isinstance(target.state, StateDocument):
#         msg = "'state' field needs to be a StateDocument"
#         raise TypeError(msg)
#
#     target.state = target.state.to_dict()
'''
