"""Tests for site-scoped shadows and the online database merge."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from pathlib import Path
from unittest.mock import patch

import aiosqlite
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from amqtt.broker import Broker, BrokerContext
from amqtt.contrib.shadows.admin import (
    MergeBusyError,
    MergeConflictError,
    MergeInProgressError,
    MergeValidationError,
    ShadowAdminService,
    ensure_shadow_schema,
)
from amqtt.contrib.shadows.admin_plugin import ShadowAdminPlugin
from amqtt.contrib.shadows.merge import ShadowMergeService, read_merged_away_target
from amqtt.contrib.shadows.models import Shadow
from amqtt.contrib.shadows.plugin import ShadowPlugin
from amqtt.contrib.shadows.states import State, StateDocument
from amqtt.contrib.shadows.storage import (
    LocalShadowStorage,
    ShadowStorageRouter,
    configure_sqlite_engine,
)
from amqtt.mqtt.constants import QOS_0
from amqtt.session import IncomingApplicationMessage

DEVICE = "pump-7"
SHADOW = "config"

LEGACY_DDL = """
CREATE TABLE shadows_shadow (
    id VARCHAR(36) NOT NULL, device_id VARCHAR(128) NOT NULL, name VARCHAR(128) NOT NULL,
    version INTEGER NOT NULL, state JSON NOT NULL, created_at INTEGER NOT NULL,
    CONSTRAINT check_quantity_positive CHECK (version > 0),
    CONSTRAINT uq_device_id_name_version UNIQUE (device_id, name, version),
    PRIMARY KEY (id));
CREATE TABLE shadows_rollback_point (
    id VARCHAR(36) NOT NULL, seq INTEGER NOT NULL, name VARCHAR(255) NOT NULL,
    created_at INTEGER NOT NULL, PRIMARY KEY (id), UNIQUE (seq), UNIQUE (name));
CREATE TABLE shadows_rollback_entry (
    id VARCHAR(36) NOT NULL, rollback_point_id VARCHAR(36) NOT NULL,
    device_id VARCHAR(128) NOT NULL, shadow_name VARCHAR(128) NOT NULL,
    source_version INTEGER NOT NULL, desired_document JSON NOT NULL,
    PRIMARY KEY (id),
    FOREIGN KEY(rollback_point_id) REFERENCES shadows_rollback_point (id) ON DELETE CASCADE);
CREATE TABLE shadows_admin_oplog (
    id INTEGER NOT NULL, op VARCHAR(32) NOT NULL, status VARCHAR(16) NOT NULL,
    rollback_point VARCHAR(255), detail JSON NOT NULL, created_at INTEGER NOT NULL,
    PRIMARY KEY (id));
"""


@pytest.fixture
def east_db(tmp_path: Path) -> Path:
    return tmp_path / "east.db"


@pytest.fixture
def west_db(tmp_path: Path) -> Path:
    return tmp_path / "west.db"


def _connection(db_file: Path) -> str:
    return f"sqlite+aiosqlite:///{db_file}"


def _make_shadow_plugin(connection: str, site: str) -> ShadowPlugin:
    cfg = ShadowPlugin.Config(connection=connection, site=site)
    ctx = BrokerContext(broker=Broker())
    ctx.config = cfg
    return ShadowPlugin(ctx)


def _make_admin_plugin(connection: str, site: str) -> ShadowAdminPlugin:
    cfg = ShadowAdminPlugin.Config(connection=connection, site=site)
    ctx = BrokerContext(broker=Broker())
    ctx.config = cfg
    return ShadowAdminPlugin(ctx)


@pytest.fixture
async def east_site(east_db: Path):
    """A broker's plugin pair (shadow + admin) sharing one storage router."""
    connection = _connection(east_db)
    shadow = _make_shadow_plugin(connection, "east")
    admin = _make_admin_plugin(connection, "east")
    await shadow.on_broker_pre_start()
    await admin.on_broker_pre_start()
    yield shadow, admin
    await shadow.close()
    await admin.close()


async def _send_update(plugin: ShadowPlugin, device: str, payload: dict, shadow: str = SHADOW) -> None:
    msg = IncomingApplicationMessage(
        packet_id=1,
        topic=f"$shadow/{device}/{shadow}/update",
        qos=QOS_0,
        data=json.dumps(payload).encode("utf-8"),
        retain=False,
    )
    await plugin.on_broker_message_received(client_id=device, message=msg)


async def _send_get(plugin: ShadowPlugin, device: str, shadow: str = SHADOW) -> tuple[str, dict]:
    with patch.object(BrokerContext, "broadcast_message", return_value=None) as mock_method:
        msg = IncomingApplicationMessage(
            packet_id=1,
            topic=f"$shadow/{device}/{shadow}/get",
            qos=QOS_0,
            data=b"{}",
            retain=False,
        )
        await plugin.on_broker_message_received(client_id=device, message=msg)
        topic, raw = mock_method.call_args.args
        return topic, json.loads(raw.decode("utf-8"))


async def _send_admin(plugin: ShadowAdminPlugin, topic: str, payload: dict) -> list[tuple[str, dict]]:
    with patch.object(BrokerContext, "broadcast_message", return_value=None) as mock_method:
        msg = IncomingApplicationMessage(
            packet_id=1,
            topic=topic,
            qos=QOS_0,
            data=json.dumps(payload).encode("utf-8"),
            retain=False,
        )
        await plugin.on_broker_message_received(client_id="operator", message=msg)
        return [
            (call.args[0], json.loads(call.args[1].decode("utf-8")))
            for call in mock_method.call_args_list
        ]


async def _latest(storage, device: str, site: str, shadow: str = SHADOW) -> Shadow | None:
    async with storage.session_maker() as session:
        return await Shadow.latest_version(session, device, shadow, site)


# ---------------------------------------------------------------------------
# site scoping and concurrent updates
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_same_named_shadows_of_two_sites_stay_independent(east_site):
    shadow_plugin, _ = east_site
    storage = shadow_plugin._storage  # noqa: SLF001

    # plant a same-named shadow for a second site in the same database
    async with storage.session_maker() as session, session.begin():
        other = Shadow(site="west", device_id=DEVICE, name=SHADOW)
        other.state = StateDocument(state=State(reported={"temp": 999}))
        session.add(other)

    await _send_update(shadow_plugin, DEVICE, {"state": {"reported": {"temp": 20}}})
    await _send_update(shadow_plugin, DEVICE, {"state": {"reported": {"temp": 21}}})

    east = await _latest(storage, DEVICE, "east")
    west = await _latest(storage, DEVICE, "west")
    assert east.version == 2 and east.state.state.reported == {"temp": 21}
    assert west.version == 1 and west.state.state.reported == {"temp": 999}

    # a get through the plugin only ever sees this site's record
    topic, doc = await _send_get(shadow_plugin, DEVICE)
    assert topic.endswith("/get/accepted")
    assert doc["version"] == 2
    assert doc["state"]["reported"] == {"temp": 21}


@pytest.mark.asyncio
async def test_concurrent_same_shadow_updates_both_apply(east_site):
    """Two connections updating different fields of one shadow both succeed."""
    shadow_plugin, _ = east_site

    async def update(field: str, value: int) -> None:
        await _send_update(shadow_plugin, DEVICE, {"state": {"reported": {field: value}}})

    await asyncio.gather(*(update(f"f{i}", i) for i in range(10)))

    latest = await _latest(shadow_plugin._storage, DEVICE, "east")  # noqa: SLF001
    assert latest.version == 10
    assert latest.state.state.reported == {f"f{i}": i for i in range(10)}


# ---------------------------------------------------------------------------
# legacy schema migration
# ---------------------------------------------------------------------------

def _make_legacy_db(db_file: Path) -> None:
    conn = sqlite3.connect(db_file)
    conn.executescript(LEGACY_DDL)
    conn.execute(
        "INSERT INTO shadows_shadow VALUES "
        "('s1','pump-7','config',1,'{\"state\": {\"reported\": {\"temp\": 20}}}',100)"
    )
    conn.execute(
        "INSERT INTO shadows_shadow VALUES "
        "('s2','pump-7','config',2,'{\"state\": {\"reported\": {\"temp\": 21}}}',200)"
    )
    conn.execute("INSERT INTO shadows_rollback_point VALUES ('p1',1,'legacy-rp',100)")
    conn.execute("INSERT INTO shadows_rollback_entry VALUES ('e1','p1','pump-7','config',1,'{}')")
    conn.commit()
    conn.close()


@pytest.mark.asyncio
async def test_legacy_schema_is_migrated_and_backfilled(east_db: Path):
    _make_legacy_db(east_db)

    engine = create_async_engine(_connection(east_db))
    configure_sqlite_engine(engine)
    await ensure_shadow_schema(engine, "east")

    maker = async_sessionmaker(engine, expire_on_commit=False)
    async with maker() as session:
        rows = await Shadow.all(session, DEVICE, SHADOW, "east")
        assert [row.version for row in rows] == [2, 1]
        assert all(row.site == "east" for row in rows)
        # the default (empty) site sees nothing
        assert await Shadow.latest_version(session, DEVICE, SHADOW) is None

    # rollback point survived with entries and stays usable
    service = ShadowAdminService(storage=LocalShadowStorage(maker, engine, site="east"))
    detail = await service.get_rollback_point("legacy-rp")
    assert detail.shadows == [(DEVICE, SHADOW)]
    new_versions = await service.apply_rollback_point("legacy-rp")
    assert new_versions[(DEVICE, SHADOW)] == 3

    # referential integrity still enforced against the rebuilt parent table
    async with aiosqlite.connect(east_db) as conn:
        await conn.execute("PRAGMA foreign_keys=ON")
        with pytest.raises(Exception, match="FOREIGN KEY"):
            await conn.execute(
                "INSERT INTO shadows_rollback_entry VALUES ('eX','nope','d','s',1,'{}')"
            )

    # migration is idempotent
    await ensure_shadow_schema(engine, "east")
    async with maker() as session:
        assert (await Shadow.latest_version(session, DEVICE, SHADOW, "east")).version == 3
    await engine.dispose()


# ---------------------------------------------------------------------------
# merge operation
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_merge_copies_history_and_switches_storage(east_site, west_db: Path):
    shadow_plugin, admin_plugin = east_site
    storage = shadow_plugin._storage  # noqa: SLF001

    # west has its own same-named shadow
    west_storage = ShadowStorageRouter(_connection(west_db), "west")
    await ensure_shadow_schema(west_storage.engine, "west")
    async with west_storage.session_maker() as session, session.begin():
        west_shadow = Shadow(site="west", device_id=DEVICE, name=SHADOW)
        west_shadow.state = StateDocument(state=State(reported={"temp": 100}))
        session.add(west_shadow)

    # east accumulates some history and a rollback point
    await _send_update(shadow_plugin, DEVICE, {"state": {"desired": {"set": 1}, "reported": {"temp": 20}}})
    await _send_update(shadow_plugin, DEVICE, {"state": {"reported": {"temp": 21}}})
    await admin_plugin.service.register_rollback_point("pre-merge", [(DEVICE, SHADOW)])

    service = ShadowMergeService(storage)
    result = await service.merge_into(_connection(west_db), batch_size=1)

    assert not result.already_merged
    assert result.site == "east"
    assert result.source.endswith("east.db")
    assert result.target == _connection(west_db)
    assert result.shadow_versions_copied == 2
    assert result.rollback_points_copied == 1
    assert result.rollback_entries_copied == 1
    assert storage.connection == _connection(west_db)

    # both sites' records live side by side, untouched by the merge
    east = await _latest(storage, DEVICE, "east")
    west = await _latest(storage, DEVICE, "west")
    assert east.version == 2 and east.state.state.reported == {"temp": 21}
    assert west.version == 1 and west.state.state.reported == {"temp": 100}

    # versions keep strictly increasing per site after the switch
    await _send_update(shadow_plugin, DEVICE, {"state": {"reported": {"temp": 22}}})
    east = await _latest(storage, DEVICE, "east")
    assert east.version == 3 and east.state.state.reported == {"temp": 22}

    # east's rollback point works on the merged database
    versions = await admin_plugin.service.apply_rollback_point("pre-merge")
    assert versions[(DEVICE, SHADOW)] == 4
    # ... while west's record is not affected
    west = await _latest(storage, DEVICE, "west")
    assert west.version == 1 and west.state.state.reported == {"temp": 100}

    # the old database carries the redirect marker
    engine = create_async_engine(result.source)
    configure_sqlite_engine(engine)
    assert await read_merged_away_target(engine) == _connection(west_db)
    await engine.dispose()
    await west_storage._engine.dispose()


@pytest.mark.asyncio
async def test_merge_via_mqtt_returns_result_and_status(east_site, west_db: Path):
    shadow_plugin, admin_plugin = east_site
    await _send_update(shadow_plugin, DEVICE, {"state": {"reported": {"temp": 20}}})

    replies = await _send_admin(
        admin_plugin, "$shadow-admin/merge", {"target": _connection(west_db)}
    )
    topic, payload = replies[0]
    assert topic == "$shadow-admin/merge/accepted"
    assert payload["site"] == "east"
    assert payload["shadow_versions_copied"] == 1
    assert payload["already_merged"] is False

    replies = await _send_admin(admin_plugin, "$shadow-admin/merge/status", {})
    _, status = replies[0]
    assert status["merging"] is False
    assert status["last_result"]["site"] == "east"
    assert status["last_error"] is None


@pytest.mark.asyncio
async def test_merge_rejected_without_site(west_db: Path, tmp_path: Path):
    connection = _connection(tmp_path / "plain.db")
    shadow = _make_shadow_plugin(connection, "")
    admin = _make_admin_plugin(connection, "")
    await shadow.on_broker_pre_start()
    await admin.on_broker_pre_start()
    try:
        replies = await _send_admin(
            admin, "$shadow-admin/merge", {"target": _connection(west_db)}
        )
        topic, payload = replies[0]
        assert topic == "$shadow-admin/merge/rejected"
        assert payload["code"] == 400
        assert "site" in payload["message"]
    finally:
        await shadow.close()
        await admin.close()


@pytest.mark.asyncio
async def test_merge_rejected_on_site_identity_conflict(east_site, west_db: Path):
    shadow_plugin, _ = east_site
    await _send_update(shadow_plugin, DEVICE, {"state": {"reported": {"temp": 20}}})

    # the target already carries 'east' rows with different content
    west_storage = ShadowStorageRouter(_connection(west_db), "west")
    await ensure_shadow_schema(west_storage.engine, "west")
    async with west_storage.session_maker() as session, session.begin():
        intruder = Shadow(site="east", device_id=DEVICE, name=SHADOW)
        intruder.state = StateDocument(state=State(reported={"temp": 999}))
        session.add(intruder)

    replies = await _send_admin(
        east_site[1], "$shadow-admin/merge", {"target": _connection(west_db)}
    )
    topic, payload = replies[0]
    assert topic == "$shadow-admin/merge/rejected"
    assert payload["code"] == 409
    assert "site" in payload["message"]

    # nothing was copied and the broker still uses its own database
    async with west_storage.session_maker() as session:
        rows = await Shadow.all(session, DEVICE, SHADOW, "east")
        assert len(rows) == 1 and rows[0].state.state.reported["temp"] == 999
    assert shadow_plugin._storage.connection.endswith("east.db")  # noqa: SLF001
    await west_storage._engine.dispose()


@pytest.mark.asyncio
async def test_merge_is_idempotent_when_repeated(east_site, west_db: Path):
    shadow_plugin, _ = east_site
    await _send_update(shadow_plugin, DEVICE, {"state": {"reported": {"temp": 20}}})

    service = ShadowMergeService(shadow_plugin._storage)  # noqa: SLF001
    first = await service.merge_into(_connection(west_db))
    assert not first.already_merged
    second = await service.merge_into(_connection(west_db))
    assert second.already_merged
    assert second.shadow_versions_copied == 0


@pytest.mark.asyncio
async def test_confirmed_updates_during_merge_are_kept(east_site, west_db: Path):
    """Updates acknowledged while the merge runs must be visible afterwards."""
    shadow_plugin, _ = east_site
    storage = shadow_plugin._storage  # noqa: SLF001

    await _send_update(shadow_plugin, DEVICE, {"state": {"reported": {"tick": 0}}})

    service = ShadowMergeService(storage)
    merge_task = asyncio.ensure_future(
        service.merge_into(_connection(west_db), batch_size=1)
    )
    # interleave updates with the running merge
    for tick in range(1, 8):
        await _send_update(shadow_plugin, DEVICE, {"state": {"reported": {"tick": tick}}})
    result = await merge_task

    assert result.shadow_versions_copied >= 1
    latest = await _latest(storage, DEVICE, "east")
    assert latest.version == 8
    assert latest.state.state.reported == {"tick": 7}
    # every intermediate version is present in the merged database
    async with storage.session_maker() as session:
        rows = await Shadow.all(session, DEVICE, SHADOW, "east")
        assert sorted(row.version for row in rows) == list(range(1, 9))


@pytest.mark.asyncio
async def test_restart_follows_the_merge_redirect(east_site, west_db: Path):
    shadow_plugin, _ = east_site
    await _send_update(shadow_plugin, DEVICE, {"state": {"reported": {"temp": 20}}})
    service = ShadowMergeService(shadow_plugin._storage)  # noqa: SLF001
    await service.merge_into(_connection(west_db))
    await shadow_plugin.close()
    await east_site[1].close()

    # a broker restarted with the stale (old database) config redirects itself
    flipped_connection = east_site[0]._storage.connection  # noqa: SLF001
    assert flipped_connection.endswith("west.db")  # the flipped connection
    old_connection = flipped_connection.replace("west.db", "east.db")
    revived = _make_shadow_plugin(old_connection, "east")
    await revived.on_broker_pre_start()
    try:
        assert revived._storage.connection == _connection(west_db)  # noqa: SLF001
        topic, doc = await _send_get(revived, DEVICE)
        assert topic.endswith("/get/accepted")
        assert doc["state"]["reported"] == {"temp": 20}
    finally:
        await revived.close()


@pytest.mark.asyncio
async def test_merge_and_compaction_are_mutually_exclusive(east_site, west_db: Path):
    shadow_plugin, admin_plugin = east_site
    storage = shadow_plugin._storage  # noqa: SLF001

    storage.compacting = True
    try:
        with pytest.raises(MergeBusyError):
            await ShadowMergeService(storage).merge_into(_connection(west_db))
    finally:
        storage.compacting = False

    storage.merging = True
    try:
        with pytest.raises(MergeInProgressError):
            await admin_plugin.service.compact_shadow_history()
        with pytest.raises(MergeInProgressError):
            await ShadowMergeService(storage).merge_into(_connection(west_db))
    finally:
        storage.merging = False


@pytest.mark.asyncio
async def test_merge_target_must_not_be_legacy_schema(east_site, west_db: Path):
    shadow_plugin, _ = east_site
    await _send_update(shadow_plugin, DEVICE, {"state": {"reported": {"temp": 20}}})
    _make_legacy_db(west_db)  # target never upgraded

    replies = await _send_admin(
        east_site[1], "$shadow-admin/merge", {"target": _connection(west_db)}
    )
    topic, payload = replies[0]
    assert topic == "$shadow-admin/merge/rejected"
    assert payload["code"] == 409
    assert "target" in payload["message"]


@pytest.mark.asyncio
async def test_merge_bad_payloads_rejected(east_site):
    _, admin_plugin = east_site
    replies = await _send_admin(admin_plugin, "$shadow-admin/merge", {})
    assert replies[0][0] == "$shadow-admin/merge/rejected"
    assert replies[0][1]["code"] == 400

    replies = await _send_admin(
        admin_plugin, "$shadow-admin/merge", {"target": "postgresql+asyncpg://db/x"}
    )
    assert replies[0][1]["code"] == 400
