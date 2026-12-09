"""Tests for rollback points, atomic group restore and online compaction."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from unittest.mock import patch

import aiosqlite
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from amqtt.broker import Broker, BrokerContext
from amqtt.contrib.shadows.admin import (
    CompactionInProgressError,
    DuplicateRollbackPointError,
    RollbackPoint,
    RollbackTargetNotFoundError,
    ShadowAdminService,
    UnknownRollbackPointError,
    configure_sqlite_engine,
    ensure_incremental_vacuum,
)
from amqtt.contrib.shadows.admin_plugin import ShadowAdminPlugin
from amqtt.contrib.shadows.models import Shadow, sync_shadow_base
from amqtt.contrib.shadows.plugin import ShadowPlugin
from amqtt.contrib.shadows.states import State, StateDocument
from amqtt.mqtt.constants import QOS_0
from amqtt.session import IncomingApplicationMessage
from sqlalchemy import func, select

DEVICE_A = "device-alpha"
DEVICE_B = "device-bravo"
SHADOW = "cfg"


@pytest.fixture
def db_file(tmp_path: Path) -> Path:
    return tmp_path / "shadows.db"


@pytest.fixture
def db_connection(db_file: Path) -> str:
    return f"sqlite+aiosqlite:///{db_file}"


@pytest.fixture
async def engine(db_connection: str):
    eng = create_async_engine(db_connection)
    configure_sqlite_engine(eng)
    async with eng.begin() as conn:
        await sync_shadow_base(conn)
    await ensure_incremental_vacuum(eng)
    yield eng
    await eng.dispose()


@pytest.fixture
def session_maker(engine):
    return async_sessionmaker(engine, expire_on_commit=False)


@pytest.fixture
def admin_service(session_maker, engine) -> ShadowAdminService:
    return ShadowAdminService(session_maker, engine)


@pytest.fixture
async def shadow_plugin(db_connection: str) -> ShadowPlugin:
    cfg = ShadowPlugin.Config(connection=db_connection)
    ctx = BrokerContext(broker=Broker())
    ctx.config = cfg
    plugin = ShadowPlugin(ctx)
    await plugin.on_broker_pre_start()
    yield plugin
    await plugin.close()


@pytest.fixture
async def admin_plugin(db_connection: str) -> ShadowAdminPlugin:
    cfg = ShadowAdminPlugin.Config(connection=db_connection)
    ctx = BrokerContext(broker=Broker())
    ctx.config = cfg
    plugin = ShadowAdminPlugin(ctx)
    await plugin.on_broker_pre_start()
    yield plugin
    await plugin.close()


async def _send_shadow_update(plugin: ShadowPlugin, device: str, payload: dict) -> None:
    msg = IncomingApplicationMessage(
        packet_id=1,
        topic=f"$shadow/{device}/{SHADOW}/update",
        qos=QOS_0,
        data=json.dumps(payload).encode("utf-8"),
        retain=False,
    )
    await plugin.on_broker_message_received(client_id=device, message=msg)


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


# ---------------------------------------------------------------------------
# registration / query / delete
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_register_captures_group_at_single_point(shadow_plugin, admin_service):
    await _send_shadow_update(shadow_plugin, DEVICE_A, {"state": {"desired": {"a": 1}}})
    await _send_shadow_update(shadow_plugin, DEVICE_B, {"state": {"desired": {"b": 2}}})

    summary = await admin_service.register_rollback_point(
        "before", [(DEVICE_A, SHADOW), (DEVICE_B, SHADOW)]
    )
    assert summary.name == "before"
    assert sorted(summary.shadows) == sorted([(DEVICE_A, SHADOW), (DEVICE_B, SHADOW)])
    assert summary.source_versions[(DEVICE_A, SHADOW)] == 1
    assert summary.source_versions[(DEVICE_B, SHADOW)] == 1

    detail = await admin_service.get_rollback_point("before")
    assert detail.documents[(DEVICE_A, SHADOW)]["state"]["desired"] == {"a": 1}
    assert detail.documents[(DEVICE_B, SHADOW)]["state"]["desired"] == {"b": 2}


@pytest.mark.asyncio
async def test_duplicate_and_unknown_names_are_explicit_errors(shadow_plugin, admin_service):
    await _send_shadow_update(shadow_plugin, DEVICE_A, {"state": {"desired": {"a": 1}}})
    await admin_service.register_rollback_point("rp", [(DEVICE_A, SHADOW)])

    with pytest.raises(DuplicateRollbackPointError):
        await admin_service.register_rollback_point("rp", [(DEVICE_A, SHADOW)])

    with pytest.raises(UnknownRollbackPointError) as exc_info:
        await admin_service.get_rollback_point("missing")
    assert exc_info.value.code == 404

    with pytest.raises(UnknownRollbackPointError):
        await admin_service.apply_rollback_point("missing")

    with pytest.raises(UnknownRollbackPointError):
        await admin_service.delete_rollback_point("missing")


@pytest.mark.asyncio
async def test_register_rejects_unknown_shadow(admin_service):
    with pytest.raises(RollbackTargetNotFoundError):
        await admin_service.register_rollback_point("rp", [("ghost", SHADOW)])


@pytest.mark.asyncio
async def test_delete_removes_point_but_keeps_shadow_history(shadow_plugin, admin_service, session_maker):
    await _send_shadow_update(shadow_plugin, DEVICE_A, {"state": {"desired": {"a": 1}}})
    await admin_service.register_rollback_point("rp", [(DEVICE_A, SHADOW)])
    await admin_service.delete_rollback_point("rp")

    with pytest.raises(UnknownRollbackPointError):
        await admin_service.get_rollback_point("rp")

    async with session_maker() as session:
        assert (await Shadow.latest_version(session, DEVICE_A, SHADOW)) is not None
        points = (await session.execute(select(RollbackPoint))).scalars().all()
        assert points == []


@pytest.mark.asyncio
async def test_two_points_before_and_after_both_kept(shadow_plugin, admin_service):
    await _send_shadow_update(shadow_plugin, DEVICE_A, {"state": {"desired": {"a": 1}}})
    before = await admin_service.register_rollback_point("before", [(DEVICE_A, SHADOW)])

    await _send_shadow_update(shadow_plugin, DEVICE_A, {"state": {"desired": {"a": 2, "x": 9}}})
    after = await admin_service.register_rollback_point("after", [(DEVICE_A, SHADOW)])

    names = [s.name for s in await admin_service.list_rollback_points()]
    assert names == ["before", "after"]
    assert after.source_versions[(DEVICE_A, SHADOW)] > before.source_versions[(DEVICE_A, SHADOW)]


# ---------------------------------------------------------------------------
# atomic rollback application
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_apply_restores_desired_removes_new_fields_keeps_reported(shadow_plugin, admin_service, session_maker):
    await _send_shadow_update(
        shadow_plugin, DEVICE_A,
        {"state": {"desired": {"a": 1, "keep": "v"}, "reported": {"temp": 20}}},
    )
    await admin_service.register_rollback_point("before", [(DEVICE_A, SHADOW)])

    # New desired fields arrive afterwards and the device keeps reporting.
    await _send_shadow_update(
        shadow_plugin, DEVICE_A,
        {"state": {"desired": {"a": 2, "added": "drop-me"}, "reported": {"temp": 25, "a": 2}}},
    )

    new_versions = await admin_service.apply_rollback_point("before")
    assert new_versions[(DEVICE_A, SHADOW)] == 3  # versions only move forward

    async with session_maker() as session:
        latest = await Shadow.latest_version(session, DEVICE_A, SHADOW)
        assert latest.version == 3
        # desired is exactly the registered content
        assert latest.state.state.desired == {"a": 1, "keep": "v"}
        assert "added" not in latest.state.state.desired
        # reported survives, including the report overlapping the rolled key
        assert latest.state.state.reported == {"temp": 25, "a": 2}


@pytest.mark.asyncio
async def test_apply_is_group_atomic(shadow_plugin, admin_service, session_maker):
    await _send_shadow_update(shadow_plugin, DEVICE_A, {"state": {"desired": {"a": 1}}})
    await _send_shadow_update(shadow_plugin, DEVICE_B, {"state": {"desired": {"b": 1}}})
    await admin_service.register_rollback_point(
        "group", [(DEVICE_A, SHADOW), (DEVICE_B, SHADOW)]
    )
    await _send_shadow_update(shadow_plugin, DEVICE_A, {"state": {"desired": {"a": 2}}})
    await _send_shadow_update(shadow_plugin, DEVICE_B, {"state": {"desired": {"b": 2}}})

    versions = await admin_service.apply_rollback_point("group")
    assert set(versions) == {(DEVICE_A, SHADOW), (DEVICE_B, SHADOW)}

    async with session_maker() as session:
        latest_a = await Shadow.latest_version(session, DEVICE_A, SHADOW)
        latest_b = await Shadow.latest_version(session, DEVICE_B, SHADOW)
        assert latest_a.state.state.desired == {"a": 1}
        assert latest_b.state.state.desired == {"b": 1}
        assert latest_a.version == 3 and latest_b.version == 3


@pytest.mark.asyncio
async def test_mqtt_get_returns_restored_desired_and_latest_reported(shadow_plugin, admin_service):
    await _send_shadow_update(
        shadow_plugin, DEVICE_A, {"state": {"desired": {"a": 1}, "reported": {"temp": 1}}},
    )
    await admin_service.register_rollback_point("before", [(DEVICE_A, SHADOW)])
    await _send_shadow_update(
        shadow_plugin, DEVICE_A,
        {"state": {"desired": {"a": 9, "new": 1}, "reported": {"temp": 99}}},
    )
    await admin_service.apply_rollback_point("before")

    with patch.object(BrokerContext, "broadcast_message", return_value=None) as mock_method:
        get_msg = IncomingApplicationMessage(
            packet_id=1,
            topic=f"$shadow/{DEVICE_A}/{SHADOW}/get",
            qos=QOS_0,
            data=b"{}",
            retain=False,
        )
        await shadow_plugin.on_broker_message_received(client_id=DEVICE_A, message=get_msg)
        topic, raw = mock_method.call_args.args
        assert topic == f"$shadow/{DEVICE_A}/{SHADOW}/get/accepted"
        doc = json.loads(raw.decode("utf-8"))
        assert doc["version"] == 3
        assert doc["state"]["desired"] == {"a": 1}
        assert "new" not in doc["state"]["desired"]
        assert doc["state"]["reported"] == {"temp": 99}


# ---------------------------------------------------------------------------
# MQTT admin entry points
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_admin_plugin_mqtt_topics(shadow_plugin, admin_plugin):
    await _send_shadow_update(shadow_plugin, DEVICE_A, {"state": {"desired": {"a": 1}}})

    replies = await _send_admin(
        admin_plugin,
        "$shadow-admin/rollback/register",
        {"name": "rp", "shadows": [{"device_id": DEVICE_A, "shadow_name": SHADOW}]},
    )
    assert replies[0][0] == "$shadow-admin/rollback/register/accepted"
    assert replies[0][1]["name"] == "rp"

    replies = await _send_admin(admin_plugin, "$shadow-admin/rollback/list", {})
    assert any(rp["name"] == "rp" for rp in replies[0][1]["rollback_points"])

    replies = await _send_admin(admin_plugin, "$shadow-admin/rollback/get", {"name": "rp"})
    assert replies[0][1]["documents"]

    replies = await _send_admin(admin_plugin, "$shadow-admin/rollback/apply", {"name": "rp"})
    assert replies[0][1]["applied"] == "rp"

    replies = await _send_admin(admin_plugin, "$shadow-admin/rollback/delete", {"name": "rp"})
    assert replies[0][1] == {"deleted": "rp"}


@pytest.mark.asyncio
async def test_admin_plugin_unknown_point_rejected_with_explicit_error(admin_plugin):
    replies = await _send_admin(
        admin_plugin, "$shadow-admin/rollback/apply", {"name": "nope"}
    )
    topic, payload = replies[0]
    assert topic == "$shadow-admin/rollback/apply/rejected"
    assert payload["code"] == 404
    assert "nope" in payload["message"]


@pytest.mark.asyncio
async def test_admin_plugin_bad_payloads_rejected(admin_plugin):
    replies = await _send_admin(
        admin_plugin,
        "$shadow-admin/rollback/register",
        {"name": "rp", "shadows": [{"device_id": DEVICE_A}]},
    )
    assert replies[0][0].endswith("/rejected")
    assert replies[0][1]["code"] == 400


# ---------------------------------------------------------------------------
# compaction
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_compaction_reclaims_space_and_preserves_live_and_protected(
    shadow_plugin, admin_service, engine,
):
    for i in range(20):
        await _send_shadow_update(
            shadow_plugin, DEVICE_A, {"state": {"desired": {"a": i}}},
        )

    await admin_service.register_rollback_point(
        "snapshot", [(DEVICE_A, SHADOW)]
    )
    for i in range(20, 40):
        await _send_shadow_update(
            shadow_plugin, DEVICE_A, {"state": {"desired": {"a": i}}},
        )

    async with admin_service._session_maker() as session:  # noqa: SLF001
        before = (await session.execute(select(func.count()).select_from(Shadow))).scalar_one()
    assert before == 40

    result = await admin_service.compact_shadow_history(batch_size=8)
    assert result.deleted_versions == 38  # latest + snapshot's source row remain

    async with admin_service._session_maker() as session:  # noqa: SLF001
        remaining = (await session.execute(select(Shadow.version).where(
            Shadow.device_id == DEVICE_A, Shadow.name == SHADOW))).scalars().all()
        assert set(remaining) == {20, 40}

    # Both retained points stay usable after compaction.
    versions = await admin_service.apply_rollback_point("snapshot")
    assert versions[(DEVICE_A, SHADOW)] == 41


@pytest.mark.asyncio
async def test_compaction_runs_alongside_device_updates(shadow_plugin, admin_service):
    for i in range(10):
        await _send_shadow_update(
            shadow_plugin, DEVICE_A, {"state": {"desired": {"a": i}}},
        )

    async def churn() -> None:
        for i in range(10, 25):
            await _send_shadow_update(
                shadow_plugin, DEVICE_A, {"state": {"desired": {"a": i}}},
            )
            await asyncio.sleep(0)

    await asyncio.gather(admin_service.compact_shadow_history(batch_size=4), churn())

    # Live state is the last churn write.
    async with admin_service._session_maker() as session:  # noqa: SLF001
        latest = await Shadow.latest_version(session, DEVICE_A, SHADOW)
        assert latest.state.state.desired == {"a": 24}


@pytest.mark.asyncio
async def test_double_compaction_rejected(admin_service):
    admin_service._compacting = True  # noqa: SLF001
    try:
        with pytest.raises(CompactionInProgressError):
            await admin_service.compact_shadow_history()
    finally:
        admin_service._compacting = False  # noqa: SLF001


# ---------------------------------------------------------------------------
# durability configuration
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_sqlite_pragmas_are_wal_and_full(db_file: Path, engine):
    # Open through the same URL so the connect event applies the pragmas.
    async with aiosqlite.connect(db_file) as conn:
        mode = (await (await conn.execute("PRAGMA journal_mode")).fetchone())[0]
        level = (await (await conn.execute("PRAGMA synchronous")).fetchone())[0]
        vacuum = (await (await conn.execute("PRAGMA auto_vacuum")).fetchone())[0]
    assert mode == "wal"
    assert level == 2  # FULL
    assert vacuum == 2  # INCREMENTAL
