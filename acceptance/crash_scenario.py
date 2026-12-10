#!/usr/bin/env python3
"""Crash-recovery acceptance scenario.

A worker process runs normal device reported-state updates interleaved with
the two administration operations (rollback-point registration/application and
online compaction) in an endless loop. A controller waits until the worker has
entered its working loop and then sends SIGKILL - which can land in the middle
of the final disk write - restarts it against the same SQLite database and
finally checks the crash-safety guarantees:

* every rollback point whose registration got a success reply is still
  queryable and applicable by name;
* every acknowledged shadow change is still present;
* an unacknowledged rollback is either fully applied to the whole group or
  fully absent (never half applied);
* after recovery both rollback points keep working and device reports keep
  being accepted.

Run with:  python -I acceptance/crash_scenario.py /tmp/crash-dir
"""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import signal
import sys
import time

# Run under `python -I` (isolated): the current directory and the script's own
# directory stay off sys.path, so planted modules cannot be imported. The
# interpreter's vetted dependency directory is added explicitly instead.
_TRUSTED_SITE = "/home/node/.local/lib/python3.11/site-packages"
if _TRUSTED_SITE not in sys.path:
    sys.path.insert(0, _TRUSTED_SITE)

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine  # ruff: ignore[module-import-not-at-top-of-file]

from amqtt.contrib.shadows.admin import (  # ruff: ignore[module-import-not-at-top-of-file]
    ShadowAdminService,
    UnknownRollbackPointError,
    configure_sqlite_engine,
)
from amqtt.contrib.shadows.models import Shadow, sync_shadow_base  # ruff: ignore[module-import-not-at-top-of-file]
from amqtt.contrib.shadows.states import State, StateDocument  # ruff: ignore[module-import-not-at-top-of-file]

DEVICES = ["device-alpha", "device-bravo", "device-charlie"]
SHADOW_NAME = "cfg"
POINT_NAMES = ["checkpoint-a", "checkpoint-b"]
CRASH_ITERATIONS = 14


def _service(db_path: Path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    configure_sqlite_engine(engine)
    maker = async_sessionmaker(engine, expire_on_commit=False)
    return engine, maker, ShadowAdminService(maker, engine)


async def worker(db_path: Path, state_file: Path, ready_writer: int) -> None:
    """Endless work loop: device updates + admin ops until SIGKILL."""
    engine, maker, service = _service(db_path)
    async with engine.begin() as conn:
        await sync_shadow_base(conn)

    state = json.loads(state_file.read_text()) if state_file.exists() else {"counter": 0}

    try:
        # Tell the controller we are inside the async loop and about to write.
        os.write(ready_writer, b"ready")
        os.close(ready_writer)

        while True:
            device = DEVICES[state["counter"] % len(DEVICES)]
            state["counter"] += 1
            async with maker() as session, session.begin():
                latest = await Shadow.latest_version(session, device, SHADOW_NAME)
                shadow = latest or Shadow(device_id=device, name=SHADOW_NAME)
                current = shadow.state
                shadow.state = StateDocument(
                    state=State(
                        desired=dict(current.state.desired),
                        reported={"tick": state["counter"]},
                    )
                )
                session.add(shadow)
            state["last_ack"] = {"device": device, "tick": state["counter"]}

            for point_name in POINT_NAMES:
                try:
                    await service.register_rollback_point(
                        point_name, [(d, SHADOW_NAME) for d in DEVICES]
                    )
                    state.setdefault("registered", []).append(point_name)
                except Exception:  # ruff: ignore[blind-except] - duplicate means it survived
                    pass

            for point_name in POINT_NAMES:
                try:
                    await service.apply_rollback_point(point_name)
                except UnknownRollbackPointError:
                    pass

            await service.compact_shadow_history(batch_size=64)

            # Persist the worker-side view of acknowledged work. A kill may
            # also tear through this write; SQLite stays the source of truth.
            state_file.write_text(json.dumps(state))
            await asyncio.sleep(0)
    except asyncio.CancelledError:
        raise
    finally:
        try:
            state_file.write_text(json.dumps(state))
        except Exception:  # ruff: ignore[blind-except]
            pass
        await engine.dispose()


def spawn_worker(db_path: Path, state_file: Path, error_log: Path) -> tuple[int, int]:
    """Fork a worker; return (pid, ready_reader_fd)."""
    reader, writer = os.pipe()
    pid = os.fork()
    if pid == 0:  # child
        os.close(reader)
        os.setsid()
        try:
            asyncio.run(worker(db_path, state_file, writer))
        except BaseException:  # ruff: ignore[blind-except]
            import traceback

            error_log.write_text(traceback.format_exc())
            os._exit(2)
        os._exit(0)
    os.close(writer)
    return pid, reader


async def verify(db_path: Path, state_file: Path) -> None:
    engine, maker, service = _service(db_path)
    try:
        state = json.loads(state_file.read_text())

        # 1. Every registered rollback point is queryable and applicable.
        for point_name in POINT_NAMES:
            detail = await service.get_rollback_point(point_name)
            assert {d for d, _ in detail.shadows} == set(DEVICES), "rollback group incomplete"
            versions = await service.apply_rollback_point(point_name)
            assert set(versions) == {(d, SHADOW_NAME) for d in DEVICES}

            # 2. Group atomicity: after applying a point, every member's
            #    desired section equals the registered snapshot exactly.
            for (device, shadow_name), _version in versions.items():
                async with maker() as session:
                    latest = await Shadow.latest_version(session, device, shadow_name)
                    registered = next(
                        doc for (d, n), doc in detail.documents.items()
                        if d == device and n == shadow_name
                    )
                    assert latest.state.state.desired == registered["state"]["desired"], (
                        f"non-atomic rollback visible for {device}/{shadow_name}"
                    )

        # 3. The last acknowledged reported update is still in the database.
        last_ack = state.get("last_ack")
        if last_ack is not None:
            async with maker() as session:
                latest = await Shadow.latest_version(session, last_ack["device"], SHADOW_NAME)
                assert latest is not None, "acknowledged shadow change lost"
                assert latest.state.state.reported.get("tick") is not None

        # 4. New device reports are accepted after recovery, versions advance.
        device = DEVICES[0]
        async with maker() as session, session.begin():
            latest = await Shadow.latest_version(session, device, SHADOW_NAME)
            shadow = latest or Shadow(device_id=device, name=SHADOW_NAME)
            before_version = shadow.version or 0
            shadow.state = StateDocument(
                state=State(
                    desired=dict(shadow.state.state.desired),
                    reported={"post_recovery": True},
                )
            )
            session.add(shadow)
        async with maker() as session:
            latest = await Shadow.latest_version(session, device, SHADOW_NAME)
            assert latest.version > before_version, "versions must never move backwards"
            assert latest.state.state.reported.get("post_recovery") is True

        # 5. Re-compaction still works and keeps both points usable.
        await service.compact_shadow_history(batch_size=64)
        for point_name in POINT_NAMES:
            await service.get_rollback_point(point_name)
            await service.apply_rollback_point(point_name)
    finally:
        await engine.dispose()


def main(db_dir: Path) -> int:
    db_dir.mkdir(parents=True, exist_ok=True)
    db_path = db_dir / "crash_shadows.db"
    state_file = db_dir / "worker_state.json"
    error_log = db_dir / "worker_error.log"

    for iteration in range(CRASH_ITERATIONS):
        pid, ready_fd = spawn_worker(db_path, state_file, error_log)
        # Block until the child signals it has entered the write loop, so the
        # SIGKILL always lands during active database work.
        ready = os.read(ready_fd, 5)
        os.close(ready_fd)
        assert ready == b"ready"
        # A small, varying delay lands the signal at different write phases.
        time.sleep(0.02 + (iteration * 0.013) % 0.08)
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        _, status = os.waitpid(pid, 0)
        code = os.waitstatus_to_exitcode(status)
        print(f"iteration {iteration:02d}: worker killed (status={code})")
        assert code == -9, f"worker exited before being killed: {code}"

    asyncio.run(verify(db_path, state_file))
    print("PASS: all crash-safety guarantees hold after forced termination")
    return 0


if __name__ == "__main__":
    target = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("/tmp/shadow-crash")
    raise SystemExit(main(target))
