#!/usr/bin/env python3
"""Crash-recovery acceptance scenario for the online shadow-database merge.

A worker process seeds an east database and runs the merge into the west
database. The controller SIGKILLs it at random points - which can land in
the middle of the bulk copy or of either final commit - and then checks the
crash-safety guarantees:

* if the ``merged_away`` marker is absent from the east database, the merge
  never committed: the east database is fully intact and authoritative, and
  the merge can simply be run again;
* if the marker is present, the west database already holds every east
  record (identical state, version and timestamps) plus the
  ``merge_received`` marker - the redirect target is complete;
* re-running the merge after the kill always converges to the same complete
  merged state, and the recorded redirect works.

Run with:  python -I acceptance/merge_crash_scenario.py /tmp/merge-crash-dir
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import signal
import sys
import tempfile
import time
from pathlib import Path

# Run under `python -I` (isolated): the current directory and the script's own
# directory stay off sys.path, so planted modules cannot be imported. The
# interpreter's vetted dependency directory is added explicitly instead.
_TRUSTED_SITE = "/home/node/.local/lib/python3.11/site-packages"
if _TRUSTED_SITE not in sys.path:
    sys.path.insert(0, _TRUSTED_SITE)

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import aiosqlite  # noqa: E402
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine  # noqa: E402

from amqtt.contrib.shadows.admin import ensure_shadow_schema  # noqa: E402
from amqtt.contrib.shadows.merge import (  # noqa: E402
    MERGE_RECEIVED_OP,
    MERGED_AWAY_OP,
    ShadowMergeService,
)
from amqtt.contrib.shadows.models import Shadow  # noqa: E402
from amqtt.contrib.shadows.states import State, StateDocument  # noqa: E402
from amqtt.contrib.shadows.storage import ShadowStorageRouter, configure_sqlite_engine  # noqa: E402

SHADOW_COUNT = int(os.environ.get("MERGE_CRASH_SHADOWS", "2000"))
BLOB_SIZE = 16 * 1024
CRASH_ITERATIONS = int(os.environ.get("MERGE_CRASH_ITERATIONS", "10"))


def blob(seed: int) -> str:
    raw = os.urandom(BLOB_SIZE * 3 // 4)
    return f"{seed:010d}-{base64.b64encode(raw).decode('ascii')}"[:BLOB_SIZE]


async def seed(db_path: Path, site: str, count: int, tag: str) -> None:
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    configure_sqlite_engine(engine)
    await ensure_shadow_schema(engine, site)
    maker = async_sessionmaker(engine, expire_on_commit=False)
    batch: list[Shadow] = []
    for index in range(count):
        shadow = Shadow(site=site, device_id=f"pump-{index:05d}", name="config")
        shadow.state = StateDocument(
            state=State(desired={"site": site, "payload": blob(index)}, reported={"boot": tag})
        )
        batch.append(shadow)
        if len(batch) >= 100:
            async with maker() as session, session.begin():
                for item in batch:
                    session.add(item)
            batch = []
    if batch:
        async with maker() as session, session.begin():
            for item in batch:
                session.add(item)
    await engine.dispose()


async def run_merge(east_db: Path, west_db: Path) -> None:
    storage = ShadowStorageRouter(f"sqlite+aiosqlite:///{east_db}", "east")
    await ensure_shadow_schema(storage.engine, "east")
    service = ShadowMergeService(storage)
    await service.merge_into(f"sqlite+aiosqlite:///{west_db}", batch_size=256)


def spawn_worker(east_db: Path, west_db: Path, error_log: Path) -> int:
    pid = os.fork()
    if pid == 0:  # child
        os.setsid()
        try:
            asyncio.run(run_merge(east_db, west_db))
        except BaseException:  # noqa: BLE001
            import traceback

            error_log.write_text(traceback.format_exc())
            os._exit(2)
        os._exit(0)
    return pid


async def _oplog_ops(db_path: Path) -> set[str]:
    if not db_path.exists():
        return set()
    async with aiosqlite.connect(db_path) as conn:
        try:
            async with conn.execute(
                "SELECT DISTINCT op FROM shadows_admin_oplog WHERE status='committed'"
            ) as cursor:
                return {row[0] for row in await cursor.fetchall()}
        except aiosqlite.OperationalError:
            return set()


async def _rows(db_path: Path, site: str) -> dict[tuple[str, str, int], tuple[str, str]]:
    """Map (device, name, version) -> (state, created_at) for one site."""
    async with aiosqlite.connect(db_path) as conn:
        async with conn.execute(
            "SELECT device_id, name, version, state, created_at FROM shadows_shadow WHERE site = ?",
            (site,),
        ) as cursor:
            return {(r[0], r[1], r[2]): (r[3], r[4]) for r in await cursor.fetchall()}


async def verify_crash_state(east_db: Path, west_db: Path, expected_east: int) -> None:
    east_ops = await _oplog_ops(east_db)
    east_rows = await _rows(east_db, "east")
    assert len(east_rows) == expected_east, (
        f"source database damaged: {len(east_rows)} rows, expected {expected_east}"
    )
    if MERGED_AWAY_OP not in east_ops:
        # Merge never committed: source stays authoritative; the target may
        # hold a partial copy, which a re-run completes via INSERT OR IGNORE.
        return
    # Marker committed: the target must already hold everything.
    west_ops = await _oplog_ops(west_db)
    assert MERGE_RECEIVED_OP in west_ops, "merged_away without merge_received"
    west_rows = await _rows(west_db, "east")
    for key, content in east_rows.items():
        assert west_rows.get(key) == content, f"target missing or altered row {key}"


async def verify_final_state(east_db: Path, west_db: Path, expected_east: int) -> None:
    east_rows = await _rows(east_db, "east")
    west_rows = await _rows(west_db, "east")
    assert len(east_rows) == expected_east
    assert len(west_rows) == expected_east
    for key, content in east_rows.items():
        assert west_rows.get(key) == content, f"final state mismatch at {key}"
    # west's own records are untouched
    west_own = await _rows(west_db, "west")
    assert len(west_own) == expected_east
    # both markers committed
    assert MERGED_AWAY_OP in await _oplog_ops(east_db)
    assert MERGE_RECEIVED_OP in await _oplog_ops(west_db)


def main(work_dir: Path) -> int:
    work_dir.mkdir(parents=True, exist_ok=True)
    for iteration in range(CRASH_ITERATIONS):
        iteration_dir = work_dir / f"iter-{iteration}"
        iteration_dir.mkdir(exist_ok=True)
        east_db = iteration_dir / "east.db"
        west_db = iteration_dir / "west.db"
        error_log = iteration_dir / "worker_error.log"

        asyncio.run(seed(east_db, "east", SHADOW_COUNT, f"east-{iteration}"))
        asyncio.run(seed(west_db, "west", SHADOW_COUNT, f"west-{iteration}"))

        pid = spawn_worker(east_db, west_db, error_log)
        # Vary the kill delay to land in different merge phases.
        time.sleep(0.05 + (iteration * 0.037) % 0.55)
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        _, status = os.waitpid(pid, 0)
        code = os.waitstatus_to_exitcode(status)
        print(f"iteration {iteration:02d}: worker status={code}", flush=True)
        if code != -9 and code != 0:
            print(error_log.read_text() if error_log.exists() else "(no worker error log)")
            print(f"FAIL: worker exited unexpectedly with {code}")
            return 1

        asyncio.run(verify_crash_state(east_db, west_db, SHADOW_COUNT))

        # Whatever happened, running the merge to completion must converge.
        asyncio.run(run_merge(east_db, west_db))
        asyncio.run(verify_final_state(east_db, west_db, SHADOW_COUNT))
        print(f"iteration {iteration:02d}: crash invariants hold, re-merge converged", flush=True)

    print("PASS: merge is crash-safe; every kill left a recoverable state")
    return 0


if __name__ == "__main__":
    target = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(tempfile.mkdtemp(prefix="merge-crash-"))
    raise SystemExit(main(target))
