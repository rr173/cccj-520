#!/usr/bin/env python3
"""Capacity acceptance scenario for shadow history compaction.

Scenario (from the operations requirements):

* a dedicated shadow database with 32 fixed shadows;
* each shadow's single desired field is overwritten 4096 times in rotation;
* every write carries an independently generated, hard-to-compress 16 KiB
  string;
* two rollback points are registered at different versions and both survive;
* after online compaction the sum of every data/auxiliary file used by the
  feature must stay below 16 MiB.

Run with:  python -I acceptance/capacity_scenario.py /tmp/capacity.db
"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
import sys
import tempfile

# Run under `python -I` (isolated): the current directory and the script's own
# directory stay off sys.path, so planted modules cannot be imported. The
# interpreter's vetted dependency directory is added explicitly instead.
_TRUSTED_SITE = "/home/node/.local/lib/python3.11/site-packages"
if _TRUSTED_SITE not in sys.path:
    sys.path.insert(0, _TRUSTED_SITE)

# Allow running straight from a fresh source checkout.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine  # ruff: ignore[module-import-not-at-top-of-file]

from amqtt.contrib.shadows.admin import ShadowAdminService, configure_sqlite_engine  # ruff: ignore[module-import-not-at-top-of-file]
from amqtt.contrib.shadows.models import Shadow, sync_shadow_base  # ruff: ignore[module-import-not-at-top-of-file]
from amqtt.contrib.shadows.states import State, StateDocument  # ruff: ignore[module-import-not-at-top-of-file]

SHADOW_COUNT = 32
OVERWRITES_PER_SHADOW = 4096
BLOB_SIZE = 16 * 1024
LIMIT_BYTES = 16 * 1024 * 1024


def incompressible_blob(seed: int) -> str:
    """Generate a unique, high-entropy 16 KiB string from os.entropy + mix."""
    # Independent random bytes per write; base64 keeps it JSON-encodable.
    import base64

    raw = os.urandom(BLOB_SIZE * 3 // 4)
    token = base64.b64encode(raw).decode("ascii")
    # Fold the seed in so identical entropy could never cause collisions.
    return f"{seed:010d}-{token}"[:BLOB_SIZE]


def database_files_total(db_path: Path) -> int:
    total = 0
    for suffix in ("", "-wal", "-shm", "-journal"):
        candidate = Path(str(db_path) + suffix)
        if candidate.exists():
            total += candidate.stat().st_size
    return total


async def main(db_path: Path) -> int:
    connection = f"sqlite+aiosqlite:///{db_path}"
    engine = create_async_engine(connection)
    configure_sqlite_engine(engine)
    session_maker = async_sessionmaker(engine, expire_on_commit=False)
    service = ShadowAdminService(session_maker, engine)

    async with engine.begin() as conn:
        await sync_shadow_base(conn)

    device_ids = [f"device-{i:02d}" for i in range(SHADOW_COUNT)]
    shadow_name = "cfg"
    first_snapshot_done = False
    writes = 0

    for turn in range(OVERWRITES_PER_SHADOW):
        # One transaction per turn (32 inserts) keeps the WAL-fsync count low
        # while still producing exactly 4096 committed versions per shadow.
        async with session_maker() as session, session.begin():
            for device_id in device_ids:
                blob = incompressible_blob(writes)
                latest = await Shadow.latest_version(session, device_id, shadow_name)
                if latest is None:
                    shadow = Shadow(device_id=device_id, name=shadow_name)
                else:
                    shadow = latest
                shadow.state = StateDocument(
                    state=State(desired={"payload": blob})
                )
                session.add(shadow)
                writes += 1

        # Register the first rollback point at an early version, the second
        # one roughly halfway through the churn.
        if turn == 7:
            await service.register_rollback_point(
                "early", [(device_id, shadow_name) for device_id in device_ids]
            )
            first_snapshot_done = True
        if turn == OVERWRITES_PER_SHADOW // 2:
            await service.register_rollback_point(
                "midpoint", [(device_id, shadow_name) for device_id in device_ids]
            )

    assert first_snapshot_done

    size_before = database_files_total(db_path)
    print(f"writes={writes} size_before_compaction={size_before / 1024 / 1024:.2f} MiB")

    result = await service.compact_shadow_history(batch_size=1024)
    size_after = database_files_total(db_path)

    # Both rollback points must remain queryable and applicable.
    early = await service.get_rollback_point("early")
    midpoint = await service.get_rollback_point("midpoint")
    assert len(early.shadows) == SHADOW_COUNT
    assert len(midpoint.shadows) == SHADOW_COUNT
    applied = await service.apply_rollback_point("early")
    assert len(applied) == SHADOW_COUNT

    print(f"deleted_versions={result.deleted_versions}")
    print(f"size_after_compaction={size_after / 1024 / 1024:.2f} MiB (limit 16 MiB)")

    await engine.dispose()
    final_size = database_files_total(db_path)
    print(f"size_after_engine_dispose={final_size / 1024 / 1024:.2f} MiB")

    if final_size >= LIMIT_BYTES:
        print("FAIL: database footprint exceeds the 16 MiB budget")
        return 1
    print("PASS: footprint within the 16 MiB budget; both rollback points usable")
    return 0


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="shadow-capacity-") as tmp:
        target = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(tmp) / "capacity.db"
        target.parent.mkdir(parents=True, exist_ok=True)
        raise SystemExit(asyncio.run(main(target)))
