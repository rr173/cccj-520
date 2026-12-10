#!/usr/bin/env python3
"""End-to-end MQTT integration test for shadow administration.

Starts a real amqtt broker with ShadowPlugin + ShadowAdminPlugin, drives the
full workflow over TCP with paho-mqtt clients, and asserts every requirement:
group registration, normal updates continuing with pre/post points, atomic
group restore that removes new desired fields while preserving reported state,
version monotonicity via the ordinary get entry point, explicit unknown-point
errors, and online compaction keeping both points usable.
"""
from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
import threading
import time

_TRUSTED_SITE = "/home/node/.local/lib/python3.11/site-packages"
if _TRUSTED_SITE not in sys.path:
    sys.path.insert(0, _TRUSTED_SITE)
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import asyncio  # ruff: ignore[module-import-not-at-top-of-file]

import paho.mqtt.client as mqtt  # ruff: ignore[module-import-not-at-top-of-file]

from amqtt.broker import Broker  # ruff: ignore[module-import-not-at-top-of-file]

PORT = 11883
DEVICE_A, DEVICE_B, SHADOW = "device-alpha", "device-bravo", "cfg"


def total_db_bytes(path: Path) -> int:
    total = 0
    for suffix in ("", "-wal", "-shm", "-journal"):
        f = Path(str(path) + suffix)
        if f.exists():
            total += f.stat().st_size
    return total


class ReplyCollector:
    def __init__(self) -> None:
        self.messages: dict[str, list[dict]] = {}
        self._cv = threading.Condition()

    def handler(self, _client, _userdata, message) -> None:
        with self._cv:
            self.messages.setdefault(message.topic, []).append(
                json.loads(message.payload.decode("utf-8"))
            )
            self._cv.notify_all()

    def pending_index(self, topic: str) -> int:
        """Return how many replies have already arrived on *topic*."""
        with self._cv:
            return len(self.messages.get(topic, []))

    def wait_new(self, topic: str, since: int, timeout: float = 10.0) -> dict:
        """Wait for the reply that arrives after index *since*."""
        deadline = time.time() + timeout
        with self._cv:
            while len(self.messages.get(topic, [])) <= since:
                remaining = deadline - time.time()
                if remaining <= 0 or not self._cv.wait(remaining):
                    raise AssertionError(f"timed out waiting for {topic}")
            return self.messages[topic][since]

    def wait(self, topic: str, timeout: float = 10.0) -> dict:
        return self.wait_new(topic, self.pending_index(topic) - 1, timeout)


def make_client(client_id: str, collector: ReplyCollector) -> mqtt.Client:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)
    client.on_message = collector.handler
    client.connect("127.0.0.1", PORT)
    client.loop_start()
    return client


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="shadow-e2e-"))
    db_path = tmp / "shadows.db"
    config = {
        "listeners": {"default": {"type": "tcp", "bind": f"127.0.0.1:{PORT}", "max_connections": 20}},
        "plugins": {
            "amqtt.plugins.authentication.AnonymousAuthPlugin": {"allow_anonymous": True},
            "amqtt.contrib.shadows.ShadowPlugin": {
                "connection": f"sqlite+aiosqlite:///{db_path}",
            },
            "amqtt.contrib.shadows.ShadowAdminPlugin": {
                "connection": f"sqlite+aiosqlite:///{db_path}",
            },
        },
    }

    loop = asyncio.new_event_loop()
    broker = Broker(config, loop=loop)
    ready = threading.Event()

    def run_broker() -> None:
        asyncio.set_event_loop(loop)

        async def _start() -> None:
            await broker.start()
            ready.set()

        loop.run_until_complete(_start())
        loop.run_forever()

    broker_thread = threading.Thread(target=run_broker, daemon=True)
    broker_thread.start()
    if not ready.wait(15):
        raise AssertionError("broker did not start")

    collector = ReplyCollector()
    operator = make_client("ops-console", collector)
    for sub in (
        "$shadow-admin/#",
        f"$shadow/{DEVICE_A}/{SHADOW}/#",
        f"$shadow/{DEVICE_B}/{SHADOW}/#",
    ):
        operator.subscribe(sub)
    time.sleep(0.5)

    def request(topic: str, payload: dict, reply_topic: str | None = None) -> dict:
        """Publish and wait for the matching new reply on *reply_topic*."""
        target = reply_topic or f"{topic}/accepted"
        since = collector.pending_index(target)
        operator.publish(topic, json.dumps(payload))
        return collector.wait_new(target, since)

    try:
        # 1. Devices receive initial desired settings.
        for dev, val in ((DEVICE_A, 1), (DEVICE_B, 2)):
            accepted = request(
                f"$shadow/{dev}/{SHADOW}/update",
                {"state": {"desired": {"setting": val}, "reported": {"temp": 10}}},
            )
            assert accepted["version"] == 1, accepted

        # 2. Register a pre-change group rollback point.
        reg = request(
            "$shadow-admin/rollback/register",
            {
                "name": "pre-change",
                "shadows": [
                    {"device_id": DEVICE_A, "shadow_name": SHADOW},
                    {"device_id": DEVICE_B, "shadow_name": SHADOW},
                ],
            },
        )
        assert reg["name"] == "pre-change" and len(reg["shadows"]) == 2, reg

        # 3. Normal MQTT updates continue; new desired field appears.
        request(
            f"$shadow/{DEVICE_A}/{SHADOW}/update",
            {"state": {"desired": {"setting": 99, "new_field": "x"},
                       "reported": {"temp": 42}}},
        )

        # 4. Register a post-change point too; both must coexist.
        request(
            "$shadow-admin/rollback/register",
            {"name": "post-change",
             "shadows": [{"device_id": DEVICE_A, "shadow_name": SHADOW}]},
        )
        listing = request("$shadow-admin/rollback/list", {})
        names = [p["name"] for p in listing["rollback_points"]]
        assert names == ["pre-change", "post-change"], names

        # 5. Unknown point gives an explicit, coded error.
        since = collector.pending_index("$shadow-admin/rollback/apply/rejected")
        operator.publish("$shadow-admin/rollback/apply", json.dumps({"name": "ghost"}))
        rejected = collector.wait_new("$shadow-admin/rollback/apply/rejected", since)
        assert rejected["code"] == 404 and "ghost" in rejected["message"], rejected

        # 6. Apply the pre-change point to the whole group.
        applied = request("$shadow-admin/rollback/apply", {"name": "pre-change"})
        assert applied["applied"] == "pre-change", applied

        # 7. Ordinary get entry point returns restored desired + latest reported,
        #    new desired field removed, version strictly increased.
        got = request(f"$shadow/{DEVICE_A}/{SHADOW}/get", {})
        assert got["version"] == 3, got
        assert got["state"]["desired"] == {"setting": 1}, got
        assert "new_field" not in got["state"]["desired"], got
        assert got["state"]["reported"] == {"temp": 42}, got  # reported preserved

        got_b = request(f"$shadow/{DEVICE_B}/{SHADOW}/get", {})
        assert got_b["state"]["desired"] == {"setting": 2} and got_b["version"] == 2, got_b

        # 8. Generate extra history then compact online; both points survive.
        for _ in range(15):
            request(
                f"$shadow/{DEVICE_A}/{SHADOW}/update",
                {"state": {"desired": {"setting": 7}}},
            )
        size_before = total_db_bytes(db_path)
        request("$shadow-admin/compact", {"batch_size": 8})
        # Allow the background compaction (including VACUUM) to finish.
        deadline = time.time() + 30
        while time.time() < deadline:
            time.sleep(0.5)
            if total_db_bytes(db_path) < size_before:
                break
        # Device updates still complete during/after compaction.
        request(
            f"$shadow/{DEVICE_A}/{SHADOW}/update",
            {"state": {"reported": {"temp": 77}}},
        )

        for point in ("pre-change", "post-change"):
            detail = request("$shadow-admin/rollback/get", {"name": point})
            assert detail["name"] == point and detail["documents"], point
            request("$shadow-admin/rollback/apply", {"name": point})

        print("E2E OK")
        print(f"db size before compact {size_before} -> after {total_db_bytes(db_path)} bytes")
        return 0
    finally:
        operator.loop_stop()
        operator.disconnect()
        loop.call_soon_threadsafe(loop.stop)
        time.sleep(0.3)


if __name__ == "__main__":
    raise SystemExit(main())
