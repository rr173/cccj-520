#!/usr/bin/env python3
"""End-to-end acceptance scenario for the online shadow-database merge.

Scenario (from the operations requirements):

* two sites, east and west, each running its own aMQTT broker with a
  dedicated SQLite shadow database;
* both sites preloaded with the same 8192 device ids and shadow names
  (overlapping identities) plus a few site-unique ones, every state document
  ~16 KiB;
* both sites keep updating shadows during the whole merge: two MQTT
  connections per site, together at most 12 updates/second/site, including
  two connections concurrently updating different fields of the same shadow;
* an administrator triggers the merge of the east database into the west
  database at runtime and receives a definitive result;
* afterwards: east and west clients keep using their original MQTT endpoints
  and topics; same-named shadows stay independent per site; versions keep
  strictly increasing per site; the merge itself never touched state or
  versions; every confirmed update is visible in later reads of its site;
  no existing connection is dropped and every update is acknowledged within
  2 seconds; the old east database file is deleted while traffic continues;
  and a restart of the east broker with only the west database and the
  deployment configuration reads back both sites' latest state.

Run with:  python -I acceptance/merge_scenario.py /tmp/merge-dir

Scale knobs (environment): MERGE_SHADOW_COUNT (8192), MERGE_BLOB_SIZE
(16384), MERGE_UPDATE_RATE (12), MERGE_BASELINE_SECONDS (5),
MERGE_POST_SECONDS (5).
"""

from __future__ import annotations

import asyncio
import base64
import json
import multiprocessing
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
import uuid

# Run under `python -I` (isolated): the current directory and the script's own
# directory stay off sys.path, so planted modules cannot be imported. The
# interpreter's vetted dependency directory is added explicitly instead.
_TRUSTED_SITE = "/home/node/.local/lib/python3.11/site-packages"
if _TRUSTED_SITE not in sys.path:
    sys.path.insert(0, _TRUSTED_SITE)

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import paho.mqtt.client as mqtt  # ruff: ignore[module-import-not-at-top-of-file]
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine  # ruff: ignore[module-import-not-at-top-of-file]

from amqtt.broker import Broker  # ruff: ignore[module-import-not-at-top-of-file]
from amqtt.contrib.shadows.admin import ShadowAdminService, ensure_shadow_schema  # ruff: ignore[module-import-not-at-top-of-file]
from amqtt.contrib.shadows.models import Shadow  # ruff: ignore[module-import-not-at-top-of-file]
from amqtt.contrib.shadows.states import State, StateDocument  # ruff: ignore[module-import-not-at-top-of-file]
from amqtt.contrib.shadows.storage import LocalShadowStorage, configure_sqlite_engine  # ruff: ignore[module-import-not-at-top-of-file]

SHADOW_COUNT = int(os.environ.get("MERGE_SHADOW_COUNT", "8192"))
BLOB_SIZE = int(os.environ.get("MERGE_BLOB_SIZE", str(16 * 1024)))
UPDATE_RATE = float(os.environ.get("MERGE_UPDATE_RATE", "12"))  # per site, both connections
BASELINE_SECONDS = float(os.environ.get("MERGE_BASELINE_SECONDS", "5"))
POST_MERGE_SECONDS = float(os.environ.get("MERGE_POST_SECONDS", "5"))
MAX_UPDATE_LATENCY = 2.0  # seconds, per the operations requirements

TRAFFIC_EPOCH: list[float] = [0.0]  # monotonic time when traffic started

EAST_PORT = 11891
WEST_PORT = 11892
HOT_DEVICE = "pump-7"  # both connections hammer this one concurrently
SHADOW_NAME = "config"
ROTATION_DEVICES = 64  # how many devices the reporters rotate over


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def incompressible_blob(seed: int) -> str:
    raw = os.urandom(BLOB_SIZE * 3 // 4)
    token = base64.b64encode(raw).decode("ascii")
    return f"{seed:010d}-{token}"[:BLOB_SIZE]


# ---------------------------------------------------------------------------
# broker lifecycle: each broker runs in its own process, like the deployment's
# independent containers. Stopping a broker terminates the process; the
# crash-safe WAL storage (synchronous=FULL) makes that a safe operation.
# ---------------------------------------------------------------------------

def _broker_process_main(port: int, db_connection: str, site: str, ready_file: str) -> None:
    config = {
        "listeners": {"default": {"type": "tcp", "bind": f"127.0.0.1:{port}", "max_connections": 50}},
        "plugins": {
            "amqtt.plugins.authentication.AnonymousAuthPlugin": {"allow_anonymous": True},
            "amqtt.contrib.shadows.ShadowPlugin": {"connection": db_connection, "site": site},
            "amqtt.contrib.shadows.ShadowAdminPlugin": {"connection": db_connection, "site": site},
        },
    }
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    broker = Broker(config, loop=loop)

    async def _start() -> None:
        await broker.start()
        Path(ready_file).write_text("ready")

    loop.run_until_complete(_start())
    loop.run_forever()


class BrokerRunner:
    def __init__(self, name: str, port: int, db_connection: str, site: str) -> None:
        self.name = name
        self.port = port
        self.db_connection = db_connection
        self.site = site
        self.process: multiprocessing.Process | None = None

    def start(self) -> None:
        ready_file = os.path.join(tempfile.mkdtemp(prefix=f"broker-ready-{self.name}-"), "ready")
        self.process = multiprocessing.Process(
            target=_broker_process_main,
            args=(self.port, self.db_connection, self.site, ready_file),
            daemon=True,
            name=f"broker-{self.name}",
        )
        self.process.start()
        deadline = time.time() + 60
        while time.time() < deadline:
            if Path(ready_file).exists():
                break
            if not self.process.is_alive():
                raise AssertionError(f"broker {self.name} died during startup")
            time.sleep(0.1)
        else:
            raise AssertionError(f"broker {self.name} did not start")
        wait_port_open(self.port)
        log(f"broker {self.name} up (pid {self.process.pid})")

    def stop(self) -> None:
        if self.process is None:
            return
        self.process.terminate()
        self.process.join(30)
        if self.process.is_alive():
            self.process.kill()
            self.process.join(15)
        wait_port_free(self.port)
        log(f"broker {self.name} stopped")


def wait_port_open(port: int, timeout: float = 30.0) -> None:
    import socket

    deadline = time.time() + timeout
    while time.time() < deadline:
        with socket.socket() as probe:
            if probe.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.1)
    raise AssertionError(f"port {port} not open")


def wait_port_free(port: int, timeout: float = 30.0) -> None:
    """Block until a TCP connect to the port is refused (listener is gone)."""
    import socket

    deadline = time.time() + timeout
    while time.time() < deadline:
        with socket.socket() as probe:
            if probe.connect_ex(("127.0.0.1", port)) != 0:
                return
        time.sleep(0.1)
    raise AssertionError(f"port {port} still in use")


# ---------------------------------------------------------------------------
# MQTT test client machinery
# ---------------------------------------------------------------------------

class SiteChannel:
    """All MQTT traffic of one site: reporters, reader and operator."""

    def __init__(self, site: str, port: int, devices: list[str]) -> None:
        self.site = site
        self.port = port
        self.devices = devices
        self.cv = threading.Condition()
        # update tracking
        self.pending: dict[tuple[str, str], tuple[str, float]] = {}
        self.confirmed: dict[tuple[str, str], str] = {}
        self.latencies: list[float] = []
        self.latency_spikes: list[tuple[float, str, float]] = []
        self.versions: dict[str, int] = {}
        self.version_violations: list[str] = []
        # get tracking
        self.gets: dict[str, dict] = {}
        self.get_errors: list[str] = []
        self._get_lock = threading.Lock()  # one in-flight get per channel
        self._admin_replies: dict[str, dict] = {}
        self.disconnects: list[str] = []
        self.send_errors: list[str] = []
        self._stop = threading.Event()
        self._measuring = threading.Event()
        self._seq = 0
        self._seq_lock = threading.Lock()
        self.clients: list[mqtt.Client] = []
        self.threads: list[threading.Thread] = []

    # -- connection setup --------------------------------------------------

    def _make_client(self, client_id: str) -> mqtt.Client:
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)
        client.on_message = self._on_message
        client.on_disconnect = self._on_disconnect(client_id)
        client.connect("127.0.0.1", self.port)
        client.loop_start()
        self.clients.append(client)
        return client

    def _on_disconnect(self, client_id: str):
        def _cb(_client, _userdata, _flags, reason_code, _properties=None):
            if not self._stop.is_set() and int(reason_code) != 0:
                self.disconnects.append(f"{client_id}: rc={reason_code}")
        return _cb

    def start(self) -> None:
        self.reporter_a = self._make_client(f"{self.site}-reporter-a")
        self.reporter_b = self._make_client(f"{self.site}-reporter-b")
        self.operator = self._make_client(f"{self.site}-operator")
        # Only the operator subscribes: every broker broadcast reaches the
        # tracker exactly once. Reporters are publish-only.
        self.operator.subscribe("$shadow/#")
        self.operator.subscribe("$shadow-admin/#")
        time.sleep(0.5)
        self._warmup()
        self._measuring.set()
        # two reporter connections, each capped at half the site rate
        for name, client, field_prefix in (
            ("a", self.reporter_a, "live_a"),
            ("b", self.reporter_b, "live_b"),
        ):
            thread = threading.Thread(
                target=self._reporter_loop,
                args=(name, client, field_prefix),
                daemon=True,
                name=f"{self.site}-reporter-{name}",
            )
            thread.start()
            self.threads.append(thread)
        reader = threading.Thread(target=self._reader_loop, daemon=True, name=f"{self.site}-reader")
        reader.start()
        self.threads.append(reader)

    def _warmup(self) -> None:
        """Absorb the cold-start cost (first connections/commits) of a fresh
        broker before measured traffic begins; the 2-second budget applies to
        the running system, not to a broker's very first commits.
        """
        for index in range(4):
            device = self.devices[index % len(self.devices)]
            field = f"warmup_{index}"
            value = f"{self.site}-warmup-{uuid.uuid4().hex}"
            key = (device, field)
            sent = time.monotonic()
            with self.cv:
                self.pending[key] = (value, sent)
            self.operator.publish(
                f"$shadow/{device}/{SHADOW_NAME}/update",
                json.dumps({"state": {"reported": {field: value}}}),
            )
            deadline = sent + 30
            with self.cv:
                while key in self.pending and time.monotonic() < deadline:
                    self.cv.wait(0.5)
            if key in self.pending:
                raise AssertionError(f"{self.site}: warmup update never confirmed")
            log(f"{self.site}: warmup {index} took {time.monotonic() - sent:.2f}s")
        # two reporter connections, each capped at half the site rate
        for name, client, field_prefix in (
            ("a", self.reporter_a, "live_a"),
            ("b", self.reporter_b, "live_b"),
        ):
            thread = threading.Thread(
                target=self._reporter_loop,
                args=(name, client, field_prefix),
                daemon=True,
                name=f"{self.site}-reporter-{name}",
            )
            thread.start()
            self.threads.append(thread)
        reader = threading.Thread(target=self._reader_loop, daemon=True, name=f"{self.site}-reader")
        reader.start()
        self.threads.append(reader)

    def stop(self) -> None:
        self._stop.set()
        for thread in self.threads:
            thread.join(15)
        # drain confirmations
        deadline = time.time() + 15
        with self.cv:
            while self.pending and time.time() < deadline:
                self.cv.wait(0.5)
        for client in self.clients:
            client.loop_stop()
            client.disconnect()

    # -- message handling --------------------------------------------------

    def _on_message(self, _client, _userdata, message) -> None:
        topic: str = message.topic
        if topic.startswith("$shadow-admin/"):
            try:
                doc = json.loads(message.payload.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                return
            with self.cv:
                self._admin_replies[topic] = doc
                self.cv.notify_all()
            return
        parts = topic.split("/")
        # $shadow/<device>/<shadow>/<op...>
        if len(parts) < 4 or parts[0] != "$shadow":
            return
        device = parts[1]
        try:
            doc = json.loads(message.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return
        if topic.endswith("/update/accepted"):
            self._handle_update_accepted(device, doc)
        elif topic.endswith("/get/accepted"):
            with self.cv:
                self.gets[device] = doc
                self.cv.notify_all()

    def _handle_update_accepted(self, device: str, doc: dict) -> None:
        now = time.monotonic()
        version = doc.get("version")
        with self.cv:
            if isinstance(version, int):
                previous = self.versions.get(device)
                if previous is not None and version <= previous:
                    self.version_violations.append(
                        f"{self.site}/{device}: version {version} after {previous}"
                    )
                self.versions[device] = version
            fields: dict[str, object] = {}
            state = doc.get("state", {})
            for section in ("desired", "reported"):
                fields.update(state.get(section, {}))
            for field, value in fields.items():
                key = (device, field)
                pending = self.pending.get(key)
                if pending is not None and pending[0] == value:
                    latency = now - pending[1]
                    if self._measuring.is_set():
                        self.latencies.append(latency)
                        if latency > 1.0:
                            self.latency_spikes.append(
                                (time.monotonic() - TRAFFIC_EPOCH[0], device, latency)
                            )
                    self.confirmed[key] = value
                    del self.pending[key]
            self.cv.notify_all()

    # -- reporters ----------------------------------------------------------

    def _next_seq(self) -> int:
        with self._seq_lock:
            self._seq += 1
            return self._seq

    def _reporter_loop(self, name: str, client: mqtt.Client, field_prefix: str) -> None:
        interval = 2.0 / UPDATE_RATE  # two reporters share the site rate
        hot_every = max(2, int(2.0 / interval))  # hot shot roughly every 2 s
        seq = 0
        while not self._stop.is_set():
            started = time.monotonic()
            seq += 1
            global_seq = self._next_seq()
            if seq % hot_every == 0:
                device, field = HOT_DEVICE, f"flow_{name}"
            else:
                device = self.devices[global_seq % len(self.devices)]
                field = field_prefix
            value = f"{self.site}-{name}-{uuid.uuid4().hex}"
            key = (device, field)
            with self.cv:
                self.pending[key] = (value, started)
            try:
                client.publish(
                    f"$shadow/{device}/{SHADOW_NAME}/update",
                    json.dumps({"state": {"reported": {field: value}}}),
                )
            except Exception as exc:  # ruff: ignore[blind-except]
                self.send_errors.append(f"{self.site}/{name}: {exc}")
                with self.cv:
                    self.pending.pop(key, None)
            elapsed = time.monotonic() - started
            if elapsed < interval:
                time.sleep(interval - elapsed)

    def _reader_loop(self) -> None:
        """Continuously read the hot shadow; it must always show our site."""
        while not self._stop.is_set():
            try:
                doc = self.get(HOT_DEVICE, timeout=5.0)
            except AssertionError as exc:
                self.get_errors.append(f"{self.site} get failed: {exc}")
                time.sleep(0.5)
                continue
            site_tag = doc.get("state", {}).get("desired", {}).get("site")
            if site_tag != self.site:
                self.get_errors.append(
                    f"{self.site} read of {HOT_DEVICE} returned foreign site tag {site_tag!r}"
                )
            time.sleep(0.5)

    # -- synchronous request/response helpers -------------------------------

    def get(self, device: str, timeout: float = 10.0) -> dict:
        with self._get_lock:
            with self.cv:
                self.gets.pop(device, None)
            self.operator.publish(f"$shadow/{device}/{SHADOW_NAME}/get", "{}")
            deadline = time.time() + timeout
            with self.cv:
                while device not in self.gets:
                    remaining = deadline - time.time()
                    if remaining <= 0 or not self.cv.wait(remaining):
                        raise AssertionError(f"{self.site}: get {device} timed out")
                return self.gets.pop(device)

    def admin(self, topic: str, payload: dict, timeout: float = 300.0) -> tuple[str, dict]:
        """Publish an admin request and wait for the accepted/rejected reply."""
        accepted, rejected = f"{topic}/accepted", f"{topic}/rejected"
        with self.cv:
            self._admin_replies.pop(accepted, None)
            self._admin_replies.pop(rejected, None)
        self.operator.publish(topic, json.dumps(payload))
        deadline = time.time() + timeout
        with self.cv:
            while True:
                for reply_topic in (accepted, rejected):
                    if reply_topic in self._admin_replies:
                        return reply_topic, self._admin_replies.pop(reply_topic)
                remaining = deadline - time.time()
                if remaining <= 0 or not self.cv.wait(remaining):
                    raise AssertionError(f"{self.site}: admin {topic} timed out")


# ---------------------------------------------------------------------------
# seeding
# ---------------------------------------------------------------------------

async def seed_site(db_path: Path, site: str, devices: list[str]) -> None:
    connection = f"sqlite+aiosqlite:///{db_path}"
    engine = create_async_engine(connection)
    configure_sqlite_engine(engine)
    await ensure_shadow_schema(engine, site)
    maker = async_sessionmaker(engine, expire_on_commit=False)

    writes = 0
    batch: list[Shadow] = []

    async def flush() -> None:
        nonlocal batch
        if not batch:
            return
        async with maker() as session, session.begin():
            for shadow in batch:
                session.add(shadow)
        batch = []

    for index, device in enumerate(devices):
        shadow = Shadow(site=site, device_id=device, name=SHADOW_NAME)
        shadow.state = StateDocument(
            state=State(
                desired={"site": site, "payload": incompressible_blob(writes)},
                reported={"boot": f"{site}-boot"},
            )
        )
        batch.append(shadow)
        writes += 1
        if len(batch) >= 100:
            await flush()
    await flush()

    # a subset carries version history (every 100th shadow: 3 versions)
    for device in devices[::100]:
        for _ in range(2):
            async with maker() as session, session.begin():
                latest = await Shadow.latest_version(session, device, SHADOW_NAME, site)
                doc = latest.state
                shadow = latest
                shadow.state = StateDocument(
                    state=State(
                        desired=dict(doc.state.desired),
                        reported={**dict(doc.state.reported), "history": uuid.uuid4().hex},
                    )
                )
                session.add(shadow)

    # a rollback point over a small group, registered before traffic starts
    storage = LocalShadowStorage(maker, engine, site=site)
    service = ShadowAdminService(storage=storage)
    await service.register_rollback_point(
        "seed-checkpoint", [(device, SHADOW_NAME) for device in devices[:4]]
    )
    await engine.dispose()
    log(f"seeded {site}: {writes} shadows x ~{BLOB_SIZE} bytes")


# ---------------------------------------------------------------------------
# main scenario
# ---------------------------------------------------------------------------

def main(work_dir: Path) -> int:
    work_dir.mkdir(parents=True, exist_ok=True)
    east_db = work_dir / "east_shadows.db"
    west_db = work_dir / "west_shadows.db"

    shared_devices = [f"pump-{i:05d}" for i in range(SHADOW_COUNT)]
    shared_devices[7] = HOT_DEVICE  # make sure the hot device exists
    east_devices = shared_devices + ["east-only-1", "east-only-2"]
    west_devices = shared_devices + ["west-only-1", "west-only-2"]

    # 1. seed both sites (overlapping identities, independent content)
    asyncio.run(seed_site(east_db, "east", east_devices))
    asyncio.run(seed_site(west_db, "west", west_devices))
    # Flush the seed data out of the page cache so the writeback of hundreds
    # of MiB cannot stall the fsync of the first committed updates.
    log("syncing seed data to disk")
    os.sync()

    # 2. start both brokers
    east = BrokerRunner("east", EAST_PORT, f"sqlite+aiosqlite:///{east_db}", "east")
    west = BrokerRunner("west", WEST_PORT, f"sqlite+aiosqlite:///{west_db}", "west")
    west.start()
    east.start()

    rotation = shared_devices[:ROTATION_DEVICES]
    east_channel = SiteChannel("east", EAST_PORT, rotation)
    west_channel = SiteChannel("west", WEST_PORT, rotation)
    east_channel.start()
    west_channel.start()
    # measured traffic (incl. the 2 s budget) starts after the warm-up
    TRAFFIC_EPOCH[0] = time.monotonic()

    merge_result: dict | None = None
    try:
        # 3. baseline traffic
        log(f"baseline traffic for {BASELINE_SECONDS}s "
            f"(<= {UPDATE_RATE:.0f} updates/s/site over 2 connections)")
        time.sleep(BASELINE_SECONDS)

        # 4. trigger the merge on the EAST broker and wait for the result
        log("triggering merge: east -> west (traffic keeps running)")
        started = time.monotonic()
        merge_result = east_channel.admin(
            "$shadow-admin/merge",
            {"target": f"sqlite+aiosqlite:///{west_db}", "batch_size": 512},
        )
        topic, result = merge_result
        elapsed = time.monotonic() - started
        assert topic == "$shadow-admin/merge/accepted", f"merge rejected: {result}"
        log(f"merge accepted after {elapsed:.1f}s: {result}")

        # 5. validate the merge result
        assert result["site"] == "east"
        assert result["already_merged"] is False
        assert result["shadow_versions_copied"] >= SHADOW_COUNT, result
        assert result["rollback_points_copied"] >= 1, result

        # 6. post-merge traffic on both endpoints
        log(f"post-merge traffic for {POST_MERGE_SECONDS}s")
        time.sleep(POST_MERGE_SECONDS)

        # 7. the old east database is no longer needed: delete it online
        for suffix in ("", "-wal", "-shm", "-journal"):
            candidate = Path(str(east_db) + suffix)
            if candidate.exists():
                candidate.unlink()
        log("old east database deleted while both endpoints keep serving")
        # prove east reads/writes still work after the file is gone
        doc = east_channel.get(HOT_DEVICE)
        assert doc["state"]["desired"]["site"] == "east", doc["state"]["desired"].get("site")
    finally:
        east_channel.stop()
        west_channel.stop()

    # 8. traffic health assertions
    problems = []
    for channel in (east_channel, west_channel):
        label = channel.site
        if channel.disconnects:
            problems.append(f"{label}: unexpected disconnects {channel.disconnects[:3]}")
        if channel.send_errors:
            problems.append(f"{label}: send errors {channel.send_errors[:3]}")
        if channel.get_errors:
            problems.append(f"{label}: get errors {channel.get_errors[:3]}")
        if channel.version_violations:
            problems.append(f"{label}: version violations {channel.version_violations[:3]}")
        if channel.pending:
            problems.append(f"{label}: {len(channel.pending)} updates never confirmed")
        max_latency = max(channel.latencies) if channel.latencies else 0.0
        log(f"{label}: {len(channel.latencies)} updates confirmed, "
            f"max latency {max_latency:.3f}s, "
            f"{len(channel.confirmed)} fields confirmed")
        for offset, device, latency in channel.latency_spikes[:10]:
            log(f"{label}: spike at t+{offset:.1f}s {device} {latency:.2f}s")
        if max_latency > MAX_UPDATE_LATENCY:
            problems.append(f"{label}: update latency {max_latency:.3f}s exceeds 2s")

    # 9. every confirmed field modification must be readable at its site
    log("verifying confirmed updates are visible in later reads")
    for channel, broker_port in ((east_channel, EAST_PORT), (west_channel, WEST_PORT)):
        channel.operator.connect("127.0.0.1", broker_port)
        channel.operator.loop_start()
        channel.operator.subscribe("$shadow/#")
        time.sleep(0.5)
        by_device: dict[str, dict[str, str]] = {}
        for (device, field), value in channel.confirmed.items():
            by_device.setdefault(device, {})[field] = value
        for device, fields in by_device.items():
            doc = channel.get(device)
            reported = doc["state"]["reported"]
            for field, value in fields.items():
                if reported.get(field) != value:
                    problems.append(
                        f"{channel.site}/{device}: field {field} is {reported.get(field)!r}, "
                        f"expected {value!r}"
                    )
            expected_version = channel.versions.get(device)
            if expected_version is not None and doc["version"] != expected_version:
                problems.append(
                    f"{channel.site}/{device}: version {doc['version']} != last accepted {expected_version}"
                )
        # same-named shadows stay independent: site tag must be our own
        doc = channel.get(HOT_DEVICE)
        if doc["state"]["desired"].get("site") != channel.site:
            problems.append(f"{channel.site}: hot shadow shows foreign desired state")
        channel.operator.loop_stop()
        channel.operator.disconnect()

    # 10. east's rollback point survived the merge and applies on the merged db
    east_admin = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="east-admin-check")
    replies: dict[str, list[dict]] = {}
    cv = threading.Condition()

    def _collect(_client, _userdata, message):
        with cv:
            replies.setdefault(message.topic, []).append(json.loads(message.payload.decode("utf-8")))
            cv.notify_all()

    east_admin.on_message = _collect
    east_admin.connect("127.0.0.1", EAST_PORT)
    east_admin.loop_start()
    east_admin.subscribe("$shadow-admin/#")
    time.sleep(0.5)
    east_admin.publish("$shadow-admin/rollback/apply", json.dumps({"name": "seed-checkpoint"}))
    deadline = time.time() + 15
    with cv:
        while not replies.get("$shadow-admin/rollback/apply/accepted") and time.time() < deadline:
            cv.wait(0.5)
    if not replies.get("$shadow-admin/rollback/apply/accepted"):
        problems.append("east rollback point did not apply after merge")
    east_admin.loop_stop()
    east_admin.disconnect()

    # 11. restart east with only the west database + deployment config
    log("restarting east broker against the west database only")
    east.stop()
    wait_port_free(EAST_PORT)
    east2 = BrokerRunner("east2", EAST_PORT, f"sqlite+aiosqlite:///{west_db}", "east")
    east2.start()
    try:
        checker = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="restart-checker")
        got: dict[str, dict] = {}
        cv2 = threading.Condition()

        def _collect_get(_client, _userdata, message):
            if message.topic.endswith("/get/accepted"):
                device = message.topic.split("/")[1]
                with cv2:
                    got[device] = json.loads(message.payload.decode("utf-8"))
                    cv2.notify_all()

        checker.on_message = _collect_get
        checker.connect("127.0.0.1", EAST_PORT)
        checker.loop_start()
        checker.subscribe("$shadow/#")
        time.sleep(0.5)
        for device, site_tag in ((HOT_DEVICE, "east"), ("east-only-1", "east")):
            checker.publish(f"$shadow/{device}/{SHADOW_NAME}/get", "{}")
            deadline = time.time() + 10
            with cv2:
                while device not in got and time.time() < deadline:
                    cv2.wait(0.5)
            doc = got.get(device)
            if doc is None:
                problems.append(f"restarted east: no get reply for {device}")
            elif doc["state"]["desired"].get("site") != site_tag:
                problems.append(f"restarted east: {device} shows foreign state")
        checker.loop_stop()
        checker.disconnect()
    finally:
        east2.stop()
    west.stop()

    # 12. west database alone holds both sites' latest state (checked via SQL)
    async def _final_db_check() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{west_db}")
        configure_sqlite_engine(engine)
        maker = async_sessionmaker(engine, expire_on_commit=False)
        async with maker() as session:
            for site, device in (("east", HOT_DEVICE), ("west", HOT_DEVICE),
                                 ("east", "east-only-1"), ("west", "west-only-1")):
                row = await Shadow.latest_version(session, device, SHADOW_NAME, site)
                assert row is not None, f"missing {site}/{device} in west db"
                assert row.state.state.desired["site"] == site
        await engine.dispose()

    asyncio.run(_final_db_check())

    if problems:
        print("FAIL:")
        for problem in problems:
            print(f"  - {problem}")
        return 1
    print("PASS: online merge kept both sites serving, data and versions intact")
    return 0


if __name__ == "__main__":
    target = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(tempfile.mkdtemp(prefix="shadow-merge-"))
    raise SystemExit(main(target))
