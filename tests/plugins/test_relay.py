"""Integration tests for the telemetry relay plugin (`amqtt.plugins.relay`).

Topology used by the tests: one local broker running the relay plugin and two
"upstream" brokers (each recording the messages it accepts through
`CollectorPlugin`), all in this process. Devices publish QoS 1 telemetry to
the local broker; the tests assert which upstream each message lands on,
including across a runtime upstream switch and an upstream outage.
"""

import asyncio
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
import json
import logging
import socket
from typing import Any

import pytest

from amqtt.broker import Broker
from amqtt.client import MQTTClient
from amqtt.mqtt.constants import QOS_0, QOS_1, QOS_2
from amqtt.plugins.base import BasePlugin

logger = logging.getLogger(__name__)

TOPIC_PREFIX = "warehouse/"

#: Messages accepted by the upstream test brokers, keyed by collector name.
COLLECTED: dict[str, list[tuple[str, bytes, int]]] = defaultdict(list)


class CollectorPlugin(BasePlugin):
    """Test double used by upstream brokers to record every message they accept."""

    def __init__(self, context: Any) -> None:
        super().__init__(context)
        COLLECTED[self.config.name]  # ensure the key exists

    async def on_broker_message_broadcast(self, client_id: str, message: Any) -> None:
        COLLECTED[self.config.name].append((message.topic, bytes(message.data), message.qos))

    @dataclass
    class Config:
        """Configuration struct for the collector plugin."""

        name: str = "default"


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def upstream_config(port: int, name: str) -> dict[str, Any]:
    return {
        "listeners": {"default": {"type": "tcp", "bind": f"127.0.0.1:{port}"}},
        "plugins": {
            "amqtt.plugins.authentication.AnonymousAuthPlugin": {"allow_anonymous": True},
            "test_relay.CollectorPlugin": {"name": name},
        },
    }


def local_config(port: int, control_port: int, upstream: str | None) -> dict[str, Any]:
    relay_config: dict[str, Any] = {
        "topic_prefix": TOPIC_PREFIX,
        "control_host": "127.0.0.1",
        "control_port": control_port,
        "connect_timeout": 2.0,
        "ack_timeout": 2.0,
        "reconnect_interval": 0.2,
    }
    if upstream is not None:
        relay_config["upstream"] = upstream
    return {
        "listeners": {"default": {"type": "tcp", "bind": f"127.0.0.1:{port}"}},
        "plugins": {
            "amqtt.plugins.authentication.AnonymousAuthPlugin": {"allow_anonymous": True},
            "amqtt.plugins.relay.RelayPlugin": relay_config,
        },
    }


@pytest.fixture(autouse=True)
def _clear_collected():
    """Keep the shared collector registry isolated between tests."""
    COLLECTED.clear()
    yield
    COLLECTED.clear()


@pytest.fixture
async def brokers():
    """Provide a broker factory and shut every started broker down on teardown."""
    started: list[Broker] = []

    async def start(config: dict[str, Any]) -> Broker:
        broker = Broker(config)
        await broker.start()
        started.append(broker)
        return broker

    yield start

    for broker in reversed(started):
        if not broker.transitions.is_stopped():
            await broker.shutdown()


@pytest.fixture
async def clients():
    """Provide an MQTT client factory and disconnect every client on teardown."""
    started: list[MQTTClient] = []

    async def make(port: int, client_id: str) -> MQTTClient:
        client = MQTTClient(client_id=client_id, config={"auto_reconnect": False, "plugins": {}})
        await client.connect(f"mqtt://127.0.0.1:{port}")
        started.append(client)
        return client

    yield make

    for client in started:
        try:
            await client.disconnect()
        except Exception:  # noqa: BLE001 - the broker may already be gone
            pass


async def control_command(port: int, command: str) -> str:
    """Send one control command to the relay and return the response line."""
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(command.encode() + b"\n")
        await writer.drain()
        response = await asyncio.wait_for(reader.readline(), timeout=5)
        return response.decode().strip()
    finally:
        writer.close()


async def wait_until(predicate: Callable[[], Any], timeout: float = 10.0, interval: float = 0.05) -> None:
    """Wait until `predicate()` (sync or async) returns a truthy value."""

    async def poll() -> None:
        while True:
            result = predicate()
            if asyncio.iscoroutine(result):
                result = await result
            if result:
                return
            await asyncio.sleep(interval)

    await asyncio.wait_for(poll(), timeout=timeout)


async def relay_status(control_port: int) -> dict[str, Any]:
    response = await control_command(control_port, "status")
    assert response.startswith("OK "), f"unexpected status response: {response}"
    return json.loads(response[3:])


async def test_relay_forwards_only_matching_qos1(brokers, clients):
    up_port, local_port, control_port = free_port(), free_port(), free_port()
    up_uri = f"mqtt://127.0.0.1:{up_port}"
    await brokers(upstream_config(up_port, "up"))
    await brokers(local_config(local_port, control_port, up_uri))

    # a subscriber on the upstream broker (e.g. in the data center)
    upstream_subscriber = await clients(up_port, "dc-subscriber")
    await upstream_subscriber.subscribe([("warehouse/#", QOS_1)])
    # a subscriber on the local broker keeps working as before
    local_subscriber = await clients(local_port, "local-subscriber")
    await local_subscriber.subscribe([("warehouse/#", QOS_1)])

    device = await clients(local_port, "dev-1")
    await device.publish("warehouse/dev1/status", b"online", qos=QOS_1)

    # the upstream broker received the message with topic and payload intact
    await wait_until(lambda: len(COLLECTED["up"]) == 1)
    topic, payload, qos = COLLECTED["up"][0]
    assert topic == "warehouse/dev1/status"
    assert payload == b"online"
    assert qos == QOS_1

    # ... and it is visible to an upstream subscriber
    relayed = await upstream_subscriber.deliver_message(timeout_duration=2)
    assert relayed is not None
    assert relayed.topic == "warehouse/dev1/status"
    assert bytes(relayed.data) == b"online"

    # the local subscriber still receives the device traffic directly
    local = await local_subscriber.deliver_message(timeout_duration=2)
    assert local is not None
    assert local.topic == "warehouse/dev1/status"
    assert bytes(local.data) == b"online"

    # QoS 0, QoS 2, retained and non-matching publishes are not relayed
    await device.publish("warehouse/dev1/status", b"qos0", qos=QOS_0)
    await device.publish("warehouse/dev1/status", b"qos2", qos=QOS_2)
    await device.publish("warehouse/dev1/status", b"retained", qos=QOS_1, retain=True)
    await device.publish("other/dev1/status", b"other", qos=QOS_1)
    # ... but they still reach the local subscriber through the local broker
    for expected in (b"qos0", b"qos2", b"retained"):
        local = await local_subscriber.deliver_message(timeout_duration=2)
        assert local is not None and bytes(local.data) == expected

    await asyncio.sleep(0.5)
    assert len(COLLECTED["up"]) == 1, "only the non-retained QoS 1 matching publish may be relayed"


async def test_switch_moves_traffic_and_reports_result(brokers, clients):
    up1_port, up2_port = free_port(), free_port()
    local_port, control_port = free_port(), free_port()
    up1_uri = f"mqtt://127.0.0.1:{up1_port}"
    up2_uri = f"mqtt://127.0.0.1:{up2_port}"
    await brokers(upstream_config(up1_port, "up1"))
    await brokers(upstream_config(up2_port, "up2"))
    await brokers(local_config(local_port, control_port, up1_uri))

    device = await clients(local_port, "dev-1")

    # pre-switch traffic goes to the first upstream
    for i in range(5):
        await device.publish("warehouse/dev1/status", f"before:{i}".encode(), qos=QOS_1)
    await wait_until(lambda: len(COLLECTED["up1"]) == 5)

    assert await control_command(control_port, "current") == f"OK {up1_uri}"

    # malformed requests are rejected with an explicit error
    for bad_command in ("switch", "switch not-a-uri", "switch http://x:1", "bogus"):
        response = await control_command(control_port, bad_command)
        assert response.startswith("ERROR"), f"{bad_command!r} -> {response!r}"

    # the switch reports an explicit result
    response = await control_command(control_port, f"switch {up2_uri}")
    assert response == f"OK switched from {up1_uri} to {up2_uri}"
    assert await control_command(control_port, "current") == f"OK {up2_uri}"

    # switching to the upstream already in use is a no-op success
    assert await control_command(control_port, f"switch {up2_uri}") == f"OK already relaying to {up2_uri}"

    # post-switch traffic goes to the second upstream only
    for i in range(5):
        await device.publish("warehouse/dev1/status", f"after:{i}".encode(), qos=QOS_1)
    await wait_until(lambda: len(COLLECTED["up2"]) == 5)
    await asyncio.sleep(0.3)
    assert {entry[1] for entry in COLLECTED["up2"]} == {f"after:{i}".encode() for i in range(5)}
    assert len(COLLECTED["up1"]) == 5, "old upstream must not receive post-switch traffic"

    # status reports both upstreams and their delivery counters
    status = await relay_status(control_port)
    assert status["current_upstream"] == up2_uri
    assert status["topic_prefix"] == TOPIC_PREFIX
    assert status["upstreams"][up1_uri]["delivered"] == 5
    assert status["upstreams"][up2_uri]["delivered"] == 5

    # switching back reuses the existing upstream link
    response = await control_command(control_port, f"switch {up1_uri}")
    assert response == f"OK switched from {up2_uri} to {up1_uri}"
    await device.publish("warehouse/dev1/status", b"back", qos=QOS_1)
    await wait_until(lambda: len(COLLECTED["up1"]) == 6)


async def test_switch_during_outage_and_recovery(brokers, clients):
    """The headline scenario from the field:

    devices keep publishing while the old upstream is briefly down and still
    has acknowledged messages pending; the admin switches upstream anyway;
    the new upstream receives new data immediately; the recovered old upstream
    still receives every message that was acknowledged before the switch.
    """
    up1_port, up2_port = free_port(), free_port()
    local_port, control_port = free_port(), free_port()
    up1_uri = f"mqtt://127.0.0.1:{up1_port}"
    up2_uri = f"mqtt://127.0.0.1:{up2_port}"
    up1 = await brokers(upstream_config(up1_port, "up1"))
    await brokers(upstream_config(up2_port, "up2"))
    await brokers(local_config(local_port, control_port, up1_uri))

    # two devices publish continuously; both clients reuse the same packet-id
    # space, and each of their messages must be delivered exactly once
    stop_publishing = asyncio.Event()
    published: dict[str, set[bytes]] = {"dev-a": set(), "dev-b": set()}

    async def continuous_publisher(device_id: str) -> None:
        client = await clients(local_port, device_id)
        seq = 0
        while not stop_publishing.is_set():
            payload = f"{device_id}:{seq}".encode()
            await client.publish(f"warehouse/{device_id}/status", payload, qos=QOS_1)
            published[device_id].add(payload)
            seq += 1
            await asyncio.sleep(0.02)

    publishers = [asyncio.create_task(continuous_publisher(device)) for device in published]
    await wait_until(lambda: len(COLLECTED["up1"]) >= 10)

    # the old upstream goes down while devices keep publishing
    await up1.shutdown()

    # messages acknowledged by the local broker while the old upstream is down
    marker = await clients(local_port, "marker")
    for i in range(10):
        await marker.publish("warehouse/marker/status", f"queued:{i}".encode(), qos=QOS_1)

    # the admin switches upstream while the old one is still down
    response = await control_command(control_port, f"switch {up2_uri}")
    assert response == f"OK switched from {up1_uri} to {up2_uri}"

    # messages published after the switch must reach the new upstream without
    # waiting for the old one to recover
    for i in range(10):
        await marker.publish("warehouse/marker/status", f"after:{i}".encode(), qos=QOS_1)
    await wait_until(lambda: sum(1 for e in COLLECTED["up2"] if e[1].startswith(b"after:")) == 10)
    assert not any(entry[1].startswith(b"after:") for entry in COLLECTED["up1"])

    # the old upstream comes back; the messages queued for it must still arrive
    await brokers(upstream_config(up1_port, "up1"))
    await wait_until(lambda: sum(1 for e in COLLECTED["up1"] if e[1].startswith(b"queued:")) == 10)

    # drain the continuous publishers and check global invariants
    stop_publishing.set()
    await asyncio.gather(*publishers)
    total_published = published["dev-a"] | published["dev-b"]

    def all_delivered() -> bool:
        seen = {entry[1] for entry in COLLECTED["up1"]} | {entry[1] for entry in COLLECTED["up2"]}
        return total_published <= seen

    await wait_until(all_delivered)
    up1_payloads = [entry[1] for entry in COLLECTED["up1"]]
    up2_payloads = [entry[1] for entry in COLLECTED["up2"]]
    # each message is assigned to exactly one upstream
    assert set(up1_payloads).isdisjoint(up2_payloads)
    # no message is lost
    assert total_published <= set(up1_payloads) | set(up2_payloads)
    # duplicates (allowed QoS 1 redelivery) stay within a single upstream
    assert len(up1_payloads) - len(set(up1_payloads)) <= 2
    assert len(up2_payloads) - len(set(up2_payloads)) <= 2


async def test_switch_from_no_initial_upstream(brokers, clients):
    up_port, local_port, control_port = free_port(), free_port(), free_port()
    up_uri = f"mqtt://127.0.0.1:{up_port}"
    await brokers(upstream_config(up_port, "up"))
    await brokers(local_config(local_port, control_port, None))

    device = await clients(local_port, "dev-1")
    await device.publish("warehouse/dev1/status", b"dropped", qos=QOS_1)

    # with no upstream configured, matching messages are dropped and accounted for
    await wait_until(lambda: _dropped_at_least(control_port, 1))

    # an operator can set the upstream at runtime; new traffic is relayed
    response = await control_command(control_port, f"switch {up_uri}")
    assert response == f"OK switched from none to {up_uri}"
    await device.publish("warehouse/dev1/status", b"relayed", qos=QOS_1)
    await wait_until(lambda: len(COLLECTED["up"]) == 1)
    assert COLLECTED["up"][0][1] == b"relayed"


async def _dropped_at_least(control_port: int, count: int) -> bool:
    status = await relay_status(control_port)
    return status["current_upstream"] is None and status["dropped_no_upstream"] >= count
