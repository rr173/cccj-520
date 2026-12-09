"""Tests for the aMQTT MQTT-SN 1.2 UDP downlink pickup gateway.

These tests drive the real Broker (TCP MQTT 3.1.1 listener + MQTT-SN UDP
listener) with hand-rolled MQTT-SN datagram clients, exercising the pickup
contract described in the task: predefined topic ids, QoS 1 pull/ack, sleep
DISCONNECT, ClientId PINGREQ, FIFO ordering, duplicate delivery, per-device
isolation and strict malformed-datagram handling.
"""

from __future__ import annotations

import asyncio
from contextlib import suppress
import socket
import struct
from pathlib import Path
from typing import Any

import pytest

from amqtt.broker import Broker
from amqtt.mqtt_sn import codec as sn

HOST = "127.0.0.1"


# ---------------------------------------------------------------------------
# Independent minimal MQTT-SN 1.2 wire client (hand-rolled, no amqtt codec
# used for *building* frames, so wire compatibility is checked independently).
# ---------------------------------------------------------------------------


def _length_bytes(total: int) -> bytes:
    if total >= 255:
        return b"\x01" + struct.pack(">H", total)
    return bytes([total])


def build_frame(msg_type: int, body: bytes = b"") -> bytes:
    content = bytes([msg_type]) + body
    short_total = len(content) + 1
    if short_total >= 255:
        return b"\x01" + struct.pack(">H", len(content) + 3) + content
    return bytes([short_total]) + content


def u16(value: int) -> bytes:
    return struct.pack(">H", value & 0xFFFF)


def parse_frame(data: bytes) -> tuple[int, int, int, bytes]:
    """Return (declared_length, length_width, msg_type, body)."""
    if not data:
        raise ValueError("empty datagram")
    if data[0] == 0x01:
        declared = struct.unpack_from(">H", data, 1)[0]
        width = 3
    else:
        declared = data[0]
        width = 1
    return declared, width, data[width], data[width + 1 :]


class _UdpClientProtocol(asyncio.DatagramProtocol):
    def __init__(self) -> None:
        self.queue: asyncio.Queue[bytes] = asyncio.Queue()
        self.transport: asyncio.DatagramTransport | None = None
        self.local_addr: tuple[str, int] | None = None

    def connection_made(self, transport: asyncio.BaseTransport) -> None:  # type: ignore[override]
        self.transport = transport  # type: ignore[assignment]
        sockname = transport.get_extra_info("sockname")
        self.local_addr = (sockname[0], sockname[1])

    def datagram_received(self, data: bytes, addr: Any) -> None:
        self.queue.put_nowait(data)


class SnClient:
    """An MQTT-SN test client backed by an asyncio UDP endpoint."""

    def __init__(self, transport: asyncio.DatagramTransport, protocol: _UdpClientProtocol, server: tuple[str, int]) -> None:
        self._transport = transport
        self._protocol = protocol
        self.server = server

    @classmethod
    async def create(cls, port: int, host: str = HOST) -> "SnClient":
        loop = asyncio.get_running_loop()
        protocol = _UdpClientProtocol()
        transport, _ = await loop.create_datagram_endpoint(
            lambda: protocol,
            local_addr=(HOST, 0),
        )
        return cls(transport, protocol, (host, port))

    @property
    def addr(self) -> tuple[str, int]:
        assert self._protocol.local_addr is not None
        return self._protocol.local_addr

    def send_raw(self, data: bytes, addr: tuple[str, int] | None = None) -> None:
        self._transport.sendto(data, addr or self.server)

    def connect(self, client_id: str = "dev1", *, flags: int = 0x04, duration: int = 60) -> None:
        body = bytes([flags, sn.MQTT_SN_PROTOCOL_ID]) + u16(duration) + client_id.encode()
        self.send_raw(build_frame(sn.MSG_CONNECT, body))

    def subscribe_predefined(self, topic_id: int, msg_id: int, *, qos: int = 1, flags_extra: int = 0) -> None:
        flags = ((qos << 5) & sn.FLAG_QOS_MASK) | sn.TOPIC_TYPE_PREDEFINED | flags_extra
        self.send_raw(build_frame(sn.MSG_SUBSCRIBE, bytes([flags]) + u16(msg_id) + u16(topic_id)))

    def disconnect(self, duration: int | None = None) -> None:
        body = u16(duration) if duration is not None else b""
        self.send_raw(build_frame(sn.MSG_DISCONNECT, body))

    def pingreq(self, client_id: str | None = "dev1") -> None:
        body = client_id.encode() if client_id is not None else b""
        self.send_raw(build_frame(sn.MSG_PINGREQ, body))

    def puback(self, topic_id: int, msg_id: int, return_code: int = 0) -> None:
        self.send_raw(build_frame(sn.MSG_PUBACK, u16(topic_id) + u16(msg_id) + bytes([return_code])))

    async def recv(self, timeout: float = 5.0) -> bytes:
        return await asyncio.wait_for(self._protocol.queue.get(), timeout=timeout)

    def drain(self) -> list[bytes]:
        items = []
        while True:
            try:
                items.append(self._protocol.queue.get_nowait())
            except asyncio.QueueEmpty:
                break
        return items

    def close(self) -> None:
        self._transport.close()


async def wait_until(predicate: Any, timeout: float = 5.0, interval: float = 0.02) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if predicate():
            return
        await asyncio.sleep(interval)
    msg = "condition not reached before timeout"
    raise AssertionError(msg)


@pytest.fixture
async def sn_broker(tmp_path: Path) -> Any:
    config = {
        "listeners": {
            "default": {"type": "tcp", "bind": f"{HOST}:0", "max_connections": 10},
            "sn": {
                "type": "udp",
                "bind": f"{HOST}:0",
                "predefined_topics": {1: "cmd/device-1", 2: "cmd/device-2", 10: "cmd/shared"},
            },
        },
        "plugins": {
            "amqtt.plugins.authentication.AnonymousAuthPlugin": {"allow_anonymous": True},
        },
        "sys_interval": 0,
    }
    broker = Broker(config)
    await broker.start()
    assert broker.transitions.is_started()
    gateway = broker.get_mqtt_sn_gateway("sn")
    assert gateway is not None
    tcp_port = broker._servers["default"].instance.sockets[0].getsockname()[1]  # noqa: SLF001
    yield broker, gateway, gateway.local_port, tcp_port
    if not broker.transitions.is_stopped():
        await broker.shutdown()


async def publish_in_process(broker: Broker, topic: str, payload: bytes, qos: int = 1) -> None:
    await broker.internal_message_broadcast(topic, payload, qos=qos)
    # let the single broadcast loop enqueue into device session queues
    await asyncio.sleep(0.05)


def parse_publish(data: bytes) -> dict[str, Any]:
    declared, width, msg_type, body = parse_frame(data)
    assert declared == len(data), (declared, len(data))
    assert msg_type == sn.MSG_PUBLISH, f"expected PUBLISH 0x{sn.MSG_PUBLISH:02X}, got 0x{msg_type:02X}"
    flags = body[0]
    qos = (flags & sn.FLAG_QOS_MASK) >> sn.FLAG_QOS_SHIFT
    topic_type = flags & sn.FLAG_TOPIC_TYPE_MASK
    topic_id = struct.unpack_from(">H", body, 1)[0]
    offset = 3
    msg_id = None
    if qos > 0:
        msg_id = struct.unpack_from(">H", body, offset)[0]
        offset += 2
    return {
        "dup": bool(flags & sn.FLAG_DUP),
        "qos": qos,
        "retain": bool(flags & sn.FLAG_RETAIN),
        "topic_type": topic_type,
        "topic_id": topic_id,
        "msg_id": msg_id,
        "payload": bytes(body[offset:]),
        "extended": width == 3,
    }


# ---------------------------------------------------------------------------
# Codec unit tests
# ---------------------------------------------------------------------------


def test_codec_wire_constants_match_mqtt_sn_1_2() -> None:
    # Official MQTT-SN 1.2 Table 3 values.
    assert sn.MSG_CONNECT == 0x04
    assert sn.MSG_CONNACK == 0x05
    assert sn.MSG_PUBLISH == 0x0C
    assert sn.MSG_PUBACK == 0x0D
    assert sn.MSG_SUBSCRIBE == 0x12
    assert sn.MSG_SUBACK == 0x13
    assert sn.MSG_PINGREQ == 0x16
    assert sn.MSG_PINGRESP == 0x17
    assert sn.MSG_DISCONNECT == 0x18
    # Minimal replies.
    assert sn.encode_connack(0) == b"\x03\x05\x00"
    assert sn.encode_pingresp() == b"\x02\x17"
    assert sn.encode_disconnect() == b"\x02\x18"
    assert sn.encode_suback(1, 1, 1, 0) == bytes.fromhex("0813200001000100")


def test_codec_length_encodings_roundtrip() -> None:
    short = sn.encode_publish(1, 1, b"abc", qos=1)
    assert short[0] == len(short) == 10
    frame = sn.decode_frame(short)
    assert frame.length_width == 1 and frame.msg_type == sn.MSG_PUBLISH

    big = sn.encode_publish(1, 1, bytes(range(256)) * 4, qos=1)  # 1024 payload
    assert big[0] == 0x01 and struct.unpack_from(">H", big, 1)[0] == len(big) == 1033
    frame = sn.decode_frame(big)
    assert frame.length_width == 3 and frame.declared_length == 1033
    parsed = sn.parse_publish(frame)
    assert parsed.data == bytes(range(256)) * 4


@pytest.mark.parametrize(
    ("data", "category"),
    [
        (b"", sn.CAT_EMPTY_DATAGRAM),
        (b"\x01", sn.CAT_LENGTH_FIELD_TRUNCATED),
        (b"\x01\x00", sn.CAT_LENGTH_FIELD_TRUNCATED),
        (b"\x00\x04", sn.CAT_LENGTH_INVALID),
        (b"\x0a\x04\x04", sn.CAT_LENGTH_MISMATCH),  # declared 10 > 3 bytes
        (b"\x02\x17\x00\x00", sn.CAT_LENGTH_MISMATCH),  # declared 2 < 4 bytes
    ],
)
def test_decode_frame_error_categories(data: bytes, category: str) -> None:
    with pytest.raises(sn.SnProtocolError) as excinfo:
        sn.decode_frame(data)
    assert excinfo.value.category == category


def test_message_parser_error_categories() -> None:
    # CONNECT with unsupported protocol id.
    bad_proto = sn.decode_frame(build_frame(sn.MSG_CONNECT, bytes([0x04, 0x02]) + u16(60) + b"d"))
    with pytest.raises(sn.SnProtocolError) as ei:
        sn.parse_connect(bad_proto)
    assert ei.value.category == sn.CAT_ILLEGAL_FIELD

    # SUBSCRIBE with illegal QoS 3.
    bad_qos = sn.decode_frame(build_frame(sn.MSG_SUBSCRIBE, bytes([0x61]) + u16(1) + u16(1)))
    with pytest.raises(sn.SnProtocolError) as ei:
        sn.parse_subscribe(bad_qos)
    assert ei.value.category == sn.CAT_ILLEGAL_FIELD

    # SUBSCRIBE body too short.
    truncated = sn.decode_frame(build_frame(sn.MSG_SUBSCRIBE, b"\x21\x00"))
    with pytest.raises(sn.SnProtocolError) as ei:
        sn.parse_subscribe(truncated)
    assert ei.value.category == sn.CAT_BODY_TRUNCATED

    # PUBACK missing ReturnCode.
    short_ack = sn.decode_frame(build_frame(sn.MSG_PUBACK, u16(1) + u16(1)))
    with pytest.raises(sn.SnProtocolError) as ei:
        sn.parse_puback(short_ack)
    assert ei.value.category == sn.CAT_BODY_TRUNCATED

    # DISCONNECT with garbage body length.
    bad_disc = sn.decode_frame(build_frame(sn.MSG_DISCONNECT, b"\x01\x02\x03"))
    with pytest.raises(sn.SnProtocolError) as ei:
        sn.parse_disconnect(bad_disc)
    assert ei.value.category == sn.CAT_ILLEGAL_FIELD


# ---------------------------------------------------------------------------
# End-to-end pickup flows
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_connect_subscribe_sleep_empty_ping(sn_broker: Any) -> None:
    _broker, gw, port, _tcp = sn_broker
    client = await SnClient.create(port)
    try:
        client.connect("collector-1")
        connack = await client.recv()
        assert connack == b"\x03\x05\x00"

        client.subscribe_predefined(1, msg_id=1)
        suback = await client.recv()
        assert suback == bytes.fromhex("0813200001000100")

        client.disconnect(3600)
        disc = await client.recv()
        assert disc == b"\x02\x18"  # gateway acknowledges without duration

        # Empty pull (no instructions): PINGRESP.
        client.pingreq("collector-1")
        pingresp = await client.recv()
        assert pingresp == b"\x02\x17"

        snap = gw.snapshot()
        assert snap["devices"]["collector-1"]["subscriptions"] == {"1": "cmd/device-1"}
        assert snap["error_counts"] == {"pull_pingresp": 1}
    finally:
        client.close()


@pytest.mark.asyncio
async def test_fifo_order_binary_payload_extended_length_and_ack(sn_broker: Any) -> None:
    broker, gw, port, _tcp = sn_broker
    client = await SnClient.create(port)
    try:
        client.connect("bin-dev")
        assert (await client.recv()) == b"\x03\x05\x00"
        client.subscribe_predefined(1, 1)
        assert (await client.recv()) == bytes.fromhex("0813200001000100")
        client.disconnect(600)
        assert (await client.recv()) == b"\x02\x18"

        payload_a = b"first-instruction"
        payload_b = bytes(range(256)) * 4  # exactly 1 KiB, arbitrary bytes
        await publish_in_process(broker, "cmd/device-1", payload_a)
        await publish_in_process(broker, "cmd/device-1", payload_b)
        await wait_until(lambda: gw.snapshot()["devices"]["bin-dev"]["buffered"] == 2)

        client.pingreq("bin-dev")
        pub1 = parse_publish(await client.recv())
        assert pub1 == {
            "dup": False, "qos": 1, "retain": False, "topic_type": 1,
            "topic_id": 1, "msg_id": 1, "payload": payload_a, "extended": False,
        }
        client.puback(pub1["topic_id"], pub1["msg_id"])
        await wait_until(lambda: gw.snapshot()["devices"]["bin-dev"]["acked"] == 1)

        client.pingreq("bin-dev")
        pub2 = parse_publish(await client.recv())
        assert pub2["extended"] is True  # 1033-byte frame uses extended length
        assert pub2["dup"] is False
        assert pub2["qos"] == 1 and pub2["topic_type"] == 1
        assert pub2["topic_id"] == 1 and pub2["msg_id"] == 2
        assert pub2["payload"] == payload_b

        client.puback(pub2["topic_id"], pub2["msg_id"])
        await wait_until(lambda: gw.snapshot()["devices"]["bin-dev"]["acked"] == 2)

        client.pingreq("bin-dev")
        assert await client.recv() == b"\x02\x17"

        snap = gw.snapshot()["devices"]["bin-dev"]
        assert snap["inflight"] is None and snap["buffered"] == 0
        assert snap["delivered"] == 2 and snap["acked"] == 2
    finally:
        client.close()


@pytest.mark.asyncio
async def test_two_identical_publishes_are_two_instructions(sn_broker: Any) -> None:
    broker, gw, port, _tcp = sn_broker
    client = await SnClient.create(port)
    try:
        client.connect("same-bytes")
        await client.recv()
        client.subscribe_predefined(2, 1)  # topic id 2 -> cmd/device-2
        await client.recv()

        same = b"\xde\xad\xbe\xef-duplicate-body"
        await publish_in_process(broker, "cmd/device-2", same)
        await publish_in_process(broker, "cmd/device-2", same)
        await wait_until(lambda: gw.snapshot()["devices"]["same-bytes"]["buffered"] == 2)

        client.pingreq("same-bytes")
        p1 = parse_publish(await client.recv())
        client.puback(p1["topic_id"], p1["msg_id"])
        await wait_until(lambda: gw.snapshot()["devices"]["same-bytes"]["acked"] == 1)

        client.pingreq("same-bytes")
        p2 = parse_publish(await client.recv())
        assert p2["payload"] == same and p1["payload"] == same
        assert p2["msg_id"] != p1["msg_id"]  # two independent instructions
        client.puback(p2["topic_id"], p2["msg_id"])
        await wait_until(lambda: gw.snapshot()["devices"]["same-bytes"]["acked"] == 2)

        client.pingreq("same-bytes")
        assert await client.recv() == b"\x02\x17"
    finally:
        client.close()


@pytest.mark.asyncio
async def test_missing_ack_redelivers_same_instruction_with_dup(sn_broker: Any) -> None:
    broker, gw, port, _tcp = sn_broker
    client = await SnClient.create(port)
    try:
        client.connect("redrop")
        await client.recv()
        client.subscribe_predefined(1, 1)
        await client.recv()
        await publish_in_process(broker, "cmd/device-1", b"need-ack")
        await wait_until(lambda: gw.snapshot()["devices"]["redrop"]["buffered"] == 1)

        client.pingreq("redrop")
        first = parse_publish(await client.recv())
        assert first["dup"] is False and first["msg_id"] == 1
        # No PUBACK: next wake must redeliver the same instruction.
        client.pingreq("redrop")
        redelivered = parse_publish(await client.recv())
        assert redelivered["dup"] is True
        assert redelivered["topic_id"] == first["topic_id"]
        assert redelivered["msg_id"] == first["msg_id"]
        assert redelivered["payload"] == first["payload"] == b"need-ack"

        # Now confirm: subsequent pull is empty.
        client.puback(redelivered["topic_id"], redelivered["msg_id"])
        await wait_until(lambda: gw.snapshot()["devices"]["redrop"]["acked"] == 1)
        client.pingreq("redrop")
        assert await client.recv() == b"\x02\x17"
        snap = gw.snapshot()["devices"]["redrop"]
        assert snap["inflight"] is None and snap["redelivered"] == 1
    finally:
        client.close()


@pytest.mark.asyncio
async def test_two_devices_same_topic_are_independent(sn_broker: Any) -> None:
    broker, gw, port, _tcp = sn_broker
    a = await SnClient.create(port)
    b = await SnClient.create(port)
    rogue = await SnClient.create(port)
    try:
        a.connect("device-A")
        assert (await a.recv()) == b"\x03\x05\x00"
        b.connect("device-B")
        assert (await b.recv()) == b"\x03\x05\x00"
        a.subscribe_predefined(10, 1)  # 10 -> cmd/shared
        assert (await a.recv()) == bytes.fromhex("081320000a000100")
        b.subscribe_predefined(10, 1)
        assert (await b.recv()) == bytes.fromhex("081320000a000100")

        await publish_in_process(broker, "cmd/shared", b"shared-1")
        await publish_in_process(broker, "cmd/shared", b"shared-2")
        await wait_until(lambda: gw.snapshot()["devices"]["device-A"]["buffered"] == 2)
        await wait_until(lambda: gw.snapshot()["devices"]["device-B"]["buffered"] == 2)

        # A claims message 1 but never acknowledges.
        a.pingreq("device-A")
        a1 = parse_publish(await a.recv())
        assert a1["payload"] == b"shared-1" and a1["topic_id"] == 10

        # A rogue endpoint sends a well-formed ack carrying A's exact ids:
        # it must NOT settle A's instruction.
        rogue.puback(a1["topic_id"], a1["msg_id"], 0)
        await asyncio.sleep(0.1)
        assert gw.error_counts.get(sn.CAT_PUBACK_UNKNOWN_ENDPOINT, 0) >= 1
        assert gw.snapshot()["devices"]["device-A"]["inflight"] is not None

        # B independently completes both instructions.
        b.pingreq("device-B")
        b1 = parse_publish(await b.recv())
        assert b1["payload"] == b"shared-1"
        b.puback(b1["topic_id"], b1["msg_id"])
        await wait_until(lambda: gw.snapshot()["devices"]["device-B"]["acked"] == 1)

        b.pingreq("device-B")
        b2 = parse_publish(await b.recv())
        assert b2["payload"] == b"shared-2" and b2["msg_id"] == 2
        b.puback(b2["topic_id"], b2["msg_id"])
        await wait_until(lambda: gw.snapshot()["devices"]["device-B"]["acked"] == 2)

        b.pingreq("device-B")
        assert await b.recv() == b"\x02\x17"

        # A is still stuck on message 1; another wake redelivers it.
        a.pingreq("device-A")
        a1r = parse_publish(await a.recv())
        assert a1r["dup"] is True and a1r["msg_id"] == a1["msg_id"]
        a.puback(a1r["topic_id"], a1r["msg_id"])
        await wait_until(lambda: gw.snapshot()["devices"]["device-A"]["acked"] == 1)

        a.pingreq("device-A")
        a2 = parse_publish(await a.recv())
        assert a2["payload"] == b"shared-2" and a2["msg_id"] == 2
        a.puback(a2["topic_id"], a2["msg_id"])
        await wait_until(lambda: gw.snapshot()["devices"]["device-A"]["acked"] == 2)

        a.pingreq("device-A")
        assert await a.recv() == b"\x02\x17"

        # B's confirmations never affected A and vice versa.
        snap = gw.snapshot()
        assert snap["devices"]["device-A"]["acked"] == 2
        assert snap["devices"]["device-B"]["acked"] == 2
        assert snap["devices"]["device-A"]["inflight"] is None
        assert snap["devices"]["device-B"]["inflight"] is None
    finally:
        a.close()
        b.close()
        rogue.close()


@pytest.mark.asyncio
async def test_malformed_datagrams_are_classified_and_do_not_consume(
    sn_broker: Any, caplog: pytest.LogCaptureFixture
) -> None:
    broker, gw, port, _tcp = sn_broker
    client = await SnClient.create(port)
    try:
        client.connect("bad-packet-dev")
        await client.recv()
        client.subscribe_predefined(1, 1)
        await client.recv()
        await publish_in_process(broker, "cmd/device-1", b"survive-bad-packets")
        await wait_until(lambda: gw.snapshot()["devices"]["bad-packet-dev"]["buffered"] == 1)

        client.pingreq("bad-packet-dev")
        good = parse_publish(await client.recv())
        assert good["payload"] == b"survive-bad-packets"

        # --- A battery of malformed / illegal datagrams ---------------------
        bad_frames: list[tuple[bytes, str]] = [
            (b"", sn.CAT_EMPTY_DATAGRAM),
            (b"\x01", sn.CAT_LENGTH_FIELD_TRUNCATED),
            (b"\x01\x00", sn.CAT_LENGTH_FIELD_TRUNCATED),
            (b"\x0a\x04\x04", sn.CAT_LENGTH_MISMATCH),
            (b"\x02\x17\x00\x00", sn.CAT_LENGTH_MISMATCH),
            (build_frame(sn.MSG_SUBSCRIBE, b"\x21\x00"), sn.CAT_BODY_TRUNCATED),
            (build_frame(sn.MSG_PUBACK, u16(good["topic_id"]) + u16(good["msg_id"])), sn.CAT_BODY_TRUNCATED),
            (build_frame(sn.MSG_CONNECT, bytes([0x04, 0x02]) + u16(60) + b"x"), sn.CAT_ILLEGAL_FIELD),
            (build_frame(sn.MSG_SUBSCRIBE, bytes([0x61]) + u16(9) + u16(1)), sn.CAT_ILLEGAL_FIELD),
            (build_frame(sn.MSG_SUBSCRIBE, bytes([0x23]) + u16(9) + u16(1)), sn.CAT_ILLEGAL_FIELD),
            (build_frame(0x2F, b""), sn.CAT_UNKNOWN_MESSAGE_TYPE),
            # Well-formed but unsuccessful ack with the correct leading ids.
            (
                build_frame(sn.MSG_PUBACK, u16(good["topic_id"]) + u16(good["msg_id"]) + bytes([1])),
                sn.CAT_PUBACK_BAD_RETURN_CODE,
            ),
            # Well-formed ack from the correct endpoint but wrong message id.
            (build_frame(sn.MSG_PUBACK, u16(good["topic_id"]) + u16(999) + bytes([0])), sn.CAT_PUBACK_ID_MISMATCH),
        ]
        # An empty UDP datagram cannot be sent through asyncio's datagram
        # transport (it skips zero-length payloads); use a raw socket, as a
        # real misbehaving device/test harness would.
        raw_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            for data, category in bad_frames:
                if data == b"":
                    raw_sock.sendto(data, (HOST, port))
                else:
                    client.send_raw(data)
        finally:
            raw_sock.close()
        await asyncio.sleep(0.3)
        client.drain()  # no replies are expected from the rejected frames

        counts = gw.error_counts
        for _data, category in bad_frames:
            assert counts.get(category, 0) >= 1, f"missing observable category {category}: {counts}"

        # Logs carry the stable category tokens (observable via caplog).
        caplog_text = caplog.text
        for token in (
            "category=length_field_truncated",
            "category=length_mismatch",
            "category=body_truncated",
            "category=illegal_field",
            "category=unknown_message_type",
            "category=puback_bad_return_code",
            "category=puback_id_mismatch",
        ):
            assert token in caplog_text, f"expected log token {token!r} in:\n{caplog_text[-2000:]}"

        # Broker is still healthy and the instruction is still in flight.
        assert broker.transitions.is_started()
        snap = gw.snapshot()["devices"]["bad-packet-dev"]
        assert snap["inflight"] is not None
        assert snap["inflight"]["msg_id"] == good["msg_id"]

        # A legal confirmation now settles it; next pull is empty.
        client.puback(good["topic_id"], good["msg_id"], 0)
        await wait_until(lambda: gw.snapshot()["devices"]["bad-packet-dev"]["acked"] == 1)
        client.pingreq("bad-packet-dev")
        assert await client.recv() == b"\x02\x17"
    finally:
        client.close()


@pytest.mark.asyncio
async def test_spoofed_endpoint_ack_with_correct_ids_does_not_settle(sn_broker: Any) -> None:
    broker, gw, port, _tcp = sn_broker
    device = await SnClient.create(port)
    spoof = await SnClient.create(port)
    try:
        device.connect("real-device")
        await device.recv()
        device.subscribe_predefined(1, 1)
        await device.recv()
        await publish_in_process(broker, "cmd/device-1", b"secure-ack")
        await wait_until(lambda: gw.snapshot()["devices"]["real-device"]["buffered"] == 1)

        device.pingreq("real-device")
        pub = parse_publish(await device.recv())

        # Crafted ack from a different UDP endpoint, with the exact correct
        # topic id and message id (and success code).
        spoof.puback(pub["topic_id"], pub["msg_id"], 0)
        await asyncio.sleep(0.2)
        assert gw.error_counts.get(sn.CAT_PUBACK_UNKNOWN_ENDPOINT, 0) >= 1
        assert gw.snapshot()["devices"]["real-device"]["inflight"] is not None

        # The real endpoint's valid ack settles the instruction.
        device.puback(pub["topic_id"], pub["msg_id"], 0)
        await wait_until(lambda: gw.snapshot()["devices"]["real-device"]["acked"] == 1)
        device.pingreq("real-device")
        assert await device.recv() == b"\x02\x17"
    finally:
        device.close()
        spoof.close()


@pytest.mark.asyncio
async def test_short_length_0xff_and_extended_inbound_accepted(sn_broker: Any) -> None:
    _broker, gw, port, _tcp = sn_broker
    client = await SnClient.create(port)
    try:
        # Extended-length CONNECT with a 300-char ClientId exercises inbound
        # 3-byte length decoding (frame total = 3 + 1 + 4 + 300 = 308).
        long_id = "A" * 300
        client.connect(long_id)
        connack = await client.recv(timeout=5)
        assert connack == b"\x03\x05\x00"
        assert long_id in gw.snapshot()["devices"]

        # A datagram whose short length byte is 0xFF (total 255) must be
        # accepted as short form, not mistaken for the extended marker 0x01.
        client_id = b"B" * 252
        datagram = b"\xff" + bytes([sn.MSG_PINGREQ]) + client_id  # 1 + 1 + 252 = 254? adjust below
        # Build an exactly-255-byte datagram: length byte 0xFF declares 255.
        body = b"C" * (255 - 2)  # after length+type: 253 body bytes
        datagram = b"\xff" + bytes([sn.MSG_PINGREQ]) + body
        assert len(datagram) == 255
        client.send_raw(datagram)
        reply = await client.recv(timeout=5)
        assert reply == b"\x02\x17"  # unknown ClientId -> PINGRESP
        assert gw.error_counts.get(sn.CAT_PINGREQ_UNKNOWN_CLIENT, 0) >= 1
    finally:
        client.close()


# ---------------------------------------------------------------------------
# Coexistence with ordinary MQTT 3.1.1 clients (real TCP listener)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_mqtt_tcp_and_sn_traffic_coexist(sn_broker: Any) -> None:
    import paho.mqtt.client as mqtt

    broker, gw, sn_port, tcp_port = sn_broker
    sn_client = await SnClient.create(sn_port)

    mqtt_events: dict[str, Any] = {}
    received: asyncio.Queue[bytes] = asyncio.Queue()
    connected = asyncio.Event()
    subscribed = asyncio.Event()

    def on_connect(client: Any, userdata: Any, flags: Any, reason_code: Any, properties: Any = None) -> None:
        mqtt_events["connect_rc"] = str(reason_code)
        connected.set()
        client.subscribe("tcp/chat", qos=1)

    def on_subscribe(client: Any, userdata: Any, mid: int, reason_codes: Any, properties: Any = None) -> None:
        subscribed.set()

    def on_message(client: Any, userdata: Any, message: Any) -> None:
        received.put_nowait(bytes(message.payload))

    sub = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="tcp-subscriber",
    )
    sub.on_connect = on_connect
    sub.on_subscribe = on_subscribe
    sub.on_message = on_message
    sub.connect(HOST, tcp_port, keepalive=30)
    sub.loop_start()

    pub = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="tcp-publisher",
    )
    pub.connect(HOST, tcp_port, keepalive=30)
    pub.loop_start()

    try:
        await asyncio.wait_for(connected.wait(), timeout=5)
        await asyncio.wait_for(subscribed.wait(), timeout=5)

        # Ordinary MQTT publish/subscribe keeps working.
        info = pub.publish("tcp/chat", b"ordinary-mqtt-311", qos=1)
        info.wait_for_publish(timeout=5)
        payload = await asyncio.wait_for(received.get(), timeout=5)
        assert payload == b"ordinary-mqtt-311"

        # The same console-style MQTT publish reaches the SN pickup gateway
        # through the configured predefined topic mapping.
        sn_client.connect("coexist-dev")
        assert await sn_client.recv() == b"\x03\x05\x00"
        sn_client.subscribe_predefined(1, 1)
        assert await sn_client.recv() == bytes.fromhex("0813200001000100")

        info = pub.publish("cmd/device-1", b"from-mqtt-console", qos=1)
        info.wait_for_publish(timeout=5)
        await wait_until(lambda: gw.snapshot()["devices"]["coexist-dev"]["buffered"] == 1)

        sn_client.pingreq("coexist-dev")
        push = parse_publish(await sn_client.recv())
        assert push["payload"] == b"from-mqtt-console"
        sn_client.puback(push["topic_id"], push["msg_id"])
        await wait_until(lambda: gw.snapshot()["devices"]["coexist-dev"]["acked"] == 1)
        sn_client.pingreq("coexist-dev")
        assert await sn_client.recv() == b"\x02\x17"

        # TCP traffic still flows while the SN device is idle/confirmed.
        info = pub.publish("tcp/chat", b"second-tcp-message", qos=0)
        info.wait_for_publish(timeout=5)
        assert await asyncio.wait_for(received.get(), timeout=5) == b"second-tcp-message"
        assert broker.transitions.is_started()
    finally:
        sn_client.close()
        sub.loop_stop()
        pub.loop_stop()
        with suppress(Exception):
            sub.disconnect()
        with suppress(Exception):
            pub.disconnect()


# ---------------------------------------------------------------------------
# YAML configuration path (hyphenated keys, `type: udp`)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_yaml_config_with_hyphen_predefined_topics(tmp_path: Path) -> None:
    from amqtt.utils import read_yaml_config

    config_file = tmp_path / "amqtt-sn.yaml"
    config_file.write_text(
        """
listeners:
  default:
    type: tcp
    bind: 127.0.0.1:0
  river-sn:
    type: udp
    bind: 127.0.0.1:0
    predefined-topics:
      42: river/cmd/collector
plugins:
  amqtt.plugins.authentication.AnonymousAuthPlugin:
    allow_anonymous: true
""",
        encoding="utf-8",
    )
    config = read_yaml_config(config_file)
    assert config is not None
    broker = Broker(config)
    await broker.start()
    try:
        gw = broker.get_mqtt_sn_gateway("river-sn")
        assert gw is not None
        assert gw.topic_map == {42: "river/cmd/collector"}
        client = await SnClient.create(gw.local_port)
        try:
            client.connect("yaml-device")
            assert await client.recv() == b"\x03\x05\x00"
            client.subscribe_predefined(42, 7)
            assert await client.recv() == bytes.fromhex("081320002a000700")
            client.pingreq("yaml-device")
            assert await client.recv() == b"\x02\x17"
        finally:
            client.close()
    finally:
        await broker.shutdown()
