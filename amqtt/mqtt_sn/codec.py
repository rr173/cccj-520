"""MQTT-SN 1.2 wire codec.

This module implements the subset of the MQTT-SN 1.2 protocol used by the
aMQTT downlink pickup gateway:

* CONNECT / CONNACK
* SUBSCRIBE / SUBACK (pre-defined topic identifiers, QoS 1)
* DISCONNECT (with optional sleep duration)
* PINGREQ (with optional ClientId) / PINGRESP
* gateway -> device PUBLISH (QoS 1, pre-defined topic id)
* device -> gateway PUBACK

Every UDP datagram carries exactly one MQTT-SN frame.  Both the short
(1 byte length) and the extended (``0x01`` + 2 bytes length) length encodings
are accepted and produced when the frame is larger than 254 bytes.

The decoder is strict: every malformed datagram raises
:class:`SnProtocolError` carrying a stable, observable ``category`` token.
The gateway never lets a decoding error consume a queued instruction.
"""

from __future__ import annotations

from dataclasses import dataclass
import struct
from typing import Any

# ---------------------------------------------------------------------------
# Message types (MQTT-SN 1.2, Table 3 -- the on-the-wire values)
# ---------------------------------------------------------------------------

MSG_ADVERTISE = 0x00
MSG_SEARCHGW = 0x01
MSG_GWINFO = 0x02
MSG_CONNECT = 0x04
MSG_CONNACK = 0x05
MSG_WILLTOPICREQ = 0x06
MSG_WILLTOPIC = 0x07
MSG_WILLMSGREQ = 0x08
MSG_WILLMSG = 0x09
MSG_REGISTER = 0x0A
MSG_REGACK = 0x0B
MSG_PUBLISH = 0x0C
MSG_PUBACK = 0x0D
MSG_PUBCOMP = 0x0E
MSG_PUBREC = 0x0F
MSG_PUBREL = 0x10
MSG_SUBSCRIBE = 0x12
MSG_SUBACK = 0x13
MSG_UNSUBSCRIBE = 0x14
MSG_UNSUBACK = 0x15
MSG_PINGREQ = 0x16
MSG_PINGRESP = 0x17
MSG_DISCONNECT = 0x18
MSG_WILLTOPICUPD = 0x1A
MSG_WILLTOPICRESP = 0x1B
MSG_WILLMSGUPD = 0x1C
MSG_WILLMSGRESP = 0x1D
MSG_ENCAPSULATED = 0xFE

# Message types that travel from a device to the gateway in the scope of this
# gateway (used to spot replies sent in the wrong direction).
DEVICE_TO_GATEWAY_TYPES = frozenset(
    {
        MSG_CONNECT,
        MSG_WILLTOPIC,
        MSG_WILLMSG,
        MSG_REGISTER,
        MSG_PUBLISH,
        MSG_PUBACK,
        MSG_PUBCOMP,
        MSG_PUBREC,
        MSG_PUBREL,
        MSG_SUBSCRIBE,
        MSG_UNSUBSCRIBE,
        MSG_PINGREQ,
        MSG_DISCONNECT,
        MSG_WILLTOPICUPD,
        MSG_WILLMSGUPD,
    },
)

KNOWN_MESSAGE_TYPES = frozenset(
    {
        MSG_ADVERTISE,
        MSG_SEARCHGW,
        MSG_GWINFO,
        MSG_CONNECT,
        MSG_CONNACK,
        MSG_WILLTOPICREQ,
        MSG_WILLTOPIC,
        MSG_WILLMSGREQ,
        MSG_WILLMSG,
        MSG_REGISTER,
        MSG_REGACK,
        MSG_PUBLISH,
        MSG_PUBACK,
        MSG_PUBCOMP,
        MSG_PUBREC,
        MSG_PUBREL,
        MSG_SUBSCRIBE,
        MSG_SUBACK,
        MSG_UNSUBSCRIBE,
        MSG_UNSUBACK,
        MSG_PINGREQ,
        MSG_PINGRESP,
        MSG_DISCONNECT,
        MSG_WILLTOPICUPD,
        MSG_WILLTOPICRESP,
        MSG_WILLMSGUPD,
        MSG_WILLMSGRESP,
        MSG_ENCAPSULATED,
    },
)

# ---------------------------------------------------------------------------
# Flags byte bits
# ---------------------------------------------------------------------------

FLAG_DUP = 0x80
FLAG_QOS_MASK = 0x60
FLAG_QOS_SHIFT = 5
FLAG_RETAIN = 0x10
FLAG_WILL = 0x08
FLAG_CLEAN_SESSION = 0x04
FLAG_TOPIC_TYPE_MASK = 0x03

TOPIC_TYPE_NORMAL = 0x00
TOPIC_TYPE_PREDEFINED = 0x01
TOPIC_TYPE_SHORT = 0x02
TOPIC_TYPE_RESERVED = 0x03

# ---------------------------------------------------------------------------
# Return codes
# ---------------------------------------------------------------------------

RC_ACCEPTED = 0x00
RC_REJECTED_CONGESTION = 0x01
RC_REJECTED_INVALID_TOPIC_ID = 0x02
RC_NOT_SUPPORTED = 0x03

MQTT_SN_PROTOCOL_ID = 0x01

# Maximum payload we promise to carry for a single instruction (1 KiB).
MAX_INSTRUCTION_PAYLOAD = 1024

# ---------------------------------------------------------------------------
# Stable error categories (observable via logs and gateway.error_counts)
# ---------------------------------------------------------------------------

CAT_EMPTY_DATAGRAM = "empty_datagram"
CAT_LENGTH_FIELD_TRUNCATED = "length_field_truncated"
CAT_LENGTH_INVALID = "length_invalid"
CAT_LENGTH_MISMATCH = "length_mismatch"
CAT_BODY_TRUNCATED = "body_truncated"
CAT_BODY_TOO_LONG = "body_too_long"
CAT_ILLEGAL_FIELD = "illegal_field"
CAT_UNKNOWN_MESSAGE_TYPE = "unknown_message_type"
CAT_UNEXPECTED_MESSAGE_TYPE = "unexpected_message_type"
CAT_CONNECT_MISSING_CLIENT_ID = "connect_missing_client_id"
CAT_SUBSCRIBE_UNSUPPORTED_TOPIC_TYPE = "subscribe_unsupported_topic_type"
CAT_SUBSCRIBE_UNKNOWN_TOPIC_ID = "subscribe_unknown_topic_id"
CAT_SUBSCRIBE_NO_REGISTRATION = "subscribe_no_registration"
CAT_PINGREQ_UNKNOWN_CLIENT = "pingreq_unknown_client"
CAT_PUBACK_UNKNOWN_ENDPOINT = "puback_unknown_endpoint"
CAT_PUBACK_UNKNOWN_DEVICE = "puback_unknown_device"
CAT_PUBACK_ENDPOINT_MISMATCH = "puback_endpoint_mismatch"
CAT_PUBACK_NO_INFLIGHT = "puback_no_inflight"
CAT_PUBACK_ID_MISMATCH = "puback_id_mismatch"
CAT_PUBACK_BAD_RETURN_CODE = "puback_bad_return_code"
CAT_UPLINK_UNSUPPORTED = "uplink_publish_unsupported"
CAT_REGISTER_UNSUPPORTED = "register_unsupported"
CAT_INTERNAL = "internal_error"


class SnProtocolError(Exception):
    """Raised when an MQTT-SN datagram cannot be decoded or violates the protocol.

    ``category`` is a stable, machine-readable token describing the error
    class.  The gateway records it in its counters and logs it, but it never
    propagates out of the datagram handler.
    """

    def __init__(self, category: str, detail: str = "", *, msg_type: int | None = None) -> None:
        super().__init__(f"[{category}] {detail}".strip())
        self.category = category
        self.detail = detail
        self.msg_type = msg_type


@dataclass(frozen=True)
class Frame:
    """A decoded MQTT-SN frame.

    Attributes:
        msg_type: message type byte (after the length field).
        declared_length: total frame length declared by the length field,
            including the length field itself and the type byte.
        length_width: number of bytes occupied by the length field (1 or 3).
        body: bytes following the message type byte.
        raw: the original datagram.

    """

    msg_type: int
    declared_length: int
    length_width: int
    body: bytes
    raw: bytes


def _u16(data: bytes, offset: int) -> int:
    return struct.unpack_from(">H", data, offset)[0]


def decode_frame(data: bytes | bytearray) -> Frame:
    """Decode exactly one MQTT-SN frame from a UDP datagram.

    Raises :class:`SnProtocolError` with a specific category for every
    malformed input.
    """
    raw = bytes(data)
    if len(raw) == 0:
        raise SnProtocolError(CAT_EMPTY_DATAGRAM, "datagram is empty")

    first = raw[0]
    if first == 0x01:
        # Extended length: marker 0x01 followed by the 16-bit total length.
        if len(raw) < 3:
            raise SnProtocolError(
                CAT_LENGTH_FIELD_TRUNCATED,
                f"extended length field needs 3 bytes, datagram has {len(raw)}",
            )
        declared = _u16(raw, 1)
        width = 3
    else:
        # Short length: the single byte is the total frame length.  Value 0
        # cannot be a valid frame length (a frame always has at least a type).
        declared = first
        width = 1
        if declared < 2:
            raise SnProtocolError(
                CAT_LENGTH_INVALID,
                f"short length {declared} is smaller than the minimum frame (2)",
            )

    # A frame must at least contain the length field(s) and the type byte.
    if declared < width + 1:
        raise SnProtocolError(
            CAT_LENGTH_INVALID,
            f"declared length {declared} cannot contain length field ({width}) and type byte",
        )

    if declared != len(raw):
        if declared > len(raw):
            direction = "declared greater than datagram (truncated)"
        else:
            direction = "declared smaller than datagram (trailing bytes)"
        raise SnProtocolError(
            CAT_LENGTH_MISMATCH,
            f"declared length {declared} != datagram length {len(raw)}: {direction}",
        )

    msg_type = raw[width]
    body = raw[width + 1 :]
    return Frame(
        msg_type=msg_type,
        declared_length=declared,
        length_width=width,
        body=body,
        raw=raw,
    )


# ---------------------------------------------------------------------------
# Message parsers
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ConnectPacket:
    flags: int
    clean_session: bool
    will: bool
    protocol_id: int
    duration: int
    client_id: str


def parse_connect(frame: Frame) -> ConnectPacket:
    body = frame.body
    if len(body) < 4:
        raise SnProtocolError(
            CAT_BODY_TRUNCATED,
            f"CONNECT body needs flags/protocolId/duration (4 bytes), got {len(body)}",
            msg_type=MSG_CONNECT,
        )
    flags = body[0]
    protocol_id = body[1]
    duration = _u16(body, 2)
    client_bytes = body[4:]
    if protocol_id != MQTT_SN_PROTOCOL_ID:
        raise SnProtocolError(
            CAT_ILLEGAL_FIELD,
            f"unsupported MQTT-SN protocol id {protocol_id} (expected {MQTT_SN_PROTOCOL_ID})",
            msg_type=MSG_CONNECT,
        )
    try:
        client_id = client_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise SnProtocolError(
            CAT_ILLEGAL_FIELD,
            f"CONNECT ClientId is not valid UTF-8: {exc}",
            msg_type=MSG_CONNECT,
        ) from exc
    return ConnectPacket(
        flags=flags,
        clean_session=bool(flags & FLAG_CLEAN_SESSION),
        will=bool(flags & FLAG_WILL),
        protocol_id=protocol_id,
        duration=duration,
        client_id=client_id,
    )


@dataclass(frozen=True)
class SubscribePacket:
    flags: int
    qos: int
    topic_type: int
    msg_id: int
    topic_id: int | None
    topic_name: bytes | None


def parse_subscribe(frame: Frame) -> SubscribePacket:
    body = frame.body
    # flags(1) + MessageId(2) + topic field (>=1)
    if len(body) < 4:
        raise SnProtocolError(
            CAT_BODY_TRUNCATED,
            f"SUBSCRIBE body needs flags/MessageId/topic (>=4 bytes), got {len(body)}",
            msg_type=MSG_SUBSCRIBE,
        )
    flags = body[0]
    qos = (flags & FLAG_QOS_MASK) >> FLAG_QOS_SHIFT
    topic_type = flags & FLAG_TOPIC_TYPE_MASK
    msg_id = _u16(body, 1)
    topic_field = body[3:]

    if qos > 2:
        raise SnProtocolError(
            CAT_ILLEGAL_FIELD,
            f"SUBSCRIBE QoS value {qos} is not 0, 1 or 2",
            msg_type=MSG_SUBSCRIBE,
        )
    if topic_type == TOPIC_TYPE_RESERVED:
        raise SnProtocolError(
            CAT_ILLEGAL_FIELD,
            "SUBSCRIBE TopicIdType 0x03 is reserved",
            msg_type=MSG_SUBSCRIBE,
        )

    topic_id: int | None = None
    topic_name: bytes | None = None
    if topic_type == TOPIC_TYPE_PREDEFINED:
        if len(topic_field) < 2:
            raise SnProtocolError(
                CAT_BODY_TRUNCATED,
                f"SUBSCRIBE predefined TopicId needs 2 bytes, got {len(topic_field)}",
                msg_type=MSG_SUBSCRIBE,
            )
        topic_id = _u16(topic_field, 0)
        if len(topic_field) != 2:
            raise SnProtocolError(
                CAT_BODY_TOO_LONG,
                f"SUBSCRIBE predefined frame has {len(topic_field) - 2} trailing topic bytes",
                msg_type=MSG_SUBSCRIBE,
            )
        if topic_id == 0:
            raise SnProtocolError(
                CAT_ILLEGAL_FIELD,
                "SUBSCRIBE predefined TopicId 0 is not a valid configured identifier",
                msg_type=MSG_SUBSCRIBE,
            )
    elif topic_type == TOPIC_TYPE_SHORT:
        if len(topic_field) < 2:
            raise SnProtocolError(
                CAT_BODY_TRUNCATED,
                "SUBSCRIBE short topic name needs 2 bytes",
                msg_type=MSG_SUBSCRIBE,
            )
        topic_id = _u16(topic_field, 0)
    else:  # TOPIC_TYPE_NORMAL
        if len(topic_field) == 0:
            raise SnProtocolError(
                CAT_BODY_TRUNCATED,
                "SUBSCRIBE normal topic name is empty",
                msg_type=MSG_SUBSCRIBE,
            )
        topic_name = bytes(topic_field)

    return SubscribePacket(
        flags=flags,
        qos=qos,
        topic_type=topic_type,
        msg_id=msg_id,
        topic_id=topic_id,
        topic_name=topic_name,
    )


@dataclass(frozen=True)
class PingReqPacket:
    client_id: str | None


def parse_pingreq(frame: Frame) -> PingReqPacket:
    client_bytes = frame.body
    if not client_bytes:
        return PingReqPacket(client_id=None)
    try:
        return PingReqPacket(client_id=client_bytes.decode("utf-8"))
    except UnicodeDecodeError as exc:
        raise SnProtocolError(
            CAT_ILLEGAL_FIELD,
            f"PINGREQ ClientId is not valid UTF-8: {exc}",
            msg_type=MSG_PINGREQ,
        ) from exc


@dataclass(frozen=True)
class DisconnectPacket:
    duration: int | None


def parse_disconnect(frame: Frame) -> DisconnectPacket:
    body = frame.body
    if len(body) == 0:
        return DisconnectPacket(duration=None)
    if len(body) == 2:
        return DisconnectPacket(duration=_u16(body, 0))
    raise SnProtocolError(
        CAT_ILLEGAL_FIELD,
        f"DISCONNECT body must be empty or exactly 2 duration bytes, got {len(body)}",
        msg_type=MSG_DISCONNECT,
    )


@dataclass(frozen=True)
class PubAckPacket:
    topic_id: int
    msg_id: int
    return_code: int


def parse_puback(frame: Frame) -> PubAckPacket:
    body = frame.body
    # PUBACK: TopicId(2) + MessageId(2) + ReturnCode(1) == 5 body bytes.
    if len(body) < 5:
        raise SnProtocolError(
            CAT_BODY_TRUNCATED,
            f"PUBACK needs TopicId/MessageId/ReturnCode (5 bytes), got {len(body)}",
            msg_type=MSG_PUBACK,
        )
    if len(body) > 5:
        raise SnProtocolError(
            CAT_BODY_TOO_LONG,
            f"PUBACK has {len(body) - 5} trailing bytes after ReturnCode",
            msg_type=MSG_PUBACK,
        )
    return PubAckPacket(
        topic_id=_u16(body, 0),
        msg_id=_u16(body, 2),
        return_code=body[4],
    )


@dataclass(frozen=True)
class PublishPacket:
    dup: bool
    qos: int
    retain: bool
    topic_type: int
    topic_id: int
    msg_id: int | None
    data: bytes


def parse_publish(frame: Frame) -> PublishPacket:
    body = frame.body
    if len(body) < 5:
        raise SnProtocolError(
            CAT_BODY_TRUNCATED,
            f"PUBLISH needs Flags/TopicId/MessageId (5 bytes), got {len(body)}",
            msg_type=MSG_PUBLISH,
        )
    flags = body[0]
    qos = (flags & FLAG_QOS_MASK) >> FLAG_QOS_SHIFT
    topic_type = flags & FLAG_TOPIC_TYPE_MASK
    topic_id = _u16(body, 1)
    offset = 3
    msg_id: int | None = None
    if qos > 0:
        if len(body) < 7:
            raise SnProtocolError(
                CAT_BODY_TRUNCATED,
                f"QoS {qos} PUBLISH needs a 2-byte MessageId",
                msg_type=MSG_PUBLISH,
            )
        msg_id = _u16(body, offset)
        offset += 2
    return PublishPacket(
        dup=bool(flags & FLAG_DUP),
        qos=qos,
        retain=bool(flags & FLAG_RETAIN),
        topic_type=topic_type,
        topic_id=topic_id,
        msg_id=msg_id,
        data=bytes(body[offset:]),
    )


# ---------------------------------------------------------------------------
# Encoders
# ---------------------------------------------------------------------------


def encode_frame(msg_type: int, body: bytes = b"") -> bytes:
    """Encode one MQTT-SN frame with the appropriate length encoding."""
    content = bytes([msg_type]) + bytes(body)
    total = len(content) + 1  # short length byte
    if total >= 255:
        # Extended length: marker 0x01 + big-endian total length (including
        # the three length bytes).  Recompute the total with the 3-byte field.
        total = len(content) + 3
        if total > 0xFFFF:
            raise ValueError(f"MQTT-SN frame too large for one datagram: {total} bytes")
        return b"\x01" + struct.pack(">H", total) + content
    return bytes([total]) + content


def encode_connack(return_code: int = RC_ACCEPTED) -> bytes:
    return encode_frame(MSG_CONNACK, bytes([return_code]))


def encode_pingresp() -> bytes:
    return encode_frame(MSG_PINGRESP)


def encode_disconnect(duration: int | None = None) -> bytes:
    if duration is None:
        return encode_frame(MSG_DISCONNECT)
    return encode_frame(MSG_DISCONNECT, struct.pack(">H", duration & 0xFFFF))


def encode_suback(qos: int, topic_id: int, msg_id: int, return_code: int = RC_ACCEPTED) -> bytes:
    flags = ((qos & 0x03) << FLAG_QOS_SHIFT)  # TopicIdType bits are zero in SUBACK
    body = bytes([flags]) + struct.pack(">HH", topic_id & 0xFFFF, msg_id & 0xFFFF) + bytes([return_code])
    return encode_frame(MSG_SUBACK, body)


def encode_publish(
    topic_id: int,
    msg_id: int,
    payload: bytes | bytearray,
    *,
    qos: int = 1,
    dup: bool = False,
    retain: bool = False,
    topic_type: int = TOPIC_TYPE_PREDEFINED,
) -> bytes:
    if qos not in (0, 1, 2):
        raise ValueError(f"unsupported MQTT-SN QoS: {qos}")
    payload_bytes = bytes(payload)
    if len(payload_bytes) > 0xFFFF - 10:
        raise ValueError("payload too large for a single MQTT-SN datagram")
    flags = (
        (FLAG_DUP if dup else 0)
        | ((qos & 0x03) << FLAG_QOS_SHIFT)
        | (FLAG_RETAIN if retain else 0)
        | (topic_type & FLAG_TOPIC_TYPE_MASK)
    )
    body = bytes([flags]) + struct.pack(">H", topic_id & 0xFFFF)
    if qos > 0:
        body += struct.pack(">H", msg_id & 0xFFFF)
    body += payload_bytes
    return encode_frame(MSG_PUBLISH, body)


def frame_summary(data: bytes | bytearray) -> dict[str, Any]:
    """Best-effort summary used by logging/error records (never raises)."""
    try:
        frame = decode_frame(data)
    except SnProtocolError as exc:
        return {"category": exc.category, "msg_type": exc.msg_type}
    except Exception as exc:  # noqa: BLE001
        return {"category": CAT_INTERNAL, "error": type(exc).__name__}
    return {"msg_type": frame.msg_type, "length": frame.declared_length}
