"""MQTT-SN 1.2 support for aMQTT.

This package provides a UDP MQTT-SN 1.2 *downlink pickup* gateway.  It lets
MQTT-SN collector firmware subscribe to pre-defined topic ids (each mapped to
one ordinary MQTT topic in the broker configuration), sleep with a
Duration-bearing DISCONNECT and collect buffered instructions with a
ClientId-bearing PINGREQ, confirming each QoS 1 PUBLISH with a PUBACK.

The wire codec lives in :mod:`amqtt.mqtt_sn.codec`; the gateway itself is
:class:`amqtt.mqtt_sn.gateway.MQTTSNGateway` (also available as
``amqtt.mqtt_sn.MQTTSNGateway``).
"""

from __future__ import annotations

from amqtt.mqtt_sn import codec
from amqtt.mqtt_sn.codec import (
    CAT_BODY_TRUNCATED,
    CAT_CONNECT_MISSING_CLIENT_ID,
    CAT_EMPTY_DATAGRAM,
    CAT_ILLEGAL_FIELD,
    CAT_LENGTH_FIELD_TRUNCATED,
    CAT_LENGTH_INVALID,
    CAT_LENGTH_MISMATCH,
    CAT_PUBACK_BAD_RETURN_CODE,
    CAT_PUBACK_ENDPOINT_MISMATCH,
    CAT_PUBACK_ID_MISMATCH,
    CAT_PUBACK_NO_INFLIGHT,
    CAT_PUBACK_UNKNOWN_ENDPOINT,
    CAT_PUBACK_UNKNOWN_DEVICE,
    CAT_PINGREQ_UNKNOWN_CLIENT,
    CAT_SUBSCRIBE_NO_REGISTRATION,
    CAT_SUBSCRIBE_UNKNOWN_TOPIC_ID,
    CAT_SUBSCRIBE_UNSUPPORTED_TOPIC_TYPE,
    CAT_UNKNOWN_MESSAGE_TYPE,
    Frame,
    SnProtocolError,
    decode_frame,
    encode_connack,
    encode_disconnect,
    encode_frame,
    encode_pingresp,
    encode_publish,
    encode_suback,
    parse_connect,
    parse_disconnect,
    parse_pingreq,
    parse_puback,
    parse_subscribe,
)

__all__ = [
    "CAT_BODY_TRUNCATED",
    "CAT_CONNECT_MISSING_CLIENT_ID",
    "CAT_EMPTY_DATAGRAM",
    "CAT_ILLEGAL_FIELD",
    "CAT_LENGTH_FIELD_TRUNCATED",
    "CAT_LENGTH_INVALID",
    "CAT_LENGTH_MISMATCH",
    "CAT_PUBACK_BAD_RETURN_CODE",
    "CAT_PUBACK_ENDPOINT_MISMATCH",
    "CAT_PUBACK_ID_MISMATCH",
    "CAT_PUBACK_NO_INFLIGHT",
    "CAT_PUBACK_UNKNOWN_ENDPOINT",
    "CAT_PUBACK_UNKNOWN_DEVICE",
    "CAT_PINGREQ_UNKNOWN_CLIENT",
    "CAT_SUBSCRIBE_NO_REGISTRATION",
    "CAT_SUBSCRIBE_UNKNOWN_TOPIC_ID",
    "CAT_SUBSCRIBE_UNSUPPORTED_TOPIC_TYPE",
    "CAT_UNKNOWN_MESSAGE_TYPE",
    "Frame",
    "MQTTSNGateway",
    "SnProtocolError",
    "codec",
    "decode_frame",
    "encode_connack",
    "encode_disconnect",
    "encode_frame",
    "encode_pingresp",
    "encode_publish",
    "encode_suback",
    "parse_connect",
    "parse_disconnect",
    "parse_pingreq",
    "parse_puback",
    "parse_subscribe",
]


def __getattr__(name: str):  # noqa: ANN202 - PEP 562 lazy export
    if name == "MQTTSNGateway":
        from amqtt.mqtt_sn.gateway import MQTTSNGateway

        return MQTTSNGateway
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
