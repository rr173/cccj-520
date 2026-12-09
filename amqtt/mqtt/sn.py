"""Compatibility shim for the MQTT-SN 1.2 codec/gateway.

The canonical implementation lives in :mod:`amqtt.mqtt_sn`; this module
re-exports its public API for callers that look for the MQTT-SN codec next to
the MQTT 3.1.1 packet modules.
"""

from __future__ import annotations

from amqtt.mqtt_sn.codec import (
    CAT_BODY_TRUNCATED,
    CAT_ILLEGAL_FIELD,
    CAT_LENGTH_FIELD_TRUNCATED,
    CAT_LENGTH_MISMATCH,
    CAT_UNKNOWN_MESSAGE_TYPE,
    Frame,
    SnProtocolError,
    decode_frame,
    encode_connack,
    encode_disconnect,
    encode_pingresp,
    encode_publish,
    encode_suback,
    parse_puback,
    parse_subscribe,
)
from amqtt.mqtt_sn.gateway import MQTTSNGateway

__all__ = [
    "CAT_BODY_TRUNCATED",
    "CAT_ILLEGAL_FIELD",
    "CAT_LENGTH_FIELD_TRUNCATED",
    "CAT_LENGTH_MISMATCH",
    "CAT_UNKNOWN_MESSAGE_TYPE",
    "Frame",
    "MQTTSNGateway",
    "SnProtocolError",
    "decode_frame",
    "encode_connack",
    "encode_disconnect",
    "encode_pingresp",
    "encode_publish",
    "encode_suback",
    "parse_puback",
    "parse_subscribe",
]
