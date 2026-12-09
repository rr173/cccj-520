"""Top-level compatibility module for the aMQTT MQTT-SN 1.2 gateway.

The canonical package is :mod:`amqtt.mqtt_sn`; this module re-exports the
gateway and codec entry points.
"""

from __future__ import annotations

from amqtt.mqtt_sn.codec import SnProtocolError, decode_frame
from amqtt.mqtt_sn.gateway import MQTTSNGateway

__all__ = ["MQTTSNGateway", "SnProtocolError", "decode_frame"]
