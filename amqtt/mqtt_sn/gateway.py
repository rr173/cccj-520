"""MQTT-SN 1.2 UDP downlink pickup gateway for aMQTT.

The gateway bridges the ordinary MQTT 3.1.1 broker to MQTT-SN collector
firmware that only speaks MQTT-SN datagrams over UDP.  The supported workflow
is deliberately small and matches the river-collector deployment:

1. the collector opens a UDP endpoint and sends ``CONNECT`` carrying its
   ClientId; the gateway answers ``CONNACK``;
2. it subscribes to one or more *pre-defined* topic ids with QoS 1
   (``SUBSCRIBE`` with TopicIdType=pre-defined); the gateway answers
   ``SUBACK`` and registers the corresponding ordinary MQTT topic with the
   broker;
3. it sends ``DISCONNECT`` with a sleep duration; the gateway acknowledges
   with a duration-less ``DISCONNECT`` and keeps buffering instructions;
4. while asleep it sends a ``PINGREQ`` carrying its ClientId; the gateway
   delivers at most one instruction per wake as a QoS 1 ``PUBLISH`` using the
   configured pre-defined topic id and payload bytes unchanged;
5. the collector confirms with a ``PUBACK`` (topic id + message id +
   ReturnCode=0) from the same UDP endpoint; only then is the instruction
   consumed;
6. an unconfirmed instruction is re-delivered (DUP=1, same ids/payload) on the
   next ``PINGREQ``; when nothing is pending the gateway answers ``PINGRESP``.

Each device has an independent queue and in-flight slot, so two devices
subscribing to the same MQTT topic do not interfere.  All datagram processing
happens sequentially on the event loop thread; malformed datagrams are
classified, counted and logged but can never consume an instruction or stop
the gateway.
"""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import dataclass, field
import itertools
import logging
import time
from typing import TYPE_CHECKING, Any

from amqtt.mqtt_sn import codec as sn
from amqtt.session import Session

if TYPE_CHECKING:
    from amqtt.broker import Broker
    from amqtt.contexts import ListenerConfig

logger = logging.getLogger("amqtt.mqtt_sn")

#: Category used for valid but unsupported MQTT-SN messages (discovery, etc.).
CAT_UNSUPPORTED_MESSAGE = "unsupported_message_type"
CAT_SOCKET_ERROR = "socket_error"
CAT_PULL_QUEUE_TOPIC_UNKNOWN = "pull_queue_topic_unknown"

_ADDR = tuple[str, int]


def normalize_addr(addr: Any) -> _ADDR:
    """Normalize an asyncio UDP peer address to a ``(host, port)`` tuple."""
    if isinstance(addr, tuple) and len(addr) >= 2:
        return (str(addr[0]), int(addr[1]))
    return ("", 0)


def split_bindaddr(bind: str | None, default_port: int = 1885) -> tuple[str | None, int]:
    """Split a ``host:port`` / ``port`` / ``[ipv6]:port`` bind value.

    Mirrors :meth:`amqtt.broker.Broker._split_bindaddr_port` for the UDP
    listener.
    """
    if not bind:
        return (None, default_port)

    def parse_port(text: str) -> int:
        text = text.removeprefix(":")
        return int(text) if text else default_port

    if bind.startswith("["):
        end = bind.index("]")
        return (bind[0 : end + 1], parse_port(bind[end + 1 :]))
    if ":" in bind:
        host, port_text = bind.rsplit(":", 1)
        return (host or None, parse_port(port_text))
    try:
        return (None, parse_port(bind))
    except ValueError:
        return (bind, default_port)


@dataclass
class Instruction:
    """One downlink instruction handed to a device."""

    sequence: int
    mqtt_topic: str
    topic_id: int
    data: bytes
    msg_id: int | None = None


@dataclass
class DeviceState:
    """Per-ClientId gateway state."""

    client_id: str
    session: Session
    addr: _ADDR | None = None
    #: pre-defined topic id -> ordinary MQTT topic
    subscriptions: dict[int, str] = field(default_factory=dict)
    #: ordinary MQTT topic -> pre-defined topic id (reverse index)
    topic_to_id: dict[str, int] = field(default_factory=dict)
    inflight: Instruction | None = None
    next_msg_id: int = 0
    sleep_duration: int | None = None
    last_seen: float = field(default_factory=time.monotonic)
    delivered_count: int = 0
    acked_count: int = 0
    redelivered_count: int = 0


class _SnDatagramProtocol(asyncio.DatagramProtocol):
    """Asyncio UDP protocol that hands every datagram to the gateway."""

    def __init__(self, gateway: MQTTSNGateway) -> None:
        self._gateway = gateway

    def datagram_received(self, data: bytes, addr: Any) -> None:
        self._gateway.enqueue_datagram(data, normalize_addr(addr))

    def error_received(self, exc: Exception) -> None:
        self._gateway.record_error(CAT_SOCKET_ERROR, detail=f"UDP socket error: {exc!r}")

    def connection_lost(self, exc: Exception | None) -> None:
        if exc is not None:
            self._gateway.record_error(CAT_SOCKET_ERROR, detail=f"UDP connection lost: {exc!r}")


class MQTTSNGateway:
    """MQTT-SN 1.2 UDP pickup gateway bound to one configured UDP address."""

    def __init__(
        self,
        broker: Broker,
        listener_name: str,
        config: ListenerConfig | Mapping[str, Any] | dict[str, Any] | None = None,
        loop: asyncio.AbstractEventLoop | None = None,
    ) -> None:
        self.broker = broker
        self.listener_name = listener_name
        self._loop = loop

        bind_value, topic_map_raw = self._extract_config(config)
        self.host, self.port = split_bindaddr(bind_value)
        self.topic_map: dict[int, str] = self._build_topic_map(topic_map_raw)

        self.logger = logger.getChild(listener_name)

        self._devices: dict[str, DeviceState] = {}
        self._endpoints: dict[_ADDR, str] = {}

        #: Stable error-category -> occurrence count (observability).
        self.error_counts: dict[str, int] = {}
        #: Most recent error records, newest last (bounded).
        self.recent_errors: deque[dict[str, Any]] = deque(maxlen=200)

        self._inbox: asyncio.Queue[tuple[bytes, _ADDR]] = asyncio.Queue()
        self._worker: asyncio.Task[None] | None = None
        self._transport: asyncio.DatagramTransport | None = None
        self._closed = False
        self._sequence = itertools.count(1)

    # ------------------------------------------------------------------ config

    @staticmethod
    def _extract_config(config: Any) -> tuple[str | None, Any]:
        if config is None:
            return (None, None)
        # ListenerConfig dataclass (Dictable): attribute access.
        if hasattr(config, "bind") and not isinstance(config, Mapping):
            bind = getattr(config, "bind", None)
            topics = getattr(config, "predefined_topics", None)
            return (bind, topics)
        if isinstance(config, Mapping):
            bind = config.get("bind") or config.get("address") or config.get("listen")
            topics = (
                config.get("predefined_topics")
                or config.get("predefined-topics")
                or config.get("predefined_topic_map")
                or config.get("predefined-topic-map")
                or config.get("topic_map")
                or config.get("topic-map")
                or config.get("topic_ids")
                or config.get("topics")
            )
            return (bind, topics)
        return (None, None)

    @staticmethod
    def _build_topic_map(raw: Any) -> dict[int, str]:
        """Normalize the configured ``topic id -> MQTT topic`` mapping."""
        result: dict[int, str] = {}
        if not raw:
            return result
        if isinstance(raw, Mapping):
            items = raw.items()
        elif isinstance(raw, list):
            # Allow [{"id": 1, "topic": "x"}, ...] style configurations.
            items = []
            for entry in raw:
                if isinstance(entry, Mapping):
                    tid = entry.get("id", entry.get("topic_id", entry.get("topicId")))
                    topic = entry.get("topic", entry.get("name", entry.get("topic_name")))
                    items.append((tid, topic))
            items = list(items)
        else:
            return result

        for raw_id, raw_topic in items:
            try:
                topic_id = int(str(raw_id).strip())
            except (TypeError, ValueError):
                logger.warning("MQTT-SN predefined topic id %r is not an integer; ignored", raw_id)
                continue
            topic = str(raw_topic)
            if not topic:
                logger.warning("MQTT-SN predefined topic %s has an empty topic name; ignored", topic_id)
                continue
            if topic_id == 0 or topic_id == 0xFFFF:
                logger.warning(
                    "MQTT-SN predefined topic id %s is reserved by MQTT-SN 1.2; ignored", topic_id,
                )
                continue
            if topic_id in result and result[topic_id] != topic:
                logger.warning(
                    "MQTT-SN predefined topic id %s mapped twice (%r, %r); keeping the first",
                    topic_id, result[topic_id], topic,
                )
                continue
            if topic in result.values():
                logger.warning(
                    "MQTT-SN topic %r is mapped from more than one predefined id; reverse lookup "
                    "will use the first subscription", topic,
                )
            result[topic_id] = topic
        return result

    # ------------------------------------------------------------- lifecycle

    async def start(self) -> None:
        """Bind the UDP socket and start the sequential datagram worker."""
        if self._transport is not None:
            return
        loop = self._loop or asyncio.get_running_loop()
        transport, _protocol = await loop.create_datagram_endpoint(
            lambda: _SnDatagramProtocol(self),
            local_addr=(self.host or "0.0.0.0", self.port),
        )
        self._transport = transport
        socket = transport.get_extra_info("socket")
        if socket is not None:
            self.host, self.port = socket.getsockname()[:2]
        self._worker = asyncio.create_task(
            self._process_inbox(), name=f"amqtt-mqtt-sn-{self.listener_name}"
        )
        self.logger.info(
            "MQTT-SN 1.2 gateway '%s' listening on UDP %s:%s with %d predefined topic id(s): %s",
            self.listener_name,
            self.host,
            self.port,
            len(self.topic_map),
            ", ".join(f"{tid}->{topic!r}" for tid, topic in sorted(self.topic_map.items())) or "<none>",
        )

    async def stop(self) -> None:
        """Close the UDP socket and stop the worker."""
        if self._closed:
            return
        self._closed = True
        if self._worker is not None:
            self._worker.cancel()
            with suppress(asyncio.CancelledError):
                await self._worker
            self._worker = None
        if self._transport is not None:
            self._transport.close()
            self._transport = None
        self.logger.info("MQTT-SN gateway '%s' stopped", self.listener_name)

    @property
    def local_address(self) -> tuple[str, int] | None:
        if self._transport is None:
            return None
        socket = self._transport.get_extra_info("socket")
        if socket is None:
            return (self.host or "0.0.0.0", self.port)
        return normalize_addr(socket.getsockname())

    @property
    def local_port(self) -> int:
        addr = self.local_address
        return addr[1] if addr else self.port

    # ------------------------------------------------------------- ingestion

    def enqueue_datagram(self, data: bytes, addr: _ADDR) -> None:
        """Called by the UDP protocol; never raises."""
        try:
            self._inbox.put_nowait((bytes(data), addr))
        except asyncio.QueueFull:  # pragma: no cover - unbounded queue
            self.record_error(CAT_INTERNAL, addr, "inbox queue full; datagram dropped")

    async def _process_inbox(self) -> None:
        while True:
            data, addr = await self._inbox.get()
            try:
                await self.handle_datagram(data, addr)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - a bad datagram must never kill the worker
                self.logger.exception("MQTT-SN datagram handler failure for %s", addr)
                self.record_error(sn.CAT_INTERNAL, addr, "unexpected handler exception")
            finally:
                self._inbox.task_done()

    async def handle_datagram(self, data: bytes, addr: _ADDR) -> None:
        """Decode and dispatch one UDP datagram.  All errors are contained."""
        try:
            frame = sn.decode_frame(data)
        except sn.SnProtocolError as exc:
            self.record_error(exc.category, addr, exc.detail, msg_type=exc.msg_type)
            return

        try:
            await self._dispatch(frame, addr)
        except sn.SnProtocolError as exc:
            self.record_error(exc.category, addr, exc.detail, msg_type=exc.msg_type or frame.msg_type)
        except Exception:  # noqa: BLE001
            self.logger.exception(
                "MQTT-SN dispatch failure: msg_type=0x%02X addr=%s bytes=%d",
                frame.msg_type,
                addr,
                len(data),
            )
            self.record_error(sn.CAT_INTERNAL, addr, "unexpected dispatch exception", msg_type=frame.msg_type)

    def record_error(
        self,
        category: str,
        addr: _ADDR | None = None,
        detail: str = "",
        *,
        msg_type: int | None = None,
        client_id: str | None = None,
    ) -> None:
        """Record an observable error category (counter + ring + log)."""
        self.error_counts[category] = self.error_counts.get(category, 0) + 1
        record = {
            "category": category,
            "count": self.error_counts[category],
            "addr": list(addr) if addr else None,
            "client_id": client_id,
            "msg_type": msg_type,
            "detail": detail,
            "time": time.monotonic(),
        }
        self.recent_errors.append(record)
        self.logger.warning(
            "MQTT-SN datagram rejected: category=%s listener=%s addr=%s client=%s "
            "msg_type=%s count=%d detail=%s",
            category,
            self.listener_name,
            f"{addr[0]}:{addr[1]}" if addr else "-",
            client_id or "-",
            f"0x{msg_type:02X}" if msg_type is not None else "-",
            self.error_counts[category],
            detail,
        )

    def _send(self, addr: _ADDR, packet: bytes) -> None:
        if self._transport is None or self._closed:
            self.logger.debug("MQTT-SN gateway closed; dropping reply to %s", addr)
            return
        try:
            self._transport.sendto(packet, addr)
        except Exception:  # noqa: BLE001 - a send failure must not affect other devices
            self.logger.exception("Failed to send MQTT-SN datagram to %s", addr)
            self.record_error(CAT_SOCKET_ERROR, addr, "sendto failed")

    # --------------------------------------------------------------- dispatch

    async def _dispatch(self, frame: sn.Frame, addr: _ADDR) -> None:
        mt = frame.msg_type
        if mt == sn.MSG_CONNECT:
            self._handle_connect(frame, addr)
        elif mt == sn.MSG_SUBSCRIBE:
            await self._handle_subscribe(frame, addr)
        elif mt == sn.MSG_DISCONNECT:
            self._handle_disconnect(frame, addr)
        elif mt == sn.MSG_PINGREQ:
            await self._handle_pingreq(frame, addr)
        elif mt == sn.MSG_PUBACK:
            self._handle_puback(frame, addr)
        elif mt == sn.MSG_PUBLISH:
            # Device uplink publish is explicitly out of scope.  Validate the
            # frame so malformed uplinks are still classified, then ignore it.
            publish = sn.parse_publish(frame)
            self.record_error(
                sn.CAT_UPLINK_UNSUPPORTED,
                addr,
                f"device PUBLISH topic_id={publish.topic_id} qos={publish.qos} is not forwarded",
                msg_type=mt,
            )
        elif mt == sn.MSG_REGISTER:
            self.record_error(
                sn.CAT_REGISTER_UNSUPPORTED,
                addr,
                "dynamic topic registration is not enabled for this gateway",
                msg_type=mt,
            )
        elif mt in (sn.MSG_SEARCHGW, sn.MSG_ADVERTISE, sn.MSG_GWINFO):
            self.record_error(
                CAT_UNSUPPORTED_MESSAGE,
                addr,
                "gateway discovery is not required for the configured static deployment",
                msg_type=mt,
            )
        elif mt in (sn.MSG_CONNACK, sn.MSG_SUBACK, sn.MSG_PINGRESP, sn.MSG_REGACK, sn.MSG_UNSUBACK):
            self.record_error(
                sn.CAT_UNEXPECTED_MESSAGE_TYPE,
                addr,
                f"gateway->device message type 0x{mt:02X} received from a device endpoint",
                msg_type=mt,
            )
        elif mt in sn.KNOWN_MESSAGE_TYPES:
            self.record_error(
                CAT_UNSUPPORTED_MESSAGE,
                addr,
                f"MQTT-SN message type 0x{mt:02X} is not part of the pickup entry point",
                msg_type=mt,
            )
        else:
            self.record_error(
                sn.CAT_UNKNOWN_MESSAGE_TYPE,
                addr,
                f"unknown MQTT-SN message type 0x{mt:02X}",
                msg_type=mt,
            )

    # ------------------------------------------------------------ CONNECT

    def _get_or_create_device(self, client_id: str) -> DeviceState:
        device = self._devices.get(client_id)
        if device is None:
            session = Session()
            session.client_id = client_id
            # The SN device session is a persistent (non-anonymous) offline
            # session: the broker broadcast loop buffers QoS1 messages into
            # session.retained_messages until this gateway pulls them.
            session.clean_session = False
            session.is_anonymous = False
            device = DeviceState(client_id=client_id, session=session)
            self._devices[client_id] = device
            self.logger.info("MQTT-SN device registered: client_id=%s", client_id)
        return device

    def _bind_endpoint(self, client_id: str, addr: _ADDR) -> DeviceState:
        device = self._get_or_create_device(client_id)
        # One registration uses one UDP endpoint; a fresh CONNECT from a new
        # endpoint is a re-registration and rebinds the ClientId.
        for endpoint, existing_id in list(self._endpoints.items()):
            if existing_id == client_id and endpoint != addr:
                del self._endpoints[endpoint]
        previous = self._endpoints.get(addr)
        if previous is not None and previous != client_id:
            self.logger.info(
                "UDP endpoint %s:%s re-registered from client %s to %s",
                addr[0], addr[1], previous, client_id,
            )
        self._endpoints[addr] = client_id
        device.addr = addr
        device.last_seen = time.monotonic()
        return device

    def _handle_connect(self, frame: sn.Frame, addr: _ADDR) -> None:
        connect = sn.parse_connect(frame)
        client_id = connect.client_id
        if not client_id:
            self.record_error(
                sn.CAT_CONNECT_MISSING_CLIENT_ID,
                addr,
                "CONNECT carried an empty ClientId",
                msg_type=sn.MSG_CONNECT,
            )
            self._send(addr, sn.encode_connack(sn.RC_REJECTED_INVALID_TOPIC_ID))
            return

        device = self._bind_endpoint(client_id, addr)
        device.sleep_duration = connect.duration if connect.duration else device.sleep_duration
        self.logger.info(
            "MQTT-SN CONNECT accepted: client_id=%s addr=%s:%s clean_session=%s keep_alive=%s "
            "subscriptions=%d queued_inflight=%s",
            client_id,
            addr[0],
            addr[1],
            connect.clean_session,
            connect.duration,
            len(device.subscriptions),
            "yes" if device.inflight is not None else "no",
        )
        self._send(addr, sn.encode_connack(sn.RC_ACCEPTED))

    # ---------------------------------------------------------- SUBSCRIBE

    async def _handle_subscribe(self, frame: sn.Frame, addr: _ADDR) -> None:
        subscribe = sn.parse_subscribe(frame)

        if subscribe.topic_type != sn.TOPIC_TYPE_PREDEFINED:
            self.record_error(
                sn.CAT_SUBSCRIBE_UNSUPPORTED_TOPIC_TYPE,
                addr,
                f"TopicIdType={subscribe.topic_type} (only pre-defined id 0x01 is supported); "
                f"msg_id={subscribe.msg_id}",
                msg_type=sn.MSG_SUBSCRIBE,
            )
            # Best-effort rejection so a conforming client can react.
            self._send(
                addr,
                sn.encode_suback(
                    subscribe.qos,
                    subscribe.topic_id or 0,
                    subscribe.msg_id,
                    sn.RC_REJECTED_INVALID_TOPIC_ID,
                ),
            )
            return

        topic_id = subscribe.topic_id  # type: ignore[assignment]
        mqtt_topic = self.topic_map.get(topic_id)
        if mqtt_topic is None:
            self.record_error(
                sn.CAT_SUBSCRIBE_UNKNOWN_TOPIC_ID,
                addr,
                f"pre-defined topic id {topic_id} is not in the gateway configuration; msg_id={subscribe.msg_id}",
                msg_type=sn.MSG_SUBSCRIBE,
            )
            self._send(
                addr,
                sn.encode_suback(subscribe.qos, topic_id, subscribe.msg_id, sn.RC_REJECTED_INVALID_TOPIC_ID),
            )
            return

        client_id = self._endpoints.get(addr)
        device = self._devices.get(client_id) if client_id is not None else None
        if device is None:
            self.record_error(
                sn.CAT_SUBSCRIBE_NO_REGISTRATION,
                addr,
                f"SUBSCRIBE for topic id {topic_id} arrived without a prior CONNECT from this endpoint",
                msg_type=sn.MSG_SUBSCRIBE,
            )
            self._send(
                addr,
                sn.encode_suback(subscribe.qos, topic_id, subscribe.msg_id, sn.RC_NOT_SUPPORTED),
            )
            return

        # Register the ordinary MQTT topic with the broker so console publishes
        # (MQTT 3.1.1) are matched and buffered for this device session.
        try:
            granted_qos = await self.broker.add_subscription((mqtt_topic, 1), device.session)
        except Exception:  # noqa: BLE001
            self.logger.exception(
                "broker.add_subscription failed for client %s topic %r", client_id, mqtt_topic,
            )
            self.record_error(
                sn.CAT_INTERNAL,
                addr,
                f"broker subscription failed for topic id {topic_id} -> {mqtt_topic!r}",
                msg_type=sn.MSG_SUBSCRIBE,
                client_id=client_id,
            )
            self._send(
                addr,
                sn.encode_suback(subscribe.qos, topic_id, subscribe.msg_id, sn.RC_NOT_SUPPORTED),
            )
            return

        if granted_qos == 0x80:
            self.record_error(
                sn.CAT_SUBSCRIBE_UNKNOWN_TOPIC_ID,
                addr,
                f"broker rejected subscription to {mqtt_topic!r} (topic filtering)",
                msg_type=sn.MSG_SUBSCRIBE,
                client_id=client_id,
            )
            self._send(
                addr,
                sn.encode_suback(subscribe.qos, topic_id, subscribe.msg_id, sn.RC_NOT_SUPPORTED),
            )
            return

        device.subscriptions[topic_id] = mqtt_topic
        device.topic_to_id[mqtt_topic] = topic_id
        device.last_seen = time.monotonic()
        self.logger.info(
            "MQTT-SN subscription accepted: client_id=%s topic_id=%d -> MQTT topic %r "
            "(msg_id=%d, granted_qos=%d)",
            client_id, topic_id, mqtt_topic, subscribe.msg_id, granted_qos,
        )
        # The granted QoS is 1 for the instruction channel regardless of the
        # requested value in this deployment; echo the broker-granted level.
        self._send(
            addr,
            sn.encode_suback(granted_qos, topic_id, subscribe.msg_id, sn.RC_ACCEPTED),
        )

    # ----------------------------------------------------------- DISCONNECT

    def _handle_disconnect(self, frame: sn.Frame, addr: _ADDR) -> None:
        disconnect = sn.parse_disconnect(frame)
        client_id = self._endpoints.get(addr)
        device = self._devices.get(client_id) if client_id is not None else None
        if device is not None:
            device.sleep_duration = disconnect.duration
            device.last_seen = time.monotonic()
            if disconnect.duration is not None:
                self.logger.info(
                    "MQTT-SN client %s entered sleep for %ss (inflight=%s, buffered=%s)",
                    client_id,
                    disconnect.duration,
                    "yes" if device.inflight is not None else "no",
                    device.session.retained_messages.qsize(),
                )
            else:
                self.logger.info("MQTT-SN client %s disconnected (state retained in process)", client_id)
        else:
            self.record_error(
                sn.CAT_PINGREQ_UNKNOWN_CLIENT,
                addr,
                "DISCONNECT from an unregistered endpoint; acknowledging anyway",
                msg_type=sn.MSG_DISCONNECT,
            )
        # MQTT-SN 1.2 §5.4.21/§6.14: the gateway always acknowledges a
        # DISCONNECT with a DISCONNECT that carries no Duration field.
        self._send(addr, sn.encode_disconnect(None))

    # ------------------------------------------------------------- PINGREQ

    async def _handle_pingreq(self, frame: sn.Frame, addr: _ADDR) -> None:
        ping = sn.parse_pingreq(frame)
        client_id = ping.client_id or self._endpoints.get(addr)
        device = self._devices.get(client_id) if client_id is not None else None
        if device is None:
            self.record_error(
                sn.CAT_PINGREQ_UNKNOWN_CLIENT,
                addr,
                f"PINGREQ for unknown ClientId={client_id!r}; answering PINGRESP",
                msg_type=sn.MSG_PINGREQ,
            )
            self._send(addr, sn.encode_pingresp())
            return

        device.last_seen = time.monotonic()
        await self._pull_one(device, addr)

    async def _pull_one(self, device: DeviceState, reply_addr: _ADDR) -> None:
        """Deliver the next instruction for a wake, or PINGRESP when empty."""
        # 1) An instruction already delivered but not yet confirmed is
        #    re-delivered exactly as QoS 1 duplicate (same ids and bytes).
        if device.inflight is not None:
            inflight = device.inflight
            packet = sn.encode_publish(
                inflight.topic_id,
                inflight.msg_id or 0,
                inflight.data,
                qos=1,
                dup=True,
            )
            self._send(reply_addr, packet)
            device.redelivered_count += 1
            self.error_counts["pull_redeliver"] = self.error_counts.get("pull_redeliver", 0) + 1
            self.logger.info(
                "MQTT-SN redelivery: client_id=%s topic_id=%d msg_id=%d bytes=%d",
                device.client_id, inflight.topic_id, inflight.msg_id, len(inflight.data),
            )
            return

        # 2) Take the next buffered instruction from the broker session queue.
        try:
            message = device.session.retained_messages.get_nowait()
        except asyncio.QueueEmpty:
            message = None

        if message is None:
            # Nothing pending and no unconfirmed instruction: tell the device
            # it may return to sleep.  Empty pulls get the same PINGRESP.
            self._send(reply_addr, sn.encode_pingresp())
            self.error_counts["pull_pingresp"] = self.error_counts.get("pull_pingresp", 0) + 1
            self.logger.debug("MQTT-SN empty pull: client_id=%s -> PINGRESP", device.client_id)
            return

        mqtt_topic = str(message.topic)
        topic_id = device.topic_to_id.get(mqtt_topic)
        if topic_id is None:
            # Defensive: the broker subscription is created together with the
            # device's SN subscription, so this mapping always exists.  Put the
            # message back and report an observable category instead of
            # silently consuming it.
            self.record_error(
                CAT_PULL_QUEUE_TOPIC_UNKNOWN,
                reply_addr,
                f"buffered message on {mqtt_topic!r} has no subscribed predefined id for "
                f"client {device.client_id}",
                client_id=device.client_id,
            )
            device.session.retained_messages.put_nowait(message)
            self._send(reply_addr, sn.encode_pingresp())
            return

        device.next_msg_id = (device.next_msg_id % 0xFFFF) + 1
        msg_id = device.next_msg_id
        instruction = Instruction(
            sequence=next(self._sequence),
            mqtt_topic=mqtt_topic,
            topic_id=topic_id,
            data=bytes(message.data),
            msg_id=msg_id,
        )
        device.inflight = instruction
        device.delivered_count += 1
        self.error_counts["pull_deliver"] = self.error_counts.get("pull_deliver", 0) + 1
        packet = sn.encode_publish(topic_id, msg_id, instruction.data, qos=1, dup=False)
        self._send(reply_addr, packet)
        self.logger.info(
            "MQTT-SN instruction delivered: client_id=%s topic_id=%d mqtt_topic=%r msg_id=%d "
            "bytes=%d sequence=%d",
            device.client_id, topic_id, mqtt_topic, msg_id, len(instruction.data), instruction.sequence,
        )

    # --------------------------------------------------------------- PUBACK

    def _handle_puback(self, frame: sn.Frame, addr: _ADDR) -> None:
        ack = sn.parse_puback(frame)  # strict: 7-byte well-formed PUBACK

        client_id = self._endpoints.get(addr)
        if client_id is None:
            self.record_error(
                sn.CAT_PUBACK_UNKNOWN_ENDPOINT,
                addr,
                f"PUBACK topic_id={ack.topic_id} msg_id={ack.msg_id} rc={ack.return_code} from "
                "an endpoint that never registered a CONNECT",
                msg_type=sn.MSG_PUBACK,
            )
            return

        device = self._devices.get(client_id)
        if device is None or device.addr is None:
            self.record_error(
                sn.CAT_PUBACK_UNKNOWN_DEVICE,
                addr,
                f"PUBACK for client_id={client_id} but no device state exists",
                msg_type=sn.MSG_PUBACK,
                client_id=client_id,
            )
            return

        # The confirmation must originate from the exact UDP endpoint bound to
        # this ClientId for the current registration.  A crafted ack from
        # another socket -- even with the correct topic id and message id in
        # its leading bytes -- must not settle the instruction.
        if addr != device.addr:
            self.record_error(
                sn.CAT_PUBACK_ENDPOINT_MISMATCH,
                addr,
                f"PUBACK for client {client_id} came from {addr[0]}:{addr[1]} but registered "
                f"endpoint is {device.addr[0]}:{device.addr[1]}; topic_id={ack.topic_id} "
                f"msg_id={ack.msg_id}",
                msg_type=sn.MSG_PUBACK,
                client_id=client_id,
            )
            return

        inflight = device.inflight
        if inflight is None:
            self.record_error(
                sn.CAT_PUBACK_NO_INFLIGHT,
                addr,
                f"PUBACK topic_id={ack.topic_id} msg_id={ack.msg_id} but client has no in-flight "
                "instruction",
                msg_type=sn.MSG_PUBACK,
                client_id=client_id,
            )
            return

        if ack.topic_id != inflight.topic_id or ack.msg_id != inflight.msg_id:
            self.record_error(
                sn.CAT_PUBACK_ID_MISMATCH,
                addr,
                f"PUBACK ids topic_id={ack.topic_id} msg_id={ack.msg_id} do not match in-flight "
                f"topic_id={inflight.topic_id} msg_id={inflight.msg_id}; instruction remains pending",
                msg_type=sn.MSG_PUBACK,
                client_id=client_id,
            )
            return

        if ack.return_code != sn.RC_ACCEPTED:
            self.record_error(
                sn.CAT_PUBACK_BAD_RETURN_CODE,
                addr,
                f"PUBACK for topic_id={ack.topic_id} msg_id={ack.msg_id} returned "
                f"rc=0x{ack.return_code:02X} (not accepted); instruction remains pending",
                msg_type=sn.MSG_PUBACK,
                client_id=client_id,
            )
            return

        # All checks pass: the instruction is confirmed and consumed.
        device.inflight = None
        device.acked_count += 1
        self.error_counts["ack_confirmed"] = self.error_counts.get("ack_confirmed", 0) + 1
        self.logger.info(
            "MQTT-SN instruction acknowledged and consumed: client_id=%s topic_id=%d msg_id=%d "
            "sequence=%d",
            client_id, ack.topic_id, ack.msg_id, inflight.sequence,
        )

    # ------------------------------------------------------------- inspection

    def snapshot(self) -> dict[str, Any]:
        """Return a JSON-friendly view of the gateway state (tests/ops)."""
        return {
            "listener": self.listener_name,
            "local_address": self.local_address,
            "topic_map": {str(k): v for k, v in self.topic_map.items()},
            "error_counts": dict(self.error_counts),
            "devices": {
                cid: {
                    "addr": list(d.addr) if d.addr else None,
                    "subscriptions": {str(tid): topic for tid, topic in d.subscriptions.items()},
                    "inflight": None
                    if d.inflight is None
                    else {
                        "sequence": d.inflight.sequence,
                        "topic_id": d.inflight.topic_id,
                        "msg_id": d.inflight.msg_id,
                        "mqtt_topic": d.inflight.mqtt_topic,
                        "bytes": len(d.inflight.data),
                    },
                    "buffered": d.session.retained_messages.qsize(),
                    "delivered": d.delivered_count,
                    "acked": d.acked_count,
                    "redelivered": d.redelivered_count,
                    "sleep_duration": d.sleep_duration,
                }
                for cid, d in self._devices.items()
            },
            "endpoints": {f"{ep[0]}:{ep[1]}": cid for ep, cid in self._endpoints.items()},
        }
