"""Telemetry relay (upstream bridge) broker plugin.

This plugin lets an aMQTT broker act as a local edge broker whose device
telemetry is mirrored to a remote ("upstream") MQTT broker, e.g. one located
in a data center. Devices and local subscribers keep using their plain
MQTT 3.1.1 connections to the local broker; no device-side change is needed.

Behaviour
---------

* Every legal (valid topic, permitted), non-retained QoS 1 publish whose
  topic starts with the configured ``topic_prefix`` is re-published to the
  *current* upstream broker with the same topic and payload, using QoS 1
  without the retain flag. QoS 0/QoS 2 and retained messages are not relayed.
* Each relayed message is assigned to exactly one upstream: the one that is
  current when the broker processes the publish. A message that was
  acknowledged to the device (PUBACK) before a switch is therefore delivered
  to the old upstream, while messages processed after a switch go to the new
  upstream. Messages in flight while a switch happens may go to either
  upstream, but never to both.
* Every upstream keeps its own in-memory FIFO queue and MQTT connection.
  Messages are published one at a time and leave the queue only after the
  upstream broker acknowledged them (QoS 1). On connection loss the in-flight
  message is retried after reconnecting, so an upstream may occasionally see
  a duplicate, which QoS 1 permits.
* Switching upstream never waits for the previous upstream. The previous
  upstream's queue keeps draining through its own connection (even across a
  temporary outage of that upstream) while new messages flow to the new
  upstream immediately.
* Delivery is only guaranteed while the local broker process runs; queues
  are held in memory and are lost when the process exits.

Configuration (broker config ``plugins`` section)
-------------------------------------------------

.. code-block:: yaml

    plugins:
      amqtt.plugins.relay.RelayPlugin:
        topic_prefix: "warehouse/"        # literal topic prefix to relay
        upstream: "mqtt://upstream1:1883" # initial upstream (optional)
        control_host: "0.0.0.0"           # admin control interface bind address
        control_port: 8899                # admin control interface port (0/None disables)
        connect_timeout: 5.0              # seconds to establish an upstream connection
        ack_timeout: 10.0                 # seconds to wait for an upstream PUBACK
        reconnect_interval: 1.0           # seconds between upstream reconnect attempts
        client_id_prefix: "amqtt-relay"   # upstream client ids are "<prefix>-<n>"

Runtime control protocol
------------------------

The control interface is a minimal line-based TCP protocol: connect to
``control_host:control_port`` (e.g. ``nc 127.0.0.1 8899``), send one command
per line, and read one single-line response per command. Responses start
with ``OK`` on success and ``ERROR`` on failure, so the outcome of a switch
request is always explicit. Commands:

* ``switch <upstream-uri>`` - point the relay at another upstream, e.g.
  ``switch mqtt://upstream2:1883``. Replies ``OK switched from <old> to <new>``
  (or ``OK already relaying to <uri>``). The switch takes effect immediately;
  it never waits for the old upstream to drain or recover.
* ``current`` - reply ``OK <current upstream uri>`` (or ``OK none``).
* ``status`` - reply ``OK <json>`` with the current upstream, the per-upstream
  queue depths/delivery counters and the number of messages dropped because
  no upstream was configured.
* ``ping`` - reply ``OK pong``.
* ``help`` - list the commands.
* ``quit`` - close the control connection.
"""

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass
import json
from typing import TYPE_CHECKING, NamedTuple
from urllib.parse import urlparse

from amqtt.client import MQTTClient
from amqtt.mqtt.constants import QOS_1
from amqtt.plugins.base import BasePlugin

if TYPE_CHECKING:
    import logging

    from amqtt.broker import BrokerContext
    from amqtt.session import ApplicationMessage

#: URI schemes supported by the amqtt MQTT client used for upstream links.
_SUPPORTED_SCHEMES = frozenset({"mqtt", "mqtts", "ws", "wss"})

_CONTROL_HELP = "commands: switch <upstream-uri> | current | status | ping | help | quit"

#: How long a control connection may stay idle before it is closed.
_CONTROL_IDLE_TIMEOUT = 300.0


def validate_upstream_uri(uri: str) -> str | None:
    """Check that `uri` is usable as an upstream broker address.

    :param uri: candidate upstream URI, e.g. ``mqtt://broker.example:1883``.
    :return: a human-readable error description, or ``None`` if the URI is valid.
    """
    if not uri:
        return "empty URI"
    try:
        parsed = urlparse(uri)
    except ValueError as exc:
        return f"unparseable URI: {exc}"
    if parsed.scheme not in _SUPPORTED_SCHEMES:
        supported = ", ".join(sorted(_SUPPORTED_SCHEMES))
        return f"unsupported scheme '{parsed.scheme or '<none>'}'; expected one of: {supported}"
    if not parsed.hostname:
        return "missing host"
    return None


class _RelayedMessage(NamedTuple):
    """A single message queued for an upstream broker."""

    topic: str
    payload: bytes


class _UpstreamLink:
    """Maintain a queue and a forwarding loop towards one upstream broker.

    Messages are kept in an in-memory FIFO queue and published one at a time
    with QoS 1. A message leaves the queue only after the upstream broker
    acknowledged it; on connection loss the in-flight message is retried
    after reconnecting, so the upstream may occasionally see a duplicate
    (which QoS 1 explicitly allows).
    """

    def __init__(
        self,
        uri: str,
        *,
        client_id: str,
        connect_timeout: float,
        ack_timeout: float,
        reconnect_interval: float,
        logger: logging.Logger,
    ) -> None:
        self.uri = uri
        self.enqueued = 0
        self.delivered = 0
        self.connected = False
        self.last_error: str | None = None
        self._client_id = client_id
        self._connect_timeout = connect_timeout
        self._ack_timeout = ack_timeout
        self._reconnect_interval = reconnect_interval
        self._logger = logger
        self._queue: asyncio.Queue[_RelayedMessage] = asyncio.Queue()
        self._client: MQTTClient | None = None
        self._task: asyncio.Task[None] | None = None
        self._stopping = False

    @property
    def queue_size(self) -> int:
        """Number of messages still waiting for upstream delivery."""
        return self._queue.qsize()

    def start(self) -> None:
        """Start the forwarding loop if it is not already running."""
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run(), name=f"amqtt-relay:{self.uri}")
            self._task.add_done_callback(self._on_done)

    def enqueue(self, topic: str, payload: bytes) -> None:
        """Assign a message to this upstream. Never blocks and never fails."""
        self._queue.put_nowait(_RelayedMessage(topic, payload))
        self.enqueued += 1

    async def stop(self) -> None:
        """Stop the forwarding loop and drop the upstream connection."""
        self._stopping = True
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        await self._drop_client()

    def _on_done(self, task: asyncio.Task[None]) -> None:
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            self._logger.error("relay: forwarding loop for %s died: %r", self.uri, exc, exc_info=exc)

    async def _run(self) -> None:
        while True:
            message = await self._queue.get()
            await self._deliver(message)

    async def _deliver(self, message: _RelayedMessage) -> None:
        """Publish one message, reconnecting and retrying until acknowledged."""
        while True:
            try:
                client = await self._ensure_client()
                await client.publish(
                    message.topic,
                    message.payload,
                    qos=QOS_1,
                    retain=False,
                    ack_timeout=max(1, round(self._ack_timeout)),
                )
            except asyncio.CancelledError:
                if self._stopping:
                    raise
                # The amqtt client cancels its own PUBACK waiters when the
                # upstream connection drops, which surfaces here as a spurious
                # CancelledError. Treat it as a publish failure, not as a
                # cancellation of the forwarding loop itself.
                self.last_error = "publish aborted (upstream connection lost)"
                self._logger.warning(
                    "relay: publish to %s aborted (%s); reconnecting in %.1fs (queued=%d)",
                    self.uri,
                    self.last_error,
                    self._reconnect_interval,
                    self.queue_size,
                )
            except Exception as exc:  # ruff: ignore[blind-except] - any failure means "reconnect and retry"
                self.last_error = f"{type(exc).__name__}: {exc}"
                self._logger.warning(
                    "relay: publish to %s failed (%s); reconnecting in %.1fs (queued=%d)",
                    self.uri,
                    self.last_error,
                    self._reconnect_interval,
                    self.queue_size,
                )
            else:
                self.delivered += 1
                if self.delivered % 1000 == 0:
                    self._logger.info("relay: %s delivered=%d queued=%d", self.uri, self.delivered, self.queue_size)
                return
            await self._drop_client()
            await asyncio.sleep(self._reconnect_interval)

    async def _ensure_client(self) -> MQTTClient:
        client = self._client
        if client is not None and client.session is not None and client.session.transitions.is_connected():
            return client
        await self._drop_client()
        # A fresh client object per connection attempt keeps no stale protocol
        # state (in-flight packet ids, pending waiters) across reconnections.
        client = MQTTClient(
            client_id=self._client_id,
            config={
                "auto_reconnect": False,
                "cleansession": True,
                "default_qos": QOS_1,
                "default_retain": False,
                "connection_timeout": max(1, round(self._connect_timeout)),
                "keep_alive": 30,
                "plugins": {},
            },
        )
        try:
            await asyncio.wait_for(client.connect(self.uri), timeout=self._connect_timeout)
        except Exception:
            with contextlib.suppress(Exception):
                await client.cancel_tasks()
            raise
        self._client = client
        self.connected = True
        self._logger.info("relay: connected to upstream %s", self.uri)
        return client

    async def _drop_client(self) -> None:
        client, self._client = self._client, None
        self.connected = False
        if client is None:
            return
        with contextlib.suppress(Exception):
            await client.disconnect()
        with contextlib.suppress(Exception):
            await client.cancel_tasks()


class RelayPlugin(BasePlugin["BrokerContext"]):
    """Bridge matching device telemetry to a runtime-switchable upstream broker."""

    def __init__(self, context: BrokerContext) -> None:
        super().__init__(context)
        self._logger = context.logger
        self._links: dict[str, _UpstreamLink] = {}
        self._current_uri: str | None = None
        self._control_server: asyncio.AbstractServer | None = None
        self._dropped_no_upstream = 0
        self._link_seq = 0

    @dataclass
    class Config:
        """Configuration struct for the telemetry relay plugin."""

        topic_prefix: str = ""
        """Only relay messages whose topic starts with this literal prefix.
        An empty prefix matches every (non-$) topic."""

        upstream: str | None = None
        """Initial upstream URI, e.g. 'mqtt://upstream1:1883'. May be omitted and
        set later through the control interface ('switch' command)."""

        control_host: str = "127.0.0.1"
        """Bind address of the admin control interface."""

        control_port: int | None = 8899
        """TCP port of the admin control interface; 0 or None disables it."""

        connect_timeout: float = 5.0
        """Seconds to wait for an upstream connection attempt."""

        ack_timeout: float = 10.0
        """Seconds to wait for an upstream PUBACK before reconnecting and retrying."""

        reconnect_interval: float = 1.0
        """Seconds to wait between upstream reconnection attempts."""

        client_id_prefix: str = "amqtt-relay"
        """Upstream MQTT client ids are built as '<client_id_prefix>-<n>'."""

    # ------------------------------------------------------------------
    # broker lifecycle events
    # ------------------------------------------------------------------

    async def on_broker_post_start(self) -> None:
        """Start the initial upstream link and the control interface."""
        configured = self.config.upstream
        if configured:
            error = validate_upstream_uri(configured)
            if error:
                self._logger.error(
                    "relay: configured upstream '%s' is invalid (%s); "
                    "no relaying until a valid one is set with the 'switch' command",
                    configured,
                    error,
                )
            else:
                self._set_current(configured)

        control_port = self.config.control_port
        if control_port:
            try:
                self._control_server = await asyncio.start_server(
                    self._handle_control_connection,
                    host=self.config.control_host,
                    port=control_port,
                )
            except OSError:
                self._logger.exception(
                    "relay: cannot bind control interface %s:%d; upstream cannot be switched at runtime",
                    self.config.control_host,
                    control_port,
                )
            else:
                self._logger.info(
                    "relay: control interface listening on %s:%d",
                    self.config.control_host,
                    control_port,
                )

        self._logger.info(
            "relay: forwarding non-retained QoS 1 publishes with topic prefix '%s' to %s",
            self.config.topic_prefix,
            self._current_uri or "<no upstream configured yet>",
        )

    async def on_broker_pre_shutdown(self) -> None:
        """Stop the control interface and all upstream links."""
        await self._teardown()

    async def close(self) -> None:
        """Plugin cleanup requested by the plugin manager."""
        await self._teardown()

    async def _teardown(self) -> None:
        server, self._control_server = self._control_server, None
        if server is not None:
            with contextlib.suppress(Exception):
                server.close()
                await server.wait_closed()
        links = list(self._links.values())
        self._links.clear()
        self._current_uri = None
        for link in links:
            with contextlib.suppress(Exception):
                await link.stop()

    # ------------------------------------------------------------------
    # message capture
    # ------------------------------------------------------------------

    async def on_broker_message_broadcast(self, client_id: str, message: ApplicationMessage) -> None:
        """Assign every relayable message to the current upstream.

        This event only fires for legal (valid topic, permitted) publishes, so
        exactly the messages the broker itself accepts are considered. The
        assignment below is synchronous with respect to the broker event loop,
        which guarantees each message is assigned to exactly one upstream.
        """
        if message.qos != QOS_1 or message.retain:
            return
        topic = message.topic
        if not topic or not topic.startswith(self.config.topic_prefix):
            return
        link = self._links.get(self._current_uri) if self._current_uri else None
        if link is None:
            self._dropped_no_upstream += 1
            if self._dropped_no_upstream == 1 or self._dropped_no_upstream % 100 == 0:
                self._logger.warning(
                    "relay: no upstream configured; dropped %d message(s) so far",
                    self._dropped_no_upstream,
                )
            return
        link.enqueue(topic, bytes(message.data))

    # ------------------------------------------------------------------
    # upstream switching
    # ------------------------------------------------------------------

    def _set_current(self, uri: str) -> None:
        """Make `uri` the current upstream, creating its link on first use."""
        link = self._links.get(uri)
        if link is None:
            self._link_seq += 1
            link = _UpstreamLink(
                uri,
                client_id=f"{self.config.client_id_prefix}-{self._link_seq}",
                connect_timeout=float(self.config.connect_timeout),
                ack_timeout=float(self.config.ack_timeout),
                reconnect_interval=float(self.config.reconnect_interval),
                logger=self._logger,
            )
            self._links[uri] = link
        link.start()
        self._current_uri = uri

    def _status(self) -> dict[str, object]:
        return {
            "topic_prefix": self.config.topic_prefix,
            "current_upstream": self._current_uri,
            "dropped_no_upstream": self._dropped_no_upstream,
            "upstreams": {
                uri: {
                    "connected": link.connected,
                    "queued": link.queue_size,
                    "enqueued": link.enqueued,
                    "delivered": link.delivered,
                    "last_error": link.last_error,
                }
                for uri, link in self._links.items()
            },
        }

    # ------------------------------------------------------------------
    # control interface
    # ------------------------------------------------------------------

    async def _handle_control_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        peer = writer.get_extra_info("peername")
        self._logger.debug("relay: control connection from %s", peer)
        try:
            while True:
                try:
                    line = await asyncio.wait_for(reader.readline(), timeout=_CONTROL_IDLE_TIMEOUT)
                except asyncio.TimeoutError:
                    break
                if not line:
                    break
                response, close = self._execute_command(line.decode("utf-8", "replace").strip())
                if response:
                    writer.write(response.encode("utf-8") + b"\n")
                    await writer.drain()
                if close:
                    break
        except (ConnectionError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
            pass
        finally:
            with contextlib.suppress(Exception):
                writer.close()
                await writer.wait_closed()

    def _execute_command(self, line: str) -> tuple[str, bool]:
        """Run one control command; return (response line, close connection?)."""
        parts = line.split(None, 1)
        if not parts:
            return "", False
        command = parts[0].lower()
        argument = parts[1].strip() if len(parts) > 1 else ""

        if command == "switch":
            if not argument:
                return "ERROR missing upstream URI (usage: switch <upstream-uri>)", False
            error = validate_upstream_uri(argument)
            if error:
                return f"ERROR invalid upstream '{argument}': {error}", False
            previous = self._current_uri
            if previous == argument:
                return f"OK already relaying to {argument}", False
            # Routing is switched synchronously: messages processed from this
            # point on go to the new upstream, while the previous upstream
            # keeps draining the queue it already owns.
            self._set_current(argument)
            self._logger.info("relay: switched upstream from %s to %s", previous or "none", argument)
            return f"OK switched from {previous or 'none'} to {argument}", False
        if command == "current":
            return f"OK {self._current_uri or 'none'}", False
        if command == "status":
            return "OK " + json.dumps(self._status(), sort_keys=True), False
        if command == "ping":
            return "OK pong", False
        if command == "help":
            return "OK " + _CONTROL_HELP, False
        if command == "quit":
            return "OK bye", True
        return f"ERROR unknown command '{command}' (try 'help')", False
