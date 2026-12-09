"""MQTT entry points for local shadow administration operations.

Operators drive the rollback-point and online compaction features over the
same broker as the device traffic, using the ``$shadow-admin`` topic tree:

| Request topic                       | Purpose                                   |
|-------------------------------------|-------------------------------------------|
| ``$shadow-admin/rollback/register`` | Register a named group rollback point     |
| ``$shadow-admin/rollback/list``     | List all registered rollback points       |
| ``$shadow-admin/rollback/get``      | Get one rollback point (with snapshots)   |
| ``$shadow-admin/rollback/delete``   | Delete a rollback point                   |
| ``$shadow-admin/rollback/apply``    | Restore a whole group atomically          |
| ``$shadow-admin/compact``           | Reclaim shadow-history disk space online  |

Every request gets either an ``.../accepted`` or an ``.../rejected`` reply.
Rejected replies always carry an explicit numeric ``code`` and human readable
``message`` (for example code 404 for an unknown rollback point).
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import json
import re
from typing import Any

from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from amqtt.broker import BrokerContext
from amqtt.contexts import Action
from amqtt.contrib.shadows.admin import (
    CompactionInProgressError,
    RollbackError,
    ShadowAdminService,
    configure_sqlite_engine,
    dumps_result,
    ensure_incremental_vacuum,
)
from amqtt.contrib.shadows.models import sync_shadow_base
from amqtt.plugins.base import BasePlugin, BaseTopicPlugin
from amqtt.session import ApplicationMessage, Session

ADMIN_TOPIC_PREFIX = "$shadow-admin"

admin_topic_re = re.compile(
    r"^\$shadow-admin/(?P<resource>rollback|compact)(?:/(?P<action>[a-z]+))?$"
)


class AdminMessageError(Exception):
    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def _error_payload(code: int, message: str) -> bytes:
    return json.dumps({"code": code, "message": message}, sort_keys=True).encode("utf-8")


class ShadowAdminPlugin(BasePlugin[BrokerContext]):
    """Broker plugin exposing shadow administration over MQTT."""

    def __init__(self, context: BrokerContext) -> None:
        super().__init__(context)
        self._engine = create_async_engine(self.config.connection)
        configure_sqlite_engine(self._engine)
        self._db_session_maker = async_sessionmaker(self._engine, expire_on_commit=False)
        self._service = ShadowAdminService(self._db_session_maker, self._engine)
        self._compaction_task: asyncio.Task[Any] | None = None

    async def on_broker_pre_start(self) -> None:
        """Create the rollback tables alongside the shadow schema."""
        async with self._engine.begin() as conn:
            await sync_shadow_base(conn)
        await ensure_incremental_vacuum(self._engine)

    async def close(self) -> None:
        """Dispose the database engine on broker shutdown."""
        if self._compaction_task is not None and not self._compaction_task.done():
            self._compaction_task.cancel()
        await self._engine.dispose()

    @property
    def service(self) -> ShadowAdminService:
        return self._service

    # -- topic dispatch ----------------------------------------------------

    async def on_broker_message_received(self, *, client_id: str, message: ApplicationMessage) -> None:
        topic = message.topic
        if not topic.startswith(ADMIN_TOPIC_PREFIX):
            return
        match = admin_topic_re.match(topic)
        if not match:
            await self._reject(topic, 400, f"unknown admin topic '{topic}'")
            return

        resource = match.group("resource")
        action = match.group("action")

        try:
            payload = json.loads(message.data.decode("utf-8")) if message.data else {}
            if not isinstance(payload, dict):
                raise AdminMessageError(400, "request payload must be a JSON object")
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            await self._reject(topic, 400, f"invalid JSON payload: {exc}")
            return
        except AdminMessageError as exc:
            await self._reject(topic, exc.code, exc.message)
            return

        try:
            if resource == "rollback":
                await self._dispatch_rollback(topic, action or "", payload)
            elif resource == "compact":
                await self._dispatch_compact(topic, action, payload)
        except AdminMessageError as exc:
            await self._reject(topic, exc.code, exc.message)
        except RollbackError as exc:
            await self._reject(topic, exc.code, str(exc))
        except Exception:  # noqa: BLE001 - reply instead of killing the broker
            self.context.logger.exception("shadow admin operation failed")
            await self._reject(topic, 500, "internal administration error")

    async def _dispatch_rollback(self, topic: str, action: str, payload: dict[str, Any]) -> None:
        if action == "register":
            name, shadows = self._parse_register(payload)
            summary = await self._service.register_rollback_point(name, shadows)
            await self._accept(topic, summary)
        elif action == "list":
            summaries = await self._service.list_rollback_points()
            await self._accept(topic, {"rollback_points": summaries})
        elif action == "get":
            name = self._parse_name(payload)
            detail = await self._service.get_rollback_point(name)
            await self._accept(topic, detail)
        elif action == "delete":
            name = self._parse_name(payload)
            await self._service.delete_rollback_point(name)
            await self._accept(topic, {"deleted": name})
        elif action == "apply":
            name = self._parse_name(payload)
            new_versions = await self._service.apply_rollback_point(name)
            await self._accept(
                topic,
                {
                    "applied": name,
                    "new_versions": {f"{d}/{n}": v for (d, n), v in new_versions.items()},
                },
            )
        else:
            raise AdminMessageError(400, f"unknown rollback action '{action}'")

    async def _dispatch_compact(self, topic: str, action: str | None, payload: dict[str, Any]) -> None:
        if action not in (None, "start"):
            raise AdminMessageError(400, f"unknown compact action '{action}'")
        if self._compaction_task is not None and not self._compaction_task.done():
            raise CompactionInProgressError
        batch_size = int(payload.get("batch_size", 512))
        if batch_size <= 0:
            raise AdminMessageError(400, "batch_size must be a positive integer")

        async def _run() -> None:
            try:
                await self._service.compact_shadow_history(batch_size=batch_size)
            except Exception:  # noqa: BLE001 - logged for the operator
                self.context.logger.exception("background compaction failed")

        self._compaction_task = asyncio.ensure_future(_run())
        await self._accept(topic, {"status": "compaction_started", "batch_size": batch_size})

    # -- payload parsing ---------------------------------------------------

    @staticmethod
    def _parse_name(payload: dict[str, Any]) -> str:
        name = payload.get("name")
        if not isinstance(name, str) or not name:
            raise AdminMessageError(400, "payload requires a non-empty string field 'name'")
        return name

    @staticmethod
    def _parse_register(payload: dict[str, Any]) -> tuple[str, list[tuple[str, str]]]:
        name = ShadowAdminPlugin._parse_name(payload)
        raw_shadows = payload.get("shadows")
        if not isinstance(raw_shadows, list) or not raw_shadows:
            raise AdminMessageError(
                400,
                "payload requires a non-empty 'shadows' list of "
                "{'device_id': ..., 'shadow_name': ...} objects",
            )
        shadows: list[tuple[str, str]] = []
        for item in raw_shadows:
            if not isinstance(item, dict):
                raise AdminMessageError(400, "each shadow entry must be an object")
            device_id = item.get("device_id")
            shadow_name = item.get("shadow_name")
            if not isinstance(device_id, str) or not isinstance(shadow_name, str) \
                    or not device_id or not shadow_name:
                raise AdminMessageError(
                    400,
                    "each shadow entry requires non-empty 'device_id' and 'shadow_name' strings",
                )
            shadows.append((device_id, shadow_name))
        return name, shadows

    # -- replies -----------------------------------------------------------

    async def _accept(self, request_topic: str, payload: Any) -> None:
        await self.context.broadcast_message(
            f"{request_topic}/accepted",
            dumps_result(payload),
        )

    async def _reject(self, request_topic: str, code: int, message: str) -> None:
        await self.context.broadcast_message(
            f"{request_topic}/rejected",
            _error_payload(code, message),
        )

    @dataclass
    class Config:
        """Configuration for the shadow administration plugin."""

        connection: str
        """SQLAlchemy async connection string, e.g.
        ``sqlite+aiosqlite:///shadows.db`` (same database as ShadowPlugin)."""


class ShadowAdminTopicAuthPlugin(BaseTopicPlugin):
    """Restrict the ``$shadow-admin`` tree to configured operator accounts.

    Devices keep using the regular :class:`ShadowTopicAuthPlugin`; this plugin
    only guards administration topics.
    """

    async def topic_filtering(
        self,
        *,
        session: Session | None = None,
        topic: str | None = None,
        action: Action | None = None,
    ) -> bool | None:
        session = session or Session()
        if not topic or not topic.startswith(ADMIN_TOPIC_PREFIX):
            return None
        return session.username in self.config.operators

    @dataclass
    class Config:
        """Configuration for the administration topic authorizer."""

        operators: list[str]
        """Usernames allowed to publish and subscribe on ``$shadow-admin/#``."""


__all__ = [
    "ShadowAdminPlugin",
    "ShadowAdminTopicAuthPlugin",
    "AdminMessageError",
    "ADMIN_TOPIC_PREFIX",
]
