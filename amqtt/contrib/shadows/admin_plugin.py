"""MQTT entry points for local shadow administration operations.

Operators drive the rollback-point, online compaction and database-merge
features over the same broker as the device traffic, using the
``$shadow-admin`` topic tree:

| Request topic                       | Purpose                                   |
|-------------------------------------|-------------------------------------------|
| ``$shadow-admin/rollback/register`` | Register a named group rollback point     |
| ``$shadow-admin/rollback/list``     | List all registered rollback points       |
| ``$shadow-admin/rollback/get``      | Get one rollback point (with snapshots)   |
| ``$shadow-admin/rollback/delete``   | Delete a rollback point                   |
| ``$shadow-admin/rollback/apply``    | Restore a whole group atomically          |
| ``$shadow-admin/compact``           | Reclaim shadow-history disk space online  |
| ``$shadow-admin/merge``             | Merge this site's database into another's |
| ``$shadow-admin/merge/status``      | Inspect the state of the last merge       |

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

from amqtt.broker import BrokerContext
from amqtt.contexts import Action
from amqtt.contrib.shadows.admin import (
    CompactionInProgressError,
    MergeError,
    RollbackError,
    ShadowAdminService,
    dumps_result,
    ensure_incremental_vacuum,
    ensure_shadow_schema,
)
from amqtt.contrib.shadows.merge import ShadowMergeService, read_merged_away_target
from amqtt.contrib.shadows.storage import (
    ShadowStorageRouter,
    acquire_shared_storage,
    release_shared_storage,
)
from amqtt.plugins.base import BasePlugin, BaseTopicPlugin
from amqtt.session import ApplicationMessage, Session

ADMIN_TOPIC_PREFIX = "$shadow-admin"

admin_topic_re = re.compile(
    r"^\$shadow-admin/(?P<resource>rollback|compact|merge)(?:/(?P<action>[a-z]+))?$"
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
        self._storage: ShadowStorageRouter = acquire_shared_storage(
            self.config.connection, self.config.site
        )
        self._service = ShadowAdminService(storage=self._storage)
        self._merge_service = ShadowMergeService(self._storage)
        self._compaction_task: asyncio.Task[Any] | None = None
        self._closed = False

    async def on_broker_pre_start(self) -> None:
        """Create the administration tables alongside the shadow schema."""
        await ensure_shadow_schema(self._storage.engine, self._storage.site)
        await ensure_incremental_vacuum(self._storage.engine)
        # Follow a recorded merge redirect, exactly like the shadow plugin.
        target = await read_merged_away_target(self._storage.engine)
        if target is not None and target != self._storage.connection:
            self.context.logger.warning(
                "shadow database was merged into '%s'; switching storage to the merge target",
                target,
            )
            await self._storage.switch_to(target)
            await ensure_shadow_schema(self._storage.engine, self._storage.site)

    async def close(self) -> None:
        """Release the shared storage on broker shutdown."""
        if self._compaction_task is not None and not self._compaction_task.done():
            self._compaction_task.cancel()
        if not self._closed:
            self._closed = True
            await release_shared_storage(self._storage)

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
            elif resource == "merge":
                await self._dispatch_merge(topic, action, payload)
        except AdminMessageError as exc:
            await self._reject(topic, exc.code, exc.message)
        except RollbackError as exc:
            await self._reject(topic, exc.code, str(exc))
        except MergeError as exc:
            await self._reject(topic, exc.code, str(exc))
        except Exception:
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
            except Exception:
                self.context.logger.exception("background compaction failed")

        self._compaction_task = asyncio.ensure_future(_run())
        await self._accept(topic, {"status": "compaction_started", "batch_size": batch_size})

    async def _dispatch_merge(self, topic: str, action: str | None, payload: dict[str, Any]) -> None:
        if action in (None, "start"):
            target = payload.get("target")
            if not isinstance(target, str) or not target:
                raise AdminMessageError(400, "payload requires a non-empty string field 'target'")
            batch_size = payload.get("batch_size", 512)
            if not isinstance(batch_size, int) or batch_size <= 0:
                raise AdminMessageError(400, "batch_size must be a positive integer")
            # The merge is awaited: the accepted reply is the authoritative
            # result - when it arrives, the old database may be decommissioned.
            result = await self._merge_service.merge_into(target, batch_size=batch_size)
            await self._accept(topic, result)
        elif action == "status":
            await self._accept(
                topic,
                {
                    "merging": self._storage.merging,
                    "last_result": self._merge_service.last_result,
                    "last_error": self._merge_service.last_error,
                },
            )
        else:
            raise AdminMessageError(400, f"unknown merge action '{action}'")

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

        site: str = ""
        """Identity of the site this broker serves; must match the `site` of
        the ShadowPlugin of the same broker. Rollback points are scoped to
        the site, and a non-empty site is required to run a database merge."""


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
    "ADMIN_TOPIC_PREFIX",
    "AdminMessageError",
    "ShadowAdminPlugin",
    "ShadowAdminTopicAuthPlugin",
]
