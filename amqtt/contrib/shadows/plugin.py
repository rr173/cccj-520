from collections import defaultdict
from dataclasses import dataclass, field
import json
import re
import time
from typing import Any

from sqlalchemy.exc import IntegrityError

from amqtt.broker import BrokerContext
from amqtt.contexts import Action
from amqtt.contrib.shadows.admin import ensure_incremental_vacuum, ensure_shadow_schema
from amqtt.contrib.shadows.merge import read_merged_away_target
from amqtt.contrib.shadows.messages import (
    GetAcceptedMessage,
    GetRejectedMessage,
    UpdateAcceptedMessage,
    UpdateDeltaMessage,
    UpdateDocumentMessage,
    UpdateIotaMessage,
    UpdateRejectedMessage,
)
from amqtt.contrib.shadows.models import Shadow
from amqtt.contrib.shadows.states import (
    ShadowOperation,
    StateDocument,
    calculate_delta_update,
    calculate_iota_update,
)
from amqtt.contrib.shadows.storage import (
    ShadowStorageRouter,
    acquire_shared_storage,
    release_shared_storage,
)
from amqtt.plugins.base import BasePlugin, BaseTopicPlugin
from amqtt.session import ApplicationMessage, Session

shadow_topic_re = re.compile(r"^\$shadow/(?P<client_id>[a-zA-Z0-9_-]+?)/(?P<shadow_name>[a-zA-Z0-9_-]+?)/(?P<request>get|update)")

DeviceID = str
ShadowName = str

# A version conflict can only come from a writer outside this process (the
# in-process write permit serializes all plugin writers); re-reading and
# re-merging on a fresh session resolves it.
_UPDATE_MAX_ATTEMPTS = 3


@dataclass
class ShadowTopic:
    device_id: DeviceID
    name: ShadowName
    message_op: ShadowOperation


def shadow_dict() -> dict[DeviceID, dict[ShadowName, StateDocument]]:
    """Nested defaultdict for shadow cache."""
    return defaultdict(shadow_dict)  # type: ignore[arg-type]


class ShadowPlugin(BasePlugin[BrokerContext]):

    def __init__(self, context: BrokerContext) -> None:
        super().__init__(context)
        self._shadows: dict[DeviceID, dict[ShadowName, StateDocument]] = defaultdict(dict)
        self._storage: ShadowStorageRouter = acquire_shared_storage(
            self.config.connection, self.config.site
        )
        self._closed = False

    async def on_broker_pre_start(self) -> None:
        """Sync the schema, enable crash-safe settings, follow merge redirects."""
        await ensure_shadow_schema(self._storage.engine, self._storage.site)
        # VACUUM (only needed for pre-existing databases) needs its own
        # autocommit connection, handled inside the helper.
        await ensure_incremental_vacuum(self._storage.engine)
        # If this database was merged into another site's database, follow
        # the recorded redirect instead of resurrecting the old file.
        target = await read_merged_away_target(self._storage.engine)
        if target is not None and target != self._storage.connection:
            self.context.logger.warning(
                "shadow database was merged into '%s'; switching storage to the merge target",
                target,
            )
            await self._storage.switch_to(target)
            await ensure_shadow_schema(self._storage.engine, self._storage.site)

    async def close(self) -> None:
        """Release the shared storage (disposed when the last plugin detaches)."""
        if not self._closed:
            self._closed = True
            await release_shared_storage(self._storage)

    @staticmethod
    def shadow_topic_match(topic: str) -> ShadowTopic | None:
        """Check if topic matches the shadow topic format."""
        # pattern is "$shadow/<username>/<shadow_name>/get, update, etc
        match = shadow_topic_re.search(topic)
        if match:
            groups = match.groupdict()
            return ShadowTopic(groups["client_id"], groups["shadow_name"], ShadowOperation(groups["request"]))
        return None

    async def _handle_get(self, st: ShadowTopic) -> None:
        """Send 'accepted."""
        async with self._storage.session_maker() as db_session, db_session.begin():
            shadow = await Shadow.latest_version(db_session, st.device_id, st.name, self._storage.site)
            if not shadow:
                reject_msg = GetRejectedMessage(
                    code=404,
                    message="shadow not found",
                )
                await self.context.broadcast_message(reject_msg.topic(st.device_id, st.name), reject_msg.to_message())
                return

            accept_msg = GetAcceptedMessage(
                state=shadow.state.state,
                metadata=shadow.state.metadata,
                timestamp=shadow.created_at,
                version=shadow.version
            )
            await self.context.broadcast_message(accept_msg.topic(st.device_id, st.name), accept_msg.to_message())

    async def _persist_update(
        self, st: ShadowTopic, update: dict[str, Any]
    ) -> tuple[Shadow, StateDocument, StateDocument]:
        """Merge *update* into the shadow and commit it as the next version.

        Returns the persisted shadow plus the previous and next state
        documents for the broadcast messages.
        """
        site = self._storage.site
        for attempt in range(_UPDATE_MAX_ATTEMPTS):
            try:
                # The write permit serializes all shadow writers of this
                # process: two connections updating the same shadow can never
                # draw the same next version, and the merge's final phase is
                # guaranteed a quiescent source database.
                async with self._storage.write_permit(), self._storage.session_maker() as db_session, \
                        db_session.begin():
                    shadow = await Shadow.latest_version(db_session, st.device_id, st.name, site)
                    if not shadow:
                        shadow = Shadow(device_id=st.device_id, name=st.name, site=site)

                    state_update = StateDocument.from_dict(update)

                    prev_state = shadow.state or StateDocument()
                    prev_state.version = shadow.version or 0  # only required when generating shadow messages
                    prev_state.timestamp = shadow.created_at or 0  # only required when generating shadow messages

                    next_state = prev_state + state_update

                    shadow.state = next_state
                    db_session.add(shadow)
                    await db_session.commit()

                    next_state.version = shadow.version
                    next_state.timestamp = shadow.created_at
            except IntegrityError:
                if attempt + 1 == _UPDATE_MAX_ATTEMPTS:
                    raise
                # A concurrent external writer won the version race; re-read
                # the latest state and merge the update onto it.
                continue
            else:
                return shadow, prev_state, next_state
        msg = "unreachable: shadow update retry loop fell through"
        raise RuntimeError(msg)

    async def _handle_update(self, st: ShadowTopic, update: dict[str, Any]) -> None:
        shadow, prev_state, next_state = await self._persist_update(st, update)

        accept_msg = UpdateAcceptedMessage(
            state=next_state.state,
            metadata=next_state.metadata,
            timestamp=shadow.created_at,
            version=shadow.version
        )

        await self.context.broadcast_message(accept_msg.topic(st.device_id, st.name), accept_msg.to_message())

        delta_msg = UpdateDeltaMessage(
            state=calculate_delta_update(next_state.state.desired, next_state.state.reported),
            metadata=calculate_delta_update(next_state.metadata.desired, next_state.metadata.reported),
            version=shadow.version,
            timestamp=shadow.created_at
        )
        await self.context.broadcast_message(delta_msg.topic(st.device_id, st.name), delta_msg.to_message())

        iota_msg = UpdateIotaMessage(
            state=calculate_iota_update(next_state.state.desired, next_state.state.reported),
            metadata=calculate_delta_update(next_state.metadata.desired, next_state.metadata.reported),
            version=shadow.version,
            timestamp=shadow.created_at
        )
        await self.context.broadcast_message(iota_msg.topic(st.device_id, st.name), iota_msg.to_message())

        doc_msg = UpdateDocumentMessage(
            previous=prev_state,
            current=next_state,
            timestamp=shadow.created_at
        )

        await self.context.broadcast_message(doc_msg.topic(st.device_id, st.name), doc_msg.to_message())

    async def on_broker_message_received(self, *, client_id: str, message: ApplicationMessage) -> None:
        """Process a message that was received from a client."""
        topic = message.topic
        if not topic.startswith("$shadow"):  # this is less overhead than do the full regular expression match
            return

        if not (shadow_topic := self.shadow_topic_match(topic)):
            return

        match shadow_topic.message_op:

            case ShadowOperation.GET:
                await self._handle_get(shadow_topic)
            case ShadowOperation.UPDATE:
                try:
                    update = json.loads(message.data.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    await self._reject_update(shadow_topic, 400, f"invalid JSON payload: {exc}")
                    return
                try:
                    await self._handle_update(shadow_topic, update)
                except Exception as exc:
                    self.context.logger.exception("shadow update failed")
                    await self._reject_update(shadow_topic, 500, f"shadow update failed: {exc}")

    async def _reject_update(self, st: ShadowTopic, code: int, message: str) -> None:
        reject_msg = UpdateRejectedMessage(
            code=code,
            message=message,
            timestamp=int(time.time()),
        )
        await self.context.broadcast_message(reject_msg.topic(st.device_id, st.name), reject_msg.to_message())

    @dataclass
    class Config:
        """Configuration for shadow plugin."""

        connection: str
        """SQLAlchemy connection string for the asyncio version of the database connector:

        - `mysql+aiomysql://user:password@host:port/dbname`
        - `postgresql+asyncpg://user:password@host:port/dbname`
        - `sqlite+aiosqlite:///dbfilename.db`
        """

        site: str = ""
        """Identity of the site this broker serves shadows for.

        Every shadow record is tagged with the broker's site and all reads
        and writes are scoped to it, so several sites can share one database
        (after a merge) while their same-named shadows stay independent.
        Must match the `site` of the ShadowAdminPlugin of the same broker.
        The default (empty) site keeps single-site deployments unchanged.
        """


class ShadowTopicAuthPlugin(BaseTopicPlugin):

    async def topic_filtering(self, *,
                        session: Session | None = None,
                        topic: str | None = None,
                        action: Action | None = None) -> bool | None:

        session = session or Session()
        if not topic:
            return False

        shadow_topic = ShadowPlugin.shadow_topic_match(topic)

        if not shadow_topic:
            return False

        return shadow_topic.device_id == session.username or session.username in self.config.superusers

    @dataclass
    class Config:
        """Configuration for only allowing devices access to their own shadow topics."""

        superusers: list[str] = field(default_factory=list)
        """A list of one or more usernames that can write to any device topic,
         primarily for the central app sending updates to devices."""
