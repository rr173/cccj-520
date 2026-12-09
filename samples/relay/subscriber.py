"""Print every message matching a subscription; watch relayed telemetry upstream.

Usage: python subscriber.py [broker-uri] [topic-filter]
"""

import asyncio
import sys

from amqtt.client import MQTTClient
from amqtt.mqtt.constants import QOS_1


async def main() -> None:
    broker_uri = sys.argv[1] if len(sys.argv) > 1 else "mqtt://localhost:1883"
    topic_filter = sys.argv[2] if len(sys.argv) > 2 else "warehouse/#"
    client = MQTTClient(client_id=f"relay-watcher-{id(object())}")
    await client.connect(broker_uri)
    await client.subscribe([(topic_filter, QOS_1)])
    print(f"watching {topic_filter} on {broker_uri}", flush=True)
    while True:
        message = await client.deliver_message()
        if message is not None:
            print(f"{message.topic}: {bytes(message.data).decode()}", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
