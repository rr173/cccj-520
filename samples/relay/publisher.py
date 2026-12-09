"""Continuously publish QoS 1 telemetry, simulating warehouse devices.

Usage: python publisher.py [broker-uri] [topic-prefix] [device-id ...]
"""

import asyncio
import sys

from amqtt.client import MQTTClient
from amqtt.mqtt.constants import QOS_1


async def device_loop(broker_uri: str, prefix: str, device_id: str) -> None:
    client = MQTTClient(client_id=device_id)
    await client.connect(broker_uri)
    seq = 0
    while True:
        payload = f"{device_id} reading {seq}".encode()
        await client.publish(f"{prefix}{device_id}/status", payload, qos=QOS_1)
        seq += 1
        await asyncio.sleep(0.1)


async def main() -> None:
    broker_uri = sys.argv[1] if len(sys.argv) > 1 else "mqtt://localhost:1883"
    prefix = sys.argv[2] if len(sys.argv) > 2 else "warehouse/"
    devices = sys.argv[3:] or ["device-1", "device-2", "device-3"]
    await asyncio.gather(*(device_loop(broker_uri, prefix, device) for device in devices))


if __name__ == "__main__":
    asyncio.run(main())
