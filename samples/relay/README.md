# MQTT telemetry relay sample

A local edge broker (`amqtt.plugins.relay.RelayPlugin`) mirrors warehouse
telemetry to an upstream MQTT broker in the data center, and lets an operator
re-point that traffic to a different upstream broker at runtime — without
touching the devices, which keep publishing over their plain MQTT 3.1.1
connections.

```
devices ──> local broker ── relay ──> upstream1 (initial upstream)
                 │  └──────────────> upstream2 (after 'switch')
                 └── local subscribers (unchanged)
```

## Layout

- `broker.yaml` — local broker: device listener on `1883`, relay plugin with
  topic prefix `warehouse/`, initial upstream `mqtt://upstream1:1883`, admin
  control interface on `8899`.
- `upstream.yaml` — plain broker config used by both upstreams.
- `publisher.py` — continuous QoS 1 publishers (two containers, four devices).
- `subscriber.py` — helper to watch messages on any broker.
- `docker-compose.yaml` — local broker, two upstreams and the concurrent
  publishers, each in its own container.

## Run

```bash
docker compose -f samples/relay/docker-compose.yaml up --build
```

Watch the relayed telemetry arrive at the current upstream (in another
terminal):

```bash
python samples/relay/subscriber.py mqtt://localhost:1884 'warehouse/#'
```

## Switch upstream at runtime

The control interface is a line-based TCP protocol on port `8899`: one command
per line, one single-line response per command (`OK ...` / `ERROR ...`).

```bash
# point the relay at the second upstream; the result is explicit
$ printf 'switch mqtt://upstream2:1883\n' | nc localhost 8899
OK switched from mqtt://upstream1:1883 to mqtt://upstream2:1883

$ printf 'current\n' | nc localhost 8899
OK mqtt://upstream2:1883

$ printf 'status\n' | nc localhost 8899
OK {"current_upstream": "mqtt://upstream2:1883", ...}
```

From now on `subscriber.py mqtt://localhost:1885` sees the device telemetry.
Messages that were already acknowledged to the devices before the switch are
still delivered to `upstream1` — even if `upstream1` is briefly down:

```bash
docker compose -f samples/relay/docker-compose.yaml stop upstream1
# devices keep publishing; the local broker keeps acknowledging them
printf 'switch mqtt://upstream2:1883\n' | nc localhost 8899   # succeeds anyway
docker compose -f samples/relay/docker-compose.yaml start upstream1
# upstream1 now receives exactly the messages queued for it while it was down
```

Delivery guarantees:

- each message goes to exactly one upstream (the one current when the local
  broker processed it);
- QoS 1 redelivery to the same upstream is possible after reconnects;
- queues are in-memory: delivery is guaranteed only while the local broker
  process runs.
