# NATS JetStream playground

One Go binary, `natsplay`, that contains a NATS server, a client CLI, and
narrated demos. The focus is JetStream, the persistence layer of NATS: streams,
consumers, and the patterns built from them. The rest of NATS is covered too.
You only need Go.

## Quick start

```sh
make build                    # → bin/natsplay

bin/natsplay server           # terminal 1

# terminal 2: store 5 messages, then read them back
bin/natsplay stream add ORDERS --subjects 'orders.>' --allow-ttl --allow-schedules
bin/natsplay pub orders.new 'order {{n}}' --js --count 5
bin/natsplay consumer add ORDERS worker
bin/natsplay consumer next ORDERS worker --count 5
```

No time for terminals? `bin/natsplay demo --embedded all` runs every demo
against a temporary server.

| Listener   | Address                 |
|------------|-------------------------|
| NATS       | `nats://127.0.0.1:4222` |
| WebSocket  | `ws://127.0.0.1:8088`   |
| MQTT       | `tcp://127.0.0.1:1883`  |
| Monitoring | <http://127.0.0.1:8222> |

The server config is [playground.conf](internal/playground/playground.conf).
JetStream data goes to `./data`. To use the official image instead of the
embedded server, run `docker compose up` (same ports, same config).

**Users** (password = user name): `play` (default, no login needed), `viewer`
(restricted permissions), `partner` (another account), `sys` (system account).
Pass `--user viewer` to switch. These are public passwords, so everything
listens on localhost only.

## Learn JetStream

The [JetStream guide](docs/jetstream/README.md) explains every JetStream demo:
the problem, the solution, commands to try, and what to watch out for. A good
order to start with:

`stream` → `consumer` → `acks` → `workers` → `dlq` → `exactly-once` → `orders`

```sh
natsplay demo --embedded --pause stream   # step by step, no server needed
```

## Demos

`natsplay demo` lists them, `natsplay demo kv acks` runs some, and
`--pause` waits for Enter before each step. Each ✔ is a checked claim: a demo
fails if NATS does not behave as described.

| Group | Demos |
|---|---|
| [JetStream: streams](docs/jetstream/streams.md) | `stream` `limits` `retention` `directget` `mirror` `ttl` `schedule` `counter` `batch` `fastbatch` |
| [JetStream: consumers](docs/jetstream/consumers.md) | `consumer` `acks` `replay` `priority` `push` |
| [JetStream: patterns](docs/jetstream/patterns.md) | `workers` `dlq` `exactly-once` `eventsource` `partition` `orders` |
| [JetStream: stores](docs/jetstream/stores.md) | `kv` `object` |
| Core NATS | `pubsub` `wildcards` `queue` `request` `headers` `mapping` `resilience` |
| Services | `service` |
| Security | `permissions` `accounts` `nkey` `jwt` `callout` `tls` |
| Topology & protocols | `cluster` `leafnode` `gateway` `websocket` `mqtt` |
| Operations | `monitoring` `trace` |

The code is meant to be read: see [internal/demo](internal/demo).

## Commands to play with

```sh
# JetStream, continuing from the quick start
natsplay pub orders.new once --js --id abc        # run twice: duplicate=true
natsplay pub orders.new later --js --delay 5s     # server-side delay
natsplay consumer next ORDERS worker --action nak # comes back
natsplay consumer next ORDERS worker --follow

# Key/value: watch in one terminal, change in another
natsplay kv add config
natsplay kv watch config '>'
natsplay kv put config color blue
natsplay kv create config lock me --ttl 10s

# Object store
natsplay object add files
natsplay object put files README.md
natsplay object get files README.md copy.md

# Queue group: run the first line in several terminals
natsplay sub jobs --queue workers
natsplay pub jobs 'job {{n}}' --count 20

# Request/reply
natsplay reply greet 'hello {{request}}'
natsplay request greet joe

# Services
natsplay service run
natsplay request text.upper hello
natsplay service stats

# Operations
natsplay events                                   # who connects?
natsplay monitor 'jsz?streams=true'
natsplay bench
```

## Development

`make test` runs `go vet` and every demo with the race detector, in parallel,
against a server on random ports.

Not covered: JetStream operations such as backup and restore, moving streams,
and account limits; OCSP; and JWT account
resolvers other than the in-memory one.
