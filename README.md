# NATS JetStream playground

One Go binary, `natsplay`, that contains a NATS server, a client CLI, and
narrated demos. The focus is [JetStream](https://docs.nats.io/concepts/jetstream), the
persistence layer of NATS: streams, consumers, and the patterns built from them.
The rest of NATS is covered too. You only need Go.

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

For the full picture, see the official [NATS documentation](https://docs.nats.io/), its
[JetStream concepts](https://docs.nats.io/concepts/jetstream) and the
[JetStream deep dive](https://docs.nats.io/learn/jetstream/).

## Demos

`natsplay demo` lists them, `natsplay demo kv acks` runs some, and
`--pause` waits for Enter before each step. Each ✔ is a checked claim: a demo
fails if NATS does not behave as described.

The JetStream groups link to the guide, where every demo links to its official
docs. The other demos link there directly.

| Group | Demos |
|---|---|
| [JetStream: streams](docs/jetstream/streams.md) | `stream` `limits` `retention` `directget` `mirror` `ttl` `schedule` `counter` `batch` `fastbatch` |
| [JetStream: consumers](docs/jetstream/consumers.md) | `consumer` `acks` `replay` `priority` `push` |
| [JetStream: patterns](docs/jetstream/patterns.md) | `workers` `dlq` `exactly-once` `eventsource` `partition` `orders` |
| [JetStream: stores](docs/jetstream/stores.md) | `kv` `object` |
| Core NATS | [`pubsub`](https://docs.nats.io/learn/core-nats/publish-subscribe) [`wildcards`](https://docs.nats.io/learn/core-nats/subjects-and-wildcards) [`queue`](https://docs.nats.io/learn/core-nats/queue-groups) [`request`](https://docs.nats.io/learn/core-nats/request-reply) [`headers`](https://docs.nats.io/learn/core-nats/headers) [`mapping`](https://docs.nats.io/learn/core-nats/subject-mapping) [`resilience`](https://docs.nats.io/learn/resilient-clients/) |
| Services | [`service`](https://docs.nats.io/learn/services/) |
| Security | [`permissions`](https://docs.nats.io/learn/security/authorization) [`accounts`](https://docs.nats.io/learn/security/accounts-and-multitenancy) [`nkey`](https://docs.nats.io/learn/security/authentication-basics#other-ways-a-user-entry-can-authenticate) [`jwt`](https://docs.nats.io/learn/security/decentralized-auth) [`callout`](https://docs.nats.io/learn/security/auth-callout) [`tls`](https://docs.nats.io/learn/security/encryption) |
| Topology & protocols | [`cluster`](https://docs.nats.io/learn/topologies/your-first-cluster) [`leafnode`](https://docs.nats.io/learn/topologies/leaf-nodes) [`gateway`](https://docs.nats.io/learn/topologies/super-clusters) [`websocket`](https://docs.nats.io/learn/websocket/) [`mqtt`](https://docs.nats.io/learn/mqtt/) |
| Operations | [`monitoring`](https://docs.nats.io/learn/monitoring/monitoring-endpoints) [`trace`](https://docs.nats.io/learn/core-nats/debugging-delivery#trace-one-messages-path) |

The code is meant to be read: see [internal/demo](internal/demo).

To write your own, start with [examples/client](examples/client/main.go), a small
standalone client with its settings at the top:

```sh
go run ./examples/client        # needs a running natsplay server
```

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
