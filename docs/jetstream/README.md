# JetStream guide

JetStream adds storage to NATS. A **stream** stores the messages published to
its subjects. A **consumer** is a server-side cursor over a stream that tracks
what was delivered and acknowledged. Everything else builds on those two.
The official introduction is [JetStream](https://docs.nats.io/concepts/jetstream); the
[JetStream deep dive](https://docs.nats.io/learn/jetstream/) goes step by step.
Each demo in this guide links to its page in the official docs.
Where those are thin, it also links to design documents (ADRs) and source code.
Code links are pinned to the versions in [go.mod](../../go.mod) at the time of
writing.

```
publisher ──▶ subject ──▶ stream (stored, limited) ──▶ consumer (position, acks) ──▶ workers
```

| Page | Demos |
|---|---|
| [Streams](streams.md) | `stream` `limits` `retention` `directget` `mirror` `ttl` `schedule` `counter` `batch` `fastbatch` |
| [Consumers](consumers.md) | `consumer` `acks` `replay` `priority` `push` |
| [Patterns](patterns.md) | `workers` `dlq` `exactly-once` `eventsource` `partition` `orders` |
| [Stores](stores.md) | `kv` `object` |

## Learning path

1. `stream`, `consumer`, `acks`: the model
2. `limits`, `retention`: what is kept, and for how long
3. `workers`, `dlq`, `exactly-once`: what a production service needs
4. `orders`: all of it together
5. The rest, when you need it

Run a demo step by step, without a server:

```sh
natsplay demo --embedded --pause workers
```

## Which one do I need?

| I want to… | Demo |
|---|---|
| spread jobs over several processes | `workers` |
| deal with messages that always fail | `dlq` |
| avoid processing something twice | `exactly-once` |
| keep updates of one customer in order | `partition` |
| reject two conflicting writes | `eventsource`, `kv` |
| run something later, or periodically | `schedule` |
| bound disk usage | `limits` |
| load a lot of data quickly | `fastbatch` |
| read the current value of many subjects | `directget`, `replay` |

## About the examples

The shell examples need a running `natsplay server`, and `natsplay` stands for
`bin/natsplay`. The CLI covers the common options; for the others, the demo
code is the example. Demos use resources named `DEMO_*` and remove them
afterwards.
