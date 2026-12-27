# Consumers

Code: [jetstream_consumers.go](../../internal/demo/jetstream_consumers.go).
Back to the [guide](README.md).

## consumer

**Use it for** reading a stream. Start here.

A durable consumer keeps its position on the server, so any process can continue
where another stopped. With a pull consumer, clients ask for messages when they
are ready. An **ordered** consumer needs no acks and is meant for one reader
that wants everything in order.

**The demo shows** a client that crashes and resumes, a filter, an ordered
replay from sequence 6, and pausing delivery on the server.

```sh
natsplay consumer add NOTES reader
natsplay consumer next NOTES reader --count 5
natsplay consumer info NOTES reader
```

**Watch out:** two services that each need every message need two consumers. Two
instances of one service share one.

**Official docs:**
[Pull consumers](https://docs.nats.io/learn/jetstream/pull-consumers),
[Ordered consumers](https://docs.nats.io/learn/jetstream/ordered-consumer),
[Filtering](https://docs.nats.io/learn/jetstream/filtering),
[Pausing](https://docs.nats.io/learn/jetstream/pausing)

## acks

**Use it for** deciding what happens after each delivery.

| Reply | Meaning |
|---|---|
| `Ack` | done |
| `DoubleAck` | done, and wait until the server has recorded it |
| `Nak`, `NakWithDelay` | failed, send it again (later) |
| `InProgress` | still working, restart the timer |
| `Term` | failed, never send it again |
| nothing | sent again after `AckWait`, or as listed in `BackOff` |

**The demo shows** a delayed nak, a term, and a message that is delivered 3
times, following the backoff, before the server gives up with an advisory.

```sh
natsplay pub notes.b hello --js
natsplay consumer next NOTES reader --action nak   # delivery=1
natsplay consumer next NOTES reader                # delivery=2
```

**Watch out:** delivery is at-least-once, so handlers must cope with repeats
(see `exactly-once`). `BackOff` applies to missing acks, not to `Nak`. After
`MaxDeliver` the message is not deleted, just no longer delivered (see `dlq`).

**Official docs:**
[Ack responses and redelivery](https://docs.nats.io/learn/jetstream/acknowledgment),
[Double ack](https://docs.nats.io/learn/jetstream/delivery-and-acknowledgment#double-ack-make-sure-the-ack-landed)

## replay

**Use it for** choosing where to start, and how much to get.

| Policy | Starts with |
|---|---|
| `DeliverAll` (default) | the oldest message |
| `DeliverNew` | the next one published |
| `DeliverLast` | the newest one |
| `DeliverLastPerSubject` | the newest one of every subject |
| `DeliverByStartSequence`, `DeliverByStartTime` | that point |

**The demo shows** a start in the middle by time, the current value of every
room, several filters on one consumer, a replay with the original pauses, and
headers without payloads.

**Watch out:** the policy only applies when the consumer is created. An existing
durable continues from its position. `ReplayOriginal` keeps real gaps: an hour
of silence takes an hour.

**Official docs:**
[Consumer policies](https://docs.nats.io/learn/jetstream/policies#consumer-policies)

## priority

**Use it for** standby workers, and for a single active reader.

Clients of one consumer join a priority group. **Overflow** serves a client only
when enough messages are waiting. **Pinned** sends everything to one client
until it leaves.

**The demo shows** a standby that helps once 5 messages are waiting, and a
second client that takes over when the first stops.

**Watch out:** pinning avoids two active readers in normal operation, but it is
not a lock: a client that stalled may still finish old work after the takeover.

**Official docs:**
[Priority groups](https://docs.nats.io/learn/jetstream/priority-groups)

## push

**Use it for** existing systems that expect messages on a subject.

The server sends to a delivery subject on its own initiative. Flow control and
heartbeats keep a slow or lost client from going unnoticed.

**The demo shows** a backlog delivered without the client asking.

**Watch out:** prefer pull consumers for new code. They scale by adding clients,
and a slow client only slows itself.

**Official docs:**
[Create Consumer reference](https://docs.nats.io/reference/jetstream/api/consumer/create)
(there is no dedicated page on push consumers; the official guides use pull)

**Source:**
[push consumers in the Go client](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/README.md#receiving-messages-from-push-consumers),
[`sendFlowControl`](https://github.com/nats-io/nats-server/blob/v2.15.4/server/consumer.go#L6150),
[flow control test](https://github.com/nats-io/nats-server/blob/v2.15.4/server/jetstream_test.go#L7492)
