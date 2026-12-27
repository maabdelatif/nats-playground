# Patterns

These demos combine streams and consumers into solutions for common problems.

Code: [jetstream_patterns.go](../../internal/demo/jetstream_patterns.go).
Back to the [guide](README.md).

## workers

**Problem:** more jobs than one process can handle, and processes that crash.

**Solution:** a work-queue stream with *one* durable consumer that all workers
share. There is no assignment and no rebalancing: start another worker, and it
gets the next message.

| Setting | Controls |
|---|---|
| `AckWait` | how soon another worker takes over after a crash |
| `MaxAckPending` | unacked jobs across *all* workers: the backpressure limit |
| `PullMaxMessages` | jobs one worker reserves in advance |
| `InProgress()` | more time for one job |

**The demo shows** 30 jobs shared by 3 workers, 2 jobs of a crashed worker
delivered again after 2s, a hard stop at 4 unacked jobs, and a 3s job that
survives a 2s `AckWait`.

```sh
natsplay stream add JOBS --subjects 'jobs.*' --retention workqueue
natsplay consumer add JOBS pool
natsplay consumer next JOBS pool --follow    # in several terminals
natsplay pub jobs.a 'job {{n}}' --js --count 20
```

**Watch out:** if `MaxAckPending` is lower than the number of workers, some stay
idle. A short `AckWait` without `InProgress` runs slow jobs twice.

**Official docs:**
[Scaling a consumer](https://docs.nats.io/learn/jetstream/worker-pool)

## dlq

**Problem:** one message always fails. Retrying forever wastes time; dropping it
loses data.

**Solution:** NATS has no built-in dead-letter queue, but all the parts:

```
jobs ─▶ worker ─(3 failures)─▶ advisory ─▶ events stream ─▶ handler ─▶ dead-letter stream
  ▲                                                                            │
  └───────────────────────── replay after the fix ─────────────────────────────┘
```

1. `MaxDeliver` makes the server give up and publish an advisory.
2. A stream captures the advisories. Without it, they are lost while the
   handler is down.
3. The handler loads the original by sequence and stores it with context: the
   subject, the number of deliveries. The message id makes this step repeatable.
4. After a fix, the letter is published to its original subject again.

**The demo shows** the whole cycle with a parser bug.

**Watch out:** advisories hold a sequence, not the payload, so the original must
still be in the stream when the handler runs: check your limits. A replay
reaches *every* consumer of the original subject. `Term` does not produce this
advisory but a separate one (`MSG_TERMINATED`). Alert when the dead-letter
stream is not empty, or nobody will look.

**Official docs:**
[Term: the poison message path](https://docs.nats.io/learn/jetstream/acknowledgment#term-the-poison-message-path),
[Max deliver advisory](https://docs.nats.io/reference/jetstream/advisory/max-deliver)

## exactly-once

**Problem:** networks fail between "done" and "I know that it is done", so
everything gets retried.

**Solution:** nobody can deliver exactly once, but the *effect* can happen once.
That takes three parts:

| Where it breaks | Remedy |
|---|---|
| the publish ack is lost | `Nats-Msg-Id`, deduplicated by the stream |
| the handler dies before its ack | an idempotent handler |
| the ack is lost | `DoubleAck` |

The handler stores the new balance *together with* the sequence that caused it,
in one atomic write. A repeated message then recognises itself.

**The demo shows** two handlers that crash at the same point. The naive one
books 200 instead of 100. It ends with a retry that comes after the duplicate
window and is stored again.

**Watch out:** comparing with the *last* sequence is only correct if the
messages of one account are processed in order. With parallel workers, combine
it with `partition`, or store all processed ids. The duplicate window is 2
minutes by default. External effects such as emails need an idempotency key at
the other end.

**Official docs:**
[Avoiding duplicate writes](https://docs.nats.io/learn/jetstream/publishing#avoiding-duplicate-writes),
[Double ack](https://docs.nats.io/learn/jetstream/delivery-and-acknowledgment#double-ack-make-sure-the-ack-landed)

## eventsource

**Problem:** you need the history of a thing, not just its current state, and
concurrent changes must not overwrite each other.

**Solution:** one subject per entity (`account.ann`), events only appended,
state computed by replay. Each append says which event it expects to be the last
of its subject. If that is wrong, someone else was faster: reload and decide
again. A snapshot with the header `Nats-Rollup: sub` replaces the older events
of its subject.

**The demo shows** a balance from 3 events, two withdrawals where only the first
succeeds, another account that is not affected, and a snapshot that shortens the
replay to 1 event.

**Watch out:** a rollup deletes history. If you need it for auditing, publish
snapshots to a separate subject and keep the events. Do not limit such a stream
by age or size: it is the database.

**Official docs:**
[Expected state headers](https://docs.nats.io/reference/jetstream/api/headers#expected-state-headers),
[Message rollup](https://docs.nats.io/reference/jetstream/api/headers#message-rollup)

**Source:**
[expected sequence check](https://github.com/nats-io/nats-server/blob/v2.15.4/server/stream.go#L6888),
[`processJetStreamMsgWithRollup`](https://github.com/nats-io/nats-server/blob/v2.15.4/server/stream.go#L7635),
[rollup test](https://github.com/nats-io/nats-server/blob/v2.15.4/server/jetstream_test.go#L17946)

## partition

**Problem:** updates of one customer must be processed in order, but one worker
is too slow for all of them.

**Solution:** order only matters per key. A subject transform adds a partition
number computed from the key, so a customer always ends up in the same one:

```
orders.ann ─▶ orders.2.ann ─▶ consumer partition-2 (MaxAckPending: 1) ─▶ active worker + standby
```

`MaxAckPending: 1` gives the ordering, the number of partitions the parallelism.

**The demo shows** two updates that overtake each other on a shared consumer,
then 9 customers over 3 partitions, all in order, with a second worker ready on
each.

**Watch out:** changing the number of partitions moves keys: drain the stream
first. Pick more partitions than you need today. One busy key cannot be split,
and a failing message blocks its partition until it is acked, terminated, or
given up.

**Official docs:**
[The transform language](https://docs.nats.io/learn/jetstream/subject-mapping#the-transform-language)

## orders

**Problem:** seeing how the pieces fit together.

**Solution:** a small shop. Two workers share one queue, and every step may be
repeated safely.

| Part | From |
|---|---|
| jobs on `work.<event>.<order>` | `retention`, `workers` |
| double submit is ignored | `exactly-once` |
| provider down: nak with delay | `acks` |
| unknown payment method: store, then `Term` | `dlq` |
| order status in a bucket, with history | `kv` |
| invoice reminder | `schedule` |
| "paid" and "reminded" at the same moment | compare-and-set, `kv` |

| Order | What happens | Ends as |
|---|---|---|
| 1 | card, submitted twice | paid |
| 2 | provider fails once | paid |
| 3 | unknown payment method | rejected |
| 4 | invoice, not paid in time | reminded |
| 5 | invoice, paid before the reminder | paid |

**Details worth reading in the code**

- The dead letter goes directly from the worker to the stream: it already knows
  that retrying is pointless, so there is no need to wait for `MaxDeliver`.
- The timer is set *before* the status. A crash in between leaves a harmless
  timer, not an order that waits forever.
- The reminder is not cancelled when the payment arrives. It checks the status
  when it fires, which works in every order of events.

**Watch out:** jobs have no `MaxDeliver` here, so an unexpected permanent error
would be retried forever. Add the `dlq` pattern for those.

**Official docs:**
[JetStream deep dive](https://docs.nats.io/learn/jetstream/),
[Key-value store](https://docs.nats.io/learn/key-value/)
