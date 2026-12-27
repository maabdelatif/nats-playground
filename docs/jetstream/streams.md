# Streams

Code: [jetstream_streams.go](../../internal/demo/jetstream_streams.go).
Back to the [guide](README.md).

## stream

**Use it for** anything that must outlive the moment it was published.

A publish to JetStream is acknowledged once the message is stored. The ack
carries its sequence number. No ack means "unknown", so retry with the same
message id.

**The demo shows** a limit of 5 messages, reads by sequence, deduplication by
`Nats-Msg-Id`, a publish that is refused because the stream has moved on, and
1000 publishes that do not wait for each other's acks.

```sh
natsplay stream add NOTES --subjects 'notes.>'
natsplay pub notes.a hello --js --id n1   # run twice: duplicate=true
natsplay stream get NOTES 1
```

**Watch out:** a plain `nc.Publish` to the same subject is stored as well, but
you never learn if it was not.

**Official docs:**
[Your first stream](https://docs.nats.io/learn/jetstream/your-first-stream),
[Publishing](https://docs.nats.io/learn/jetstream/publishing)

## limits

**Use it for** deciding what happens when a stream is full.

| Setting | When the limit is reached |
|---|---|
| `DiscardOld` (default) | the oldest messages are removed, publishing always works |
| `DiscardNew` | the publisher gets an error, nothing is lost |
| `DiscardNewPerSubject` | the same, applied to `MaxMsgsPerSubject` |
| `MaxAge` | messages expire, whatever the discard policy |

**The demo shows** a noisy device that cannot push out a quiet one, both
discard policies, raising a limit on a live stream, and a queue that accepts
one open job per customer.

```sh
natsplay stream add SENSORS --subjects 'sensors.*' --max-per-subject 2
natsplay pub sensors.a 'reading {{n}}' --js --count 10
natsplay stream info SENSORS
```

**Watch out:** always set `MaxBytes` or `MaxAge` in production. A stream
without limits grows until the disk or the account quota is full. Limits also
remove messages that no consumer has read yet.

**Official docs:**
[Shaping the stream](https://docs.nats.io/learn/jetstream/shaping-the-stream)

## retention

**Use it for** choosing whether a stream is a log or a queue.

| Retention | A message is removed when |
|---|---|
| `LimitsPolicy` (default) | a limit is reached; reading does not matter |
| `WorkQueuePolicy` | it was acked by its one consumer |
| `InterestPolicy` | it was acked by every consumer |

**The demo shows** messages vanishing on ack, and a second, overlapping
consumer being refused on a work queue.

```sh
natsplay stream add JOBS --subjects 'jobs.*' --retention workqueue
```

**Watch out:** an interest stream drops messages published before the first
consumer exists. Limits still apply to both queue types.

**Official docs:**
[Retention policies](https://docs.nats.io/learn/jetstream/retention-policies)

## directget

**Use it for** lookups: "what is the latest value of X?"

Reading through a consumer means creating one. A direct get is one request with
one or more replies. With `AllowDirect`, every replica may answer, and with
`MirrorDirect`, mirrors answer for the original too. This is how KV reads work.

**The demo shows** reads by sequence and subject, 4 messages for one request,
the last value of every sensor as one consistent snapshot, the same snapshot at
an earlier point, and a mirror taking part of the load.

**Watch out:** followers and mirrors may lag, so a read may not see your own
last write. The Go client has no API for the batch forms, so the demo sends the
request itself. One multi-last request returns at most 1024 subjects.

**Official docs:**
[Reading messages directly](https://docs.nats.io/learn/jetstream/get-direct)

## mirror

**Use it for** copies in other places, and for merging streams.

A **mirror** is a read-only copy of one stream with the same sequences. A
stream with **sources** collects from several and may accept publishes of its
own. Both can filter and rewrite subjects. **Republish** sends every stored
message to core NATS subscribers.

**The demo shows** a mirror, two regional streams merged under new subjects,
and a core subscriber that receives a stored message with its sequence.

```sh
natsplay stream add NOTES_COPY --mirror NOTES
```

**Watch out:** copying is asynchronous. A mirror is not a synchronous replica;
that is what `Replicas` is for (see the `cluster` demo).

**Official docs:**
[Mirrors and sources](https://docs.nats.io/learn/jetstream/mirrors-and-sources),
[Republish](https://docs.nats.io/learn/jetstream/subject-mapping#republish-to-live-subjects)

## ttl

**Use it for** messages that lose their value at different times, such as login
codes.

`MaxAge` covers the whole stream. With `AllowMsgTTL`, each message can carry its
own lifetime.

**The demo shows** a message with a 1s TTL disappearing next to one that stays.

```sh
natsplay stream add CODES --subjects 'codes.*' --allow-ttl
natsplay pub codes.joe 1234 --js --ttl 5s
```

**Watch out:** the smallest TTL is 1 second. `MaxAge` still applies.

**Official docs:**
[Per-message TTL](https://docs.nats.io/learn/jetstream/message-ttl)

## schedule

**Use it for** reminders, retries at a given time, and periodic triggers
without a cron service.

With `AllowMsgSchedules`, a stored message holds a schedule and a target. When
it is due, the server publishes the content to the target subject, which must
belong to the same stream.

**The demo shows** a one-time message after 2s, a tick every second, and
stopping it by purging the schedule message.

```sh
natsplay stream add LATER --subjects 'later.>' --allow-schedules --allow-ttl
natsplay pub later.tea 'ready' --js --delay 5s
```

**Watch out:** a subject holds one schedule. Publishing another to the same
subject replaces it, so give each timer its own, such as `timer.<order id>`.

**Official docs:**
[Scheduled message headers](https://docs.nats.io/reference/jetstream/api/headers#scheduled-messages)

**Source:**
[ADR-51: message scheduler](https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-51.md),
[`parseMsgSchedule`](https://github.com/nats-io/nats-server/blob/v2.15.4/server/scheduler.go#L334),
[parser test](https://github.com/nats-io/nats-server/blob/v2.15.4/server/jetstream_test.go#L25304)

## counter

**Use it for** totals that many clients change at once.

With `AllowMsgCounter`, a message carries an increment instead of a value. The
server adds it up and returns the new total in the ack.

**The demo shows** +1, +10 and -3 ending at 8.

**Watch out:** a counter stream accepts only increments. A retried increment
counts twice unless it has a message id.

**Official docs:**
[Counter headers](https://docs.nats.io/reference/jetstream/api/headers#counter-operations),
[Upgrade notes for 2.12](https://docs.nats.io/release-notes/upgrade-to-2.12#streams)

**Source:**
[ADR-49: distributed counters](https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-49.md),
[counter test](https://github.com/nats-io/nats-server/blob/v2.15.4/server/jetstream_test.go#L23296)

## batch

**Use it for** messages that make sense only together.

With `AllowAtomicPublish`, the messages of a batch are staged, and become
visible together on commit.

**The demo shows** an open batch that nobody can see, the commit, and a batch
with a gap that is rejected as a whole.

**Watch out:** a batch holds at most 1000 messages and is dropped if it goes
quiet for too long. For volume, use `fastbatch`.

**Official docs:**
[Atomic batch publish](https://docs.nats.io/learn/jetstream/advanced-publishing#atomic-batch-publish)

## fastbatch

**Use it for** imports and other bulk loads.

| Publish | Acks | If something is lost |
|---|---|---|
| one by one | each message, one at a time | you know which one |
| async | each message, many in flight | you know which one |
| atomic batch | one per batch | nothing is stored |
| fast batch | every N messages, N set by the server | everything before the gap is stored |

With `AllowBatchPublish`, messages are stored as they arrive. The server's acks
double as flow control: it can slow publishers down when several compete.

**The demo shows** all four with the same data, and a lost message: the server
reports the gap, closes the batch and says how far it got.

**Watch out:** the timings depend on your machine, and are printed, not
checked. On localhost, async is about as fast; fewer acks matter more with
network latency and replicas. Needs server 2.14 or later. The Go client does
not wrap the protocol, so `fastPublisher` in the code is a minimal version for
reading, not for production.

**Official docs:**
[Fast-ingest batch publish](https://docs.nats.io/learn/jetstream/advanced-publishing#fast-ingest-batch-publish),
[Choosing a mode](https://docs.nats.io/learn/jetstream/advanced-publishing#choosing-a-mode)
