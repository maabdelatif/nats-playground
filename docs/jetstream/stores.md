# Stores

Both stores are streams with a convenient API: a bucket `x` is the stream
`KV_x` or `OBJ_x`.

Code: [stores.go](../../internal/demo/stores.go).
Back to the [guide](README.md).

## kv

**Use it for** configuration, current state, locks and sessions.

A key is a subject, a value is a message, and the revision is its sequence. That
makes `Update` with a revision an optimistic lock, and `Watch` a consumer.

**The demo shows** history, a writer with a stale revision losing, a watcher
that sees every change, and a key that expires by itself.

```sh
natsplay kv add config
natsplay kv watch config '>'          # in another terminal
natsplay kv put config color blue
```

**Watch out:** `Get` may be served by a replica that lags behind. Use `Update`,
not `Get` then `Put`, whenever the new value depends on the old one. A lock with
a TTL can expire while its owner still works.

**Official docs:**
[Key-value store](https://docs.nats.io/learn/key-value/),
[Compare-and-swap](https://docs.nats.io/learn/key-value/history-and-revisions#compare-and-swap-writing-without-locks),
[Watching](https://docs.nats.io/learn/key-value/watching),
[TTL and limits](https://docs.nats.io/learn/key-value/ttl-and-limits)

## object

**Use it for** files that are larger than a message may be (1 MB by default).

An object is stored in chunks, plus one message with metadata and a digest that
is checked when reading.

**The demo shows** a 1 MiB object with headers, a link to it, and a sealed
bucket.

```sh
natsplay object add files
natsplay object put files README.md
```

**Watch out:** it is no replacement for S3: there is no partial update, and a
bucket lives on the servers that hold its stream.

**Official docs:**
[Object store](https://docs.nats.io/learn/object-store/),
[Metadata and links](https://docs.nats.io/learn/object-store/metadata-and-links)
