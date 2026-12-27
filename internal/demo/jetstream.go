package demo

import (
	"fmt"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	streamGroup   = "JetStream: streams"
	consumerGroup = "JetStream: consumers"
	patternGroup  = "JetStream: patterns"
	storeGroup    = "JetStream: stores"
)

// jetstreamDemos are listed in learning order. Each one is explained in
// docs/jetstream, in the file named after its group.
var jetstreamDemos = []Demo{
	{Group: streamGroup, Name: "stream", Summary: "Persistence, limits, deduplication, optimistic concurrency, async publish.", Run: streams},
	{Group: streamGroup, Name: "limits", Summary: "What happens when a stream is full: discard old or new, per-subject limits, max age.", Run: limits},
	{Group: streamGroup, Name: "retention", Summary: "Work-queue and interest retention: messages disappear once handled.", Run: retention},
	{Group: streamGroup, Name: "directget", Summary: "Read without a consumer: by sequence, by subject, in batches, from mirrors.", Run: directGet},
	{Group: streamGroup, Name: "mirror", Summary: "Mirrors, sources, subject transforms and republish.", Run: mirror},
	{Group: streamGroup, Name: "ttl", Summary: "Per-message TTL.", Run: msgTTL},
	{Group: streamGroup, Name: "schedule", Summary: "Delayed and recurring messages, scheduled by the server.", Run: schedule},
	{Group: streamGroup, Name: "counter", Summary: "Distributed counters stored in a stream.", Run: counter},
	{Group: streamGroup, Name: "batch", Summary: "Atomic batch publish: all messages or none.", Run: batch},
	{Group: streamGroup, Name: "fastbatch", Summary: "Fast batch publish: high throughput with flow control and gap detection.", Run: fastBatch},

	{Group: consumerGroup, Name: "consumer", Summary: "Pull consumers: durable position, replay, filters, ordered, pause.", Run: consumers},
	{Group: consumerGroup, Name: "acks", Summary: "At-least-once delivery: ack, nak, term, redelivery backoff, max deliveries.", Run: acks},
	{Group: consumerGroup, Name: "replay", Summary: "Where to start and what to get: by time, last per subject, headers only, original speed.", Run: replay},
	{Group: consumerGroup, Name: "priority", Summary: "Priority groups: overflow and pinned-client consumers.", Run: priority},
	{Group: consumerGroup, Name: "push", Summary: "Push consumers: the server sends to a subject at its own pace.", Run: push},

	{Group: patternGroup, Name: "workers", Summary: "Worker pool: load sharing, crash recovery, backpressure, long-running jobs.", Run: workers},
	{Group: patternGroup, Name: "dlq", Summary: "Dead-letter queue: park poison messages with context, fix the bug, replay.", Run: deadLetters},
	{Group: patternGroup, Name: "exactly-once", Summary: "Exactly-once effects: deduplicated publish, idempotent handler, confirmed ack.", Run: exactlyOnce},
	{Group: patternGroup, Name: "eventsource", Summary: "Event sourcing: state from replay, conflict detection, snapshots by rollup.", Run: eventSource},
	{Group: patternGroup, Name: "partition", Summary: "Ordered processing per key while scaling out over partitions.", Run: partition},
	{Group: patternGroup, Name: "orders", Summary: "End to end: an order pipeline with work queue, retries, DLQ, KV status and reminders.", Run: orders},
}

func pubN(e *Env, js jetstream.JetStream, subject string, n int) {
	for i := 1; i <= n; i++ {
		must(js.Publish(e, subject, fmt.Appendf(nil, "msg-%d", i)))
	}
}
