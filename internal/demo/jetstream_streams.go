package demo

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func streams(e *Env) {
	_, js := e.JetStream()

	e.Step("Create a stream capturing demo.stream.>, at most 5 messages, compressed on disk")
	s := e.Stream(js, jetstream.StreamConfig{
		Name: "DEMO_STREAM", Subjects: []string{"demo.stream.>"},
		MaxMsgs: 5, Storage: jetstream.FileStorage, Compression: jetstream.S2Compression,
		Duplicates: time.Minute,
	})

	e.Step("Publish 8 messages; each one is acknowledged once stored")
	pubN(e, js, "demo.stream.a", 8)
	st := must(s.Info(e)).State
	e.Expect(st.Msgs == 5 && st.FirstSeq == 4, "limits kept the newest %d (seq %d-%d)", st.Msgs, st.FirstSeq, st.LastSeq)

	e.Step("Read directly by sequence and by subject")
	e.Say("seq 6 = %q, last on demo.stream.a = %q", must(s.GetMsg(e, 6)).Data, must(s.GetLastMsgForSubject(e, "demo.stream.a")).Data)

	e.Step("Publish twice with the same message id")
	must(js.Publish(e, "demo.stream.b", []byte("order"), jetstream.WithMsgID("order-1")))
	ack := must(js.Publish(e, "demo.stream.b", []byte("order"), jetstream.WithMsgID("order-1")))
	e.Expect(ack.Duplicate, "the second publish was recognised as a duplicate and dropped")

	e.Step("Optimistic concurrency: publish only if the stream is still at seq 1")
	_, err := js.Publish(e, "demo.stream.b", nil, jetstream.WithExpectLastSequence(1))
	e.Expect(err != nil, "rejected: %v", err)

	e.Step("Async publish: 1000 messages without waiting for each ack")
	start := time.Now()
	for range 1000 {
		must(js.PublishAsync("demo.stream.fast", nil))
	}
	select {
	case <-js.PublishAsyncComplete():
	case <-e.Done():
		check(e.Err())
	}
	e.Say("1000 acks in %v", time.Since(start).Round(time.Millisecond))

	e.Step("Purge")
	check(s.Purge(e))
	e.Expect(must(s.Info(e)).State.Msgs == 0, "stream is empty")
}

func retention(e *Env) {
	_, js := e.JetStream()
	count := func(s jetstream.Stream) uint64 { return must(s.Info(e)).State.Msgs }

	e.Step("Work queue: a message is removed as soon as it is acked")
	wq := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_WORKQUEUE", Subjects: []string{"demo.wq.*"}, Retention: jetstream.WorkQueuePolicy})
	pubN(e, js, "demo.wq.jobs", 3)
	c := must(wq.CreateOrUpdateConsumer(e, jetstream.ConsumerConfig{Durable: "worker", AckPolicy: jetstream.AckExplicitPolicy}))
	check(fetch(c, 1, time.Second)[0].DoubleAck(e))
	e.Expect(waitFor(time.Second, func() bool { return count(wq) == 2 }), "3 published, 1 acked, 2 left")
	_, err := wq.CreateConsumer(e, jetstream.ConsumerConfig{Durable: "rival", AckPolicy: jetstream.AckExplicitPolicy})
	e.Expect(err != nil, "a second overlapping consumer is refused: %v", err)

	e.Step("Interest: a message stays until every consumer has acked it")
	in := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_INTEREST", Subjects: []string{"demo.interest"}, Retention: jetstream.InterestPolicy})
	must(js.Publish(e, "demo.interest", nil))
	e.Expect(count(in) == 0, "without consumers nothing is kept")
	a := must(in.CreateOrUpdateConsumer(e, jetstream.ConsumerConfig{Durable: "a", AckPolicy: jetstream.AckExplicitPolicy}))
	b := must(in.CreateOrUpdateConsumer(e, jetstream.ConsumerConfig{Durable: "b", AckPolicy: jetstream.AckExplicitPolicy}))
	must(js.Publish(e, "demo.interest", nil))
	check(fetch(a, 1, time.Second)[0].DoubleAck(e))
	e.Expect(count(in) == 1, "acked by a only: still stored")
	check(fetch(b, 1, time.Second)[0].DoubleAck(e))
	e.Expect(waitFor(time.Second, func() bool { return count(in) == 0 }), "acked by a and b: removed")
}

func mirror(e *Env) {
	nc, js := e.JetStream()
	e.Step("Two origin streams: DEMO_EU and DEMO_US")
	e.Stream(js, jetstream.StreamConfig{Name: "DEMO_EU", Subjects: []string{"demo.eu.*"}})
	e.Stream(js, jetstream.StreamConfig{Name: "DEMO_US", Subjects: []string{"demo.us.*"}})
	pubN(e, js, "demo.eu.orders", 3)
	pubN(e, js, "demo.us.orders", 2)
	has := func(s jetstream.Stream, n uint64) bool {
		return waitFor(10*time.Second, func() bool { return must(s.Info(e)).State.Msgs == n })
	}

	e.Step("Mirror: a read-only copy of one stream")
	m := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_EU_COPY", Mirror: &jetstream.StreamSource{Name: "DEMO_EU"}})
	e.Expect(has(m, 3), "DEMO_EU_COPY holds the 3 EU messages")

	e.Step("Sources: aggregate both streams, rewriting subjects on the way in")
	src := func(name, region string) *jetstream.StreamSource {
		return &jetstream.StreamSource{Name: name, SubjectTransforms: []jetstream.SubjectTransformConfig{
			{Source: "demo." + region + ".*", Destination: "demo.global." + region + ".{{wildcard(1)}}"},
		}}
	}
	g := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_GLOBAL", Sources: []*jetstream.StreamSource{src("DEMO_EU", "eu"), src("DEMO_US", "us")}})
	e.Expect(has(g, 5), "DEMO_GLOBAL holds all 5")
	last := must(g.GetLastMsgForSubject(e, "demo.global.us.orders"))
	e.Expect(string(last.Data) == "msg-2", "US orders are stored under %s", last.Subject)

	e.Step("Republish: stored messages are re-emitted for plain core subscribers")
	e.Stream(js, jetstream.StreamConfig{Name: "DEMO_REPUB", Subjects: []string{"demo.repub.in.*"},
		RePublish: &jetstream.RePublish{Source: "demo.repub.in.*", Destination: "demo.repub.live.{{wildcard(1)}}"}})
	sub := must(nc.SubscribeSync("demo.repub.live.*"))
	must(js.Publish(e, "demo.repub.in.x", []byte("stored")))
	r := next(sub)
	e.Expect(r.Header.Get("Nats-Sequence") == "1", "core subscriber got %s with stream sequence %s in the header", r.Subject, r.Header.Get("Nats-Sequence"))
}

func msgTTL(e *Env) {
	_, js := e.JetStream()
	s := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_TTL", Subjects: []string{"demo.ttl.*"}, AllowMsgTTL: true})

	e.Step("Publish one message with a 1s TTL and one without")
	must(js.Publish(e, "demo.ttl.short", []byte("otp code"), jetstream.WithMsgTTL(time.Second)))
	must(js.Publish(e, "demo.ttl.long", []byte("keep me")))
	e.Expect(must(s.Info(e)).State.Msgs == 2, "both are stored")
	start := time.Now()
	gone := waitFor(5*time.Second, func() bool { return must(s.Info(e)).State.Msgs == 1 })
	e.Expect(gone, "after %v only the message without a TTL is left", time.Since(start).Round(100*time.Millisecond))
}

func schedule(e *Env) {
	_, js := e.JetStream()
	s := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_SCHEDULE", Subjects: []string{"demo.sched.>"}, AllowMsgSchedules: true, AllowMsgTTL: true})
	c := must(s.CreateOrUpdateConsumer(e, jetstream.ConsumerConfig{FilterSubject: "demo.sched.out.*"}))

	e.Step("Deliver once, about 2 seconds from now")
	start := time.Now()
	must(js.Publish(e, "demo.sched.jobs.reminder", []byte("stand up!"),
		jetstream.WithScheduleAt(start.Add(2*time.Second)), jetstream.WithScheduleTarget("demo.sched.out.reminder")))
	m := must(c.Next(jetstream.FetchMaxWait(6 * time.Second)))
	e.Expect(string(m.Data()) == "stand up!", "%q arrived on %s after %v", m.Data(), m.Subject(), time.Since(start).Round(100*time.Millisecond))

	e.Step("Deliver every second until the schedule is removed")
	must(js.Publish(e, "demo.sched.jobs.tick", []byte("tick"),
		jetstream.WithScheduleEvery(time.Second), jetstream.WithScheduleTarget("demo.sched.out.tick")))
	for range 2 {
		m := must(c.Next(jetstream.FetchMaxWait(5 * time.Second)))
		e.Say("%s at +%v", m.Data(), time.Since(start).Round(100*time.Millisecond))
	}
	check(s.Purge(e, jetstream.WithPurgeSubject("demo.sched.jobs.tick")))
	fetch(c, 1, 100*time.Millisecond) // a tick may already have been on its way
	e.Expect(len(fetch(c, 1, 1500*time.Millisecond)) == 0, "purging the schedule message stops the ticks")
	e.Say("Cron expressions work too: jetstream.WithScheduleCron(\"0 0 9 * * 1-5\")")
}

func counter(e *Env) {
	_, js := e.JetStream()
	s := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_COUNTER", Subjects: []string{"demo.count.*"}, AllowMsgCounter: true, AllowDirect: true})
	add := func(delta string) string {
		m := nats.NewMsg("demo.count.visits")
		m.Header.Set("Nats-Incr", delta)
		return must(js.PublishMsg(e, m)).Value
	}
	e.Step("Publish increments; the ack returns the new total")
	for _, d := range []string{"+1", "+10", "-3"} {
		e.Say("%4s → %s", d, add(d))
	}
	last := must(s.GetLastMsgForSubject(e, "demo.count.visits"))
	e.Expect(string(last.Data) == `{"val":"8"}`, "current value is the last message: %s", last.Data)
}

func batch(e *Env) {
	nc, js := e.JetStream()
	s := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_BATCH", Subjects: []string{"demo.batch.*"}, AllowAtomicPublish: true})
	msg := func(id string, seq int, commit bool) *nats.Msg {
		m := nats.NewMsg(fmt.Sprintf("demo.batch.row%d", seq))
		m.Header.Set("Nats-Batch-Id", id)
		m.Header.Set("Nats-Batch-Sequence", fmt.Sprint(seq))
		if commit {
			m.Header.Set("Nats-Batch-Commit", "1")
		}
		return m
	}
	count := func() uint64 { return must(s.Info(e)).State.Msgs }

	e.Step("Send 2 messages of a batch without committing")
	for i := 1; i <= 2; i++ {
		must(nc.RequestMsg(msg("tx-1", i, false), 2*time.Second))
	}
	e.Expect(count() == 0, "nothing is visible in the stream yet")

	e.Step("Send the 3rd with a commit")
	ack := must(nc.RequestMsg(msg("tx-1", 3, true), 2*time.Second))
	e.Say("commit ack: %s", ack.Data)
	e.Expect(count() == 3, "all 3 appeared at once")

	e.Step("A batch with a gap in its sequence")
	must(nc.RequestMsg(msg("tx-2", 1, false), 2*time.Second))
	ack = must(nc.RequestMsg(msg("tx-2", 3, true), 2*time.Second))
	e.Expect(strings.Contains(string(ack.Data), "error") && count() == 3, "rejected as a whole: %s", ack.Data)
}

func limits(e *Env) {
	_, js := e.JetStream()
	stored := func(s jetstream.Stream) map[string]uint64 {
		return must(s.Info(e, jetstream.WithSubjectFilter(">"))).State.Subjects
	}

	e.Step("Per-subject limit: keep the newest 2 messages of every device")
	per := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_LIMITS_SUBJECT", Subjects: []string{"demo.limits.dev.*"}, MaxMsgsPerSubject: 2})
	pubN(e, js, "demo.limits.dev.noisy", 100)
	pubN(e, js, "demo.limits.dev.quiet", 1)
	got := stored(per)
	e.Expect(got["demo.limits.dev.noisy"] == 2 && got["demo.limits.dev.quiet"] == 1,
		"noisy published 100 and keeps 2; it cannot push out quiet's 1")

	e.Step("Discard old (the default): a full stream drops its oldest message")
	old := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_LIMITS_OLD", Subjects: []string{"demo.limits.old"}, MaxMsgs: 3, Discard: jetstream.DiscardOld})
	pubN(e, js, "demo.limits.old", 4)
	st := must(old.Info(e)).State
	e.Expect(st.Msgs == 3 && st.FirstSeq == 2, "the 4th publish succeeded, message 1 is gone")

	e.Step("Discard new: a full stream refuses the publisher instead")
	cfg := jetstream.StreamConfig{Name: "DEMO_LIMITS_NEW", Subjects: []string{"demo.limits.new"}, MaxMsgs: 3, Discard: jetstream.DiscardNew}
	full := e.Stream(js, cfg)
	pubN(e, js, "demo.limits.new", 3)
	_, err := js.Publish(e, "demo.limits.new", []byte("msg-4"))
	e.Expect(err != nil && must(full.Info(e)).State.FirstSeq == 1, "rejected, nothing lost: %v", err)

	e.Step("Raise the limit on the live stream")
	cfg.MaxMsgs = 4
	must(js.UpdateStream(e, cfg))
	must(js.Publish(e, "demo.limits.new", []byte("msg-4")))
	e.Expect(true, "the same publish is accepted now")

	e.Step("Discard new per subject, on a work queue: one open job per customer")
	jobs := e.Stream(js, jetstream.StreamConfig{
		Name: "DEMO_LIMITS_JOBS", Subjects: []string{"demo.limits.job.*"}, Retention: jetstream.WorkQueuePolicy,
		MaxMsgsPerSubject: 1, Discard: jetstream.DiscardNew, DiscardNewPerSubject: true,
	})
	must(js.Publish(e, "demo.limits.job.ann", nil))
	_, err = js.Publish(e, "demo.limits.job.ann", nil)
	e.Expect(err != nil, "a second job for ann is refused: %v", err)
	must(js.Publish(e, "demo.limits.job.bob", nil))
	c := must(jobs.CreateOrUpdateConsumer(e, jetstream.ConsumerConfig{Durable: "worker", AckPolicy: jetstream.AckExplicitPolicy}))
	check(fetch(c, 1, 2*time.Second)[0].DoubleAck(e)) // ann's: the oldest
	e.Expect(waitFor(3*time.Second, func() bool {
		_, err := js.Publish(e, "demo.limits.job.ann", nil)
		return err == nil
	}), "bob was not affected, and ann may queue again once her job is done")

	e.Step("Max age: messages expire without anyone reading them")
	aged := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_LIMITS_AGE", Subjects: []string{"demo.limits.age"}, MaxAge: time.Second})
	pubN(e, js, "demo.limits.age", 3)
	e.Expect(waitFor(5*time.Second, func() bool { return must(aged.Info(e)).State.Msgs == 0 }), "the stream emptied itself")
}

func directGet(e *Env) {
	nc, js := e.JetStream()
	e.Step("Store 3 readings of 3 sensors in a stream with AllowDirect")
	s := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_DIRECT", Subjects: []string{"demo.direct.*"}, AllowDirect: true})
	for round := 1; round <= 3; round++ {
		for _, sensor := range []string{"a", "b", "c"} {
			must(js.Publish(e, "demo.direct."+sensor, fmt.Appendf(nil, "%s%d", sensor, round)))
		}
	}

	e.Step("Single reads: by sequence, last on a subject, next on a subject")
	e.Expect(string(must(s.GetMsg(e, 5)).Data) == "b2", "seq 5 is b2")
	e.Expect(string(must(s.GetLastMsgForSubject(e, "demo.direct.a")).Data) == "a3", "the last reading of a is a3")
	n := must(s.GetMsg(e, 4, jetstream.WithGetMsgSubject("demo.direct.c")))
	e.Expect(string(n.Data) == "c2", "the first reading of c from seq 4 on is c2 (seq %d)", n.Sequence)

	// The Go client has no batch direct get yet, but the API is one request
	// with many replies. A 204 status marks the end.
	api := "$JS.API.DIRECT.GET.DEMO_DIRECT"
	get := func(request string) (out []string) {
		inbox := nc.NewInbox()
		sub := must(nc.SubscribeSync(inbox))
		defer func() { _ = sub.Unsubscribe() }()
		check(nc.PublishRequest(api, inbox, []byte(request)))
		for {
			m := next(sub)
			switch status := m.Header.Get("Status"); status {
			case "":
				out = append(out, string(m.Data))
			case "204":
				return out
			default:
				check(fmt.Errorf("direct get: %s %s", status, m.Header.Get("Description")))
			}
		}
	}
	e.Step("Batch read: 4 messages from seq 2 with one request")
	got := get(`{"seq":2,"batch":4}`)
	e.Expect(fmt.Sprint(got) == "[b1 c1 a2 b2]", "%v", got)

	e.Step("Multi-last: the current value of every sensor, as one consistent snapshot")
	got = get(`{"multi_last":["demo.direct.*"]}`)
	e.Expect(fmt.Sprint(got) == "[a3 b3 c3]", "%v", got)
	got = get(`{"multi_last":["demo.direct.*"],"up_to_seq":6}`)
	e.Expect(fmt.Sprint(got) == "[a2 b2 c2]", "the same snapshot as it was at seq 6: %v", got)
	e.Expect(must(s.Info(e)).State.Consumers == 0, "no consumer was created for any of this")

	e.Step("Add a mirror with MirrorDirect: it helps to answer reads for the original")
	m := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_DIRECT_COPY", Mirror: &jetstream.StreamSource{Name: "DEMO_DIRECT"}, AllowDirect: true, MirrorDirect: true})
	e.Expect(waitFor(10*time.Second, func() bool { return must(m.Info(e)).State.Msgs == 9 }), "the mirror has caught up")
	servedBy := map[string]int{}
	waitFor(10*time.Second, func() bool {
		r := must(nc.Request(api, []byte(`{"seq":1}`), 2*time.Second))
		servedBy[r.Header.Get("Nats-Stream")]++
		return len(servedBy) == 2
	})
	e.Expect(len(servedBy) == 2, "requests to DEMO_DIRECT were answered by %v", servedBy)
	e.Say("A mirror or follower may lag: use direct gets where slightly stale data is fine.")
}

// fastPublisher speaks the fast batch protocol, which the Go client does not
// wrap yet. All control information travels in the reply subject:
//
//	<inbox>.<batch id>.<ack every>.<gap mode>.<sequence>.<operation>.$FI
type fastPublisher struct {
	nc      *nats.Conn
	replies *nats.Subscription
	prefix  string
	seq     uint64 // last sequence sent
	acked   uint64 // last sequence the server confirmed
	every   uint64 // the server acks every n messages; it may change this
}

const (
	fastStart = iota
	fastAppend
	fastCommit
)

// fastReply is an ack ("ack"), a gap report ("gap"), an error ("err"), or,
// with no type, the final ack of the batch.
type fastReply struct {
	Type     string              `json:"type"`
	Seq      uint64              `json:"seq"`
	Messages uint64              `json:"msgs"`
	Count    int                 `json:"count"`
	Error    *jetstream.APIError `json:"error"`
}

func newFastPublisher(nc *nats.Conn, id string) *fastPublisher {
	inbox := nc.NewInbox()
	return &fastPublisher{nc: nc, replies: must(nc.SubscribeSync(inbox + ".>")), prefix: inbox + "." + id + ".200.fail"}
}

func (p *fastPublisher) send(subject string, data []byte, seq uint64, op int) {
	reply := fmt.Sprintf("%s.%d.%d.$FI", p.prefix, seq, op)
	check(p.nc.PublishRequest(subject, reply, data))
	p.seq = seq
}

func (p *fastPublisher) read() fastReply {
	var r fastReply
	check(json.Unmarshal(next(p.replies).Data, &r))
	if r.Error != nil {
		check(r.Error)
	}
	if r.Type == "ack" {
		p.acked, p.every = r.Seq, r.Messages
	}
	return r
}

// publish sends n messages, never more than two ack intervals ahead of the
// server, and returns the final ack.
func (p *fastPublisher) publish(subject string, data []byte, n uint64) fastReply {
	p.send(subject, data, 1, fastStart)
	p.read() // tells us the initial ack interval
	for seq := uint64(2); seq < n; seq++ {
		for seq > p.acked+2*p.every {
			p.read()
		}
		p.send(subject, data, seq, fastAppend)
	}
	p.send(subject, data, n, fastCommit)
	for {
		if r := p.read(); r.Type == "" {
			return r
		}
	}
}

func fastBatch(e *Env) {
	nc, js := e.JetStream()
	s := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_FAST", Subjects: []string{"demo.fast"}, AllowBatchPublish: true, AllowAtomicPublish: true})
	count := func() uint64 { return must(s.Info(e)).State.Msgs }
	const n = 5000
	data := make([]byte, 128)
	timed := func(how string, n int, f func()) {
		start := time.Now()
		f()
		d := time.Since(start)
		e.Say("%-24s %5d messages in %8v  (%.0f/s)", how, n, d.Round(100*time.Microsecond), float64(n)/d.Seconds())
	}

	e.Step("Publish the same data in four ways")
	timed("one by one", n/10, func() {
		for range n / 10 {
			must(js.Publish(e, "demo.fast", data))
		}
	})
	timed("async, an ack for each", n, func() {
		for range n {
			must(js.PublishAsync("demo.fast", data, jetstream.WithStallWait(5*time.Second)))
		}
		select {
		case <-js.PublishAsyncComplete():
		case <-e.Done():
			check(e.Err())
		}
	})
	timed("atomic batches of 1000", n, func() {
		for b := range n / 1000 {
			for i := 1; i <= 1000; i++ {
				m := nats.NewMsg("demo.fast")
				m.Data = data
				m.Header.Set("Nats-Batch-Id", fmt.Sprintf("atomic-%d", b))
				m.Header.Set("Nats-Batch-Sequence", fmt.Sprint(i))
				if i < 1000 {
					check(nc.PublishMsg(m))
					continue
				}
				m.Header.Set("Nats-Batch-Commit", "1")
				var r fastReply
				check(json.Unmarshal(must(nc.RequestMsg(m, 5*time.Second)).Data, &r))
				if r.Error != nil {
					check(r.Error)
				}
			}
		}
	})
	before := count()
	p := newFastPublisher(nc, "import-1")
	var final fastReply
	timed("one fast batch", n, func() { final = p.publish("demo.fast", data, n) })
	e.Say("numbers from one run on one machine: compare the shapes, not the digits")
	e.Expect(final.Count == n && count()-before == n, "the final ack covers all %d messages; the server acked every %d on the way", final.Count, p.every)

	e.Step("Lose message 3 of a fast batch")
	before = count()
	p = newFastPublisher(nc, "import-2")
	p.send("demo.fast", data, 1, fastStart)
	p.read()
	p.send("demo.fast", data, 2, fastAppend)
	p.send("demo.fast", data, 4, fastAppend)
	r := p.read()
	for r.Type == "ack" {
		r = p.read()
	}
	e.Expect(r.Type == "gap", "the server noticed the gap before message %d", r.Seq)
	r = p.read()
	e.Expect(r.Count == 2 && count()-before == 2, "it closed the batch and kept the first %d: resume from there (an atomic batch would keep none)", r.Count)
}
