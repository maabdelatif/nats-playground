package demo

import (
	"errors"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func consumers(e *Env) {
	_, js := e.JetStream()
	s := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_CONSUMER", Subjects: []string{"demo.consumer.>"}})
	pubN(e, js, "demo.consumer.a", 5)
	pubN(e, js, "demo.consumer.b", 5)

	e.Step("Durable consumer: read 3, 'crash', come back")
	cfg := jetstream.ConsumerConfig{Durable: "worker", AckPolicy: jetstream.AckExplicitPolicy}
	c := must(s.CreateOrUpdateConsumer(e, cfg))
	for _, m := range fetch(c, 3, time.Second) {
		check(m.DoubleAck(e)) // waits for the server to confirm the ack
	}
	c = must(js.Consumer(e, "DEMO_CONSUMER", "worker"))
	m := must(c.Next(jetstream.FetchMaxWait(time.Second)))
	md := must(m.Metadata())
	check(m.Ack())
	e.Expect(md.Sequence.Stream == 4, "a new client resumes at stream seq %d", md.Sequence.Stream)

	e.Step("Filtered consumer, starting from the last message")
	last := must(s.CreateOrUpdateConsumer(e, jetstream.ConsumerConfig{
		FilterSubject: "demo.consumer.b", DeliverPolicy: jetstream.DeliverLastPolicy,
	}))
	got := fetch(last, 10, 300*time.Millisecond)
	e.Expect(len(got) == 1 && string(got[0].Data()) == "msg-5", "got only %q from %s", got[0].Data(), got[0].Subject())

	e.Step("Ordered consumer: no acks, strict order, recreates itself on gaps")
	oc := must(s.OrderedConsumer(e, jetstream.OrderedConsumerConfig{OptStartSeq: 6, DeliverPolicy: jetstream.DeliverByStartSequencePolicy}))
	it := must(oc.Messages())
	var seqs []uint64
	for range 5 {
		seqs = append(seqs, must(must(it.Next()).Metadata()).Sequence.Stream)
	}
	it.Stop()
	e.Expect(seqs[0] == 6 && seqs[4] == 10, "replayed from seq 6: %v", seqs)

	e.Step("Pause delivery on the server, then resume")
	must(js.PauseConsumer(e, "DEMO_CONSUMER", "worker", time.Now().Add(time.Minute)))
	e.Expect(len(fetch(c, 1, 300*time.Millisecond)) == 0, "a paused consumer delivers nothing")
	must(js.ResumeConsumer(e, "DEMO_CONSUMER", "worker"))
	e.Expect(len(fetch(c, 1, 2*time.Second)) == 1, "delivery continues after resume")
}

func acks(e *Env) {
	nc, js := e.JetStream()
	s := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_ACKS", Subjects: []string{"demo.acks.*"}})
	advisories := must(nc.SubscribeSync("$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.DEMO_ACKS.*"))

	c := must(s.CreateOrUpdateConsumer(e, jetstream.ConsumerConfig{
		Durable: "worker", AckPolicy: jetstream.AckExplicitPolicy,
		MaxDeliver: 3, BackOff: []time.Duration{200 * time.Millisecond, 400 * time.Millisecond},
	}))
	recv := func() jetstream.Msg { return must(c.Next(jetstream.FetchMaxWait(3 * time.Second))) }

	e.Step("Nak with a delay: 'try again in 300ms'")
	must(js.Publish(e, "demo.acks.nak", []byte("flaky")))
	check(recv().NakWithDelay(300 * time.Millisecond))
	start := time.Now()
	m := recv()
	e.Expect(must(m.Metadata()).NumDelivered == 2, "redelivered after %v (delivery #2)", time.Since(start).Round(10*time.Millisecond))
	check(m.DoubleAck(e))

	e.Step("Term: 'never send this again'")
	must(js.Publish(e, "demo.acks.term", []byte("malformed")))
	check(recv().TermWithReason("cannot parse"))
	e.Expect(len(fetch(c, 1, 500*time.Millisecond)) == 0, "no redelivery")

	e.Step("No ack at all: redelivery follows the 200ms/400ms backoff, 3 attempts at most")
	must(js.Publish(e, "demo.acks.poison", []byte("poison")))
	start = time.Now()
	for i := 1; i <= 3; i++ {
		e.Say("delivery #%d at +%v", must(recv().Metadata()).NumDelivered, time.Since(start).Round(10*time.Millisecond))
	}
	adv := next(advisories)
	e.Say("advisory: %s", adv.Data)
	e.Expect(strings.Contains(string(adv.Data), `"deliveries":3`), "the server gave up and published an advisory (hook for a dead-letter queue)")
}

func push(e *Env) {
	nc, js := e.JetStream()
	s := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_PUSH", Subjects: []string{"demo.push.in"}})
	pubN(e, js, "demo.push.in", 3)

	e.Step("Create a push consumer that delivers to demo.push.out")
	got := make(chan jetstream.Msg, 10)
	c := must(s.CreateOrUpdatePushConsumer(e, jetstream.ConsumerConfig{
		Durable: "pusher", DeliverSubject: "demo.push.out", AckPolicy: jetstream.AckExplicitPolicy,
		FlowControl: true, IdleHeartbeat: time.Second,
	}))
	cc := must(c.Consume(func(m jetstream.Msg) { _ = m.Ack(); got <- m }))
	defer cc.Stop()
	for range 3 {
		select {
		case m := <-got:
			e.Say("pushed %q", m.Data())
		case <-time.After(3 * time.Second):
			check(errors.New("push delivery timed out"))
		}
	}
	check(nc.Flush())
	e.Expect(true, "backlog delivered without the client asking for batches")
	e.Say("Prefer pull consumers for new code: they give you flow control and scale out easily.")
}

func priority(e *Env) {
	_, js := e.JetStream()
	s := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_PRIORITY", Subjects: []string{"demo.priority"}})
	group := jetstream.FetchPriorityGroup("g")

	e.Step("Overflow: a standby worker only helps once 5 or more messages are waiting")
	o := must(s.CreateOrUpdateConsumer(e, jetstream.ConsumerConfig{
		Durable: "overflow", AckPolicy: jetstream.AckExplicitPolicy,
		PriorityPolicy: jetstream.PriorityPolicyOverflow, PriorityGroups: []string{"g"},
	}))
	pubN(e, js, "demo.priority", 3)
	e.Expect(len(fetch(o, 1, 300*time.Millisecond, group, jetstream.FetchMinPending(5))) == 0, "3 waiting: standby gets nothing")
	pubN(e, js, "demo.priority", 3)
	e.Expect(len(fetch(o, 1, 2*time.Second, group, jetstream.FetchMinPending(5))) == 1, "6 waiting: standby is allowed to help")

	e.Step("Pinned: one client gets everything, another takes over when it leaves")
	must(s.CreateOrUpdateConsumer(e, jetstream.ConsumerConfig{
		Durable: "pinned", AckPolicy: jetstream.AckExplicitPolicy,
		PriorityPolicy: jetstream.PriorityPolicyPinned, PriorityGroups: []string{"g"}, PinnedTTL: time.Second,
	}))
	hits := make(chan string, 100)
	start := func(who string) jetstream.ConsumeContext {
		// Each client needs its own consumer handle: the pin id lives there.
		c := must(js.Consumer(e, "DEMO_PRIORITY", "pinned"))
		return must(c.Consume(func(m jetstream.Msg) { _ = m.Ack(); hits <- who },
			jetstream.PullPriorityGroup("g"), jetstream.PullExpiry(time.Second)))
	}
	collect := func(n int) map[string]int {
		out := map[string]int{}
		for range n {
			select {
			case who := <-hits:
				out[who]++
			case <-time.After(8 * time.Second):
				check(errors.New("timed out waiting for pinned delivery"))
			}
		}
		return out
	}
	first := start("client-1")
	got := collect(6)
	second := start("client-2")
	defer second.Stop()
	pubN(e, js, "demo.priority", 5)
	for k, v := range collect(5) {
		got[k] += v
	}
	e.Expect(got["client-1"] == 11, "client-1 is pinned and received all 11")
	first.Stop()
	<-first.Closed() // otherwise it may still be sent a message, and drop it
	pubN(e, js, "demo.priority", 2)
	got = collect(2)
	e.Expect(got["client-2"] == 2, "after client-1 stopped, client-2 took over")
}

func replay(e *Env) {
	_, js := e.JetStream()
	s := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_REPLAY", Subjects: []string{"demo.replay.*"}})
	read := func(cfg jetstream.ConsumerConfig, n int) ([]string, time.Duration) {
		cfg.AckPolicy = jetstream.AckNonePolicy // just looking
		c := must(s.CreateConsumer(e, cfg))
		var out []string
		start := time.Now()
		for _, m := range fetch(c, n, 3*time.Second) {
			out = append(out, string(m.Data()))
		}
		took := time.Since(start)
		e.Expect(must(c.Info(e)).NumPending == 0, "%v, and nothing after that", out)
		return out, took
	}
	want := func(got []string, expected string) {
		if s := strings.Join(got, " "); s != expected {
			check(errors.New("got " + s + ", expected " + expected))
		}
	}

	e.Step("Record two rounds of temperatures, 500ms apart")
	for _, round := range []string{"1", "2"} {
		for _, room := range []string{"attic", "cellar", "hall"} {
			must(js.Publish(e, "demo.replay."+room, []byte(room+round)))
		}
		if round == "1" {
			time.Sleep(500 * time.Millisecond)
		}
	}

	e.Step("Start at a point in time")
	since := must(s.GetMsg(e, 4)).Time
	got, _ := read(jetstream.ConsumerConfig{DeliverPolicy: jetstream.DeliverByStartTimePolicy, OptStartTime: &since}, 3)
	want(got, "attic2 cellar2 hall2")

	e.Step("Last per subject: the current value of every room")
	got, _ = read(jetstream.ConsumerConfig{DeliverPolicy: jetstream.DeliverLastPerSubjectPolicy, FilterSubject: "demo.replay.*"}, 3)
	want(got, "attic2 cellar2 hall2")

	e.Step("Several filters on one consumer")
	got, _ = read(jetstream.ConsumerConfig{FilterSubjects: []string{"demo.replay.attic", "demo.replay.hall"}}, 4)
	want(got, "attic1 hall1 attic2 hall2")

	e.Step("Instant replay, then replay at the original speed")
	_, fast := read(jetstream.ConsumerConfig{}, 6)
	_, slow := read(jetstream.ConsumerConfig{ReplayPolicy: jetstream.ReplayOriginalPolicy}, 6)
	e.Expect(slow >= 400*time.Millisecond, "instant took %v, original speed %v", fast.Round(time.Millisecond), slow.Round(time.Millisecond))

	e.Step("Headers only: decide without downloading the payload")
	c := must(s.CreateConsumer(e, jetstream.ConsumerConfig{HeadersOnly: true, AckPolicy: jetstream.AckNonePolicy}))
	m := must(c.Next(jetstream.FetchMaxWait(2 * time.Second)))
	e.Expect(len(m.Data()) == 0 && m.Headers().Get("Nats-Msg-Size") == "6", "no data, but we know that it has %s bytes", m.Headers().Get("Nats-Msg-Size"))

	e.Step("Only new messages")
	c = must(s.CreateConsumer(e, jetstream.ConsumerConfig{DeliverPolicy: jetstream.DeliverNewPolicy, AckPolicy: jetstream.AckNonePolicy}))
	must(js.Publish(e, "demo.replay.hall", []byte("hall3")))
	m = must(c.Next(jetstream.FetchMaxWait(2 * time.Second)))
	e.Expect(string(m.Data()) == "hall3", "the first message is %s", m.Data())
}
