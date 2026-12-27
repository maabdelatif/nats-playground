package demo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func workers(e *Env) {
	_, js := e.JetStream()
	s := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_WORKERS", Subjects: []string{"demo.workers.*"}, Retention: jetstream.WorkQueuePolicy})
	e.Step("One durable consumer: 2s to ack, at most 4 unacked jobs in total")
	c := must(s.CreateOrUpdateConsumer(e, jetstream.ConsumerConfig{
		Durable: "pool", AckPolicy: jetstream.AckExplicitPolicy, AckWait: 2 * time.Second, MaxAckPending: 4,
	}))

	e.Step("Three workers share it")
	pubN(e, js, "demo.workers.job", 30)
	done := make(chan string, 30)
	var pool []jetstream.ConsumeContext
	for _, name := range []string{"w1", "w2", "w3"} {
		// Every worker opens the same consumer by name; the server divides the
		// work. Asking for 1 message at a time keeps slow workers from hoarding.
		handle := must(js.Consumer(e, "DEMO_WORKERS", "pool"))
		pool = append(pool, must(handle.Consume(func(m jetstream.Msg) {
			time.Sleep(10 * time.Millisecond) // the work
			if m.DoubleAck(e) == nil {
				done <- name
			}
		}, jetstream.PullMaxMessages(1))))
	}
	share := map[string]int{}
	for range 30 {
		select {
		case w := <-done:
			share[w]++
		case <-time.After(10 * time.Second):
			check(errors.New("the workers stopped making progress"))
		}
	}
	for _, w := range pool {
		w.Stop()
		<-w.Closed()
	}
	e.Expect(len(share) == 3 && must(s.Info(e)).State.Msgs == 0, "30 jobs done once each, shared as %v", share)

	e.Step("A worker takes 2 jobs and crashes")
	crash, crashJS := e.JetStream()
	pubN(e, js, "demo.workers.job", 2)
	fetch(must(crashJS.Consumer(e, "DEMO_WORKERS", "pool")), 2, 2*time.Second)
	crash.Close()
	start := time.Now()
	for range 2 {
		m := must(c.Next(jetstream.FetchMaxWait(6 * time.Second)))
		e.Expect(must(m.Metadata()).NumDelivered == 2, "%s was redelivered to another worker after %v", m.Data(), time.Since(start).Round(100*time.Millisecond))
		check(m.DoubleAck(e))
	}

	e.Step("Backpressure: 10 jobs are waiting, but nobody acks")
	pubN(e, js, "demo.workers.job", 10)
	held := fetch(c, 10, 300*time.Millisecond)
	e.Expect(len(held) == 4, "only MaxAckPending=%d jobs are handed out", len(held))
	check(held[0].DoubleAck(e))
	more := fetch(c, 1, time.Second)
	e.Expect(len(more) == 1, "one ack makes room for one more")
	for _, m := range append(held[1:], more...) {
		check(m.DoubleAck(e))
	}
	check(s.Purge(e))

	e.Step("A job that takes 3s, longer than the 2s ack wait")
	must(js.Publish(e, "demo.workers.job", []byte("video")))
	m := must(c.Next(jetstream.FetchMaxWait(2 * time.Second)))
	for range 6 {
		time.Sleep(500 * time.Millisecond)
		check(m.InProgress()) // "still on it": restarts the ack timer
	}
	e.Expect(len(fetch(c, 1, 200*time.Millisecond)) == 0, "InProgress heartbeats kept it from being redelivered")
	check(m.DoubleAck(e))
	e.Expect(must(s.Info(e)).State.Msgs == 0, "acked after 3s, the queue is empty")
}

func deadLetters(e *Env) {
	_, js := e.JetStream()
	e.Step("Three streams: the jobs, the server's 'gave up' events, and the dead letters")
	jobs := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_DLQ_JOBS", Subjects: []string{"demo.dlq.jobs.*"}})
	// Advisories are plain messages: without a stream they are lost while the
	// dead-letter handler is down.
	events := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_DLQ_EVENTS", Retention: jetstream.WorkQueuePolicy,
		Subjects: []string{"$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.DEMO_DLQ_JOBS.*"}})
	dead := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_DLQ_DEAD", Retention: jetstream.WorkQueuePolicy, Subjects: []string{"demo.dlq.dead.*"}})

	e.Step("A worker with a bug: it cannot parse amounts with a comma")
	c := must(jobs.CreateOrUpdateConsumer(e, jetstream.ConsumerConfig{
		Durable: "billing", AckPolicy: jetstream.AckExplicitPolicy, MaxDeliver: 3, AckWait: 5 * time.Second,
	}))
	type result struct {
		data string
		ok   bool
	}
	results := make(chan result, 20)
	work := func(accept string) jetstream.ConsumeContext {
		return must(c.Consume(func(m jetstream.Msg) {
			ok := string(m.Data()) != "12,50" || accept == "commas"
			if ok {
				_ = m.Ack()
			} else {
				_ = m.NakWithDelay(100 * time.Millisecond)
			}
			results <- result{string(m.Data()), ok}
		}))
	}
	wait := func(data string, ok bool) {
		for {
			select {
			case r := <-results:
				e.Say("worker: %-6s ok=%v", r.data, r.ok)
				if r == (result{data, ok}) {
					return
				}
			case <-time.After(5 * time.Second):
				check(fmt.Errorf("the worker never reported %s ok=%v", data, ok))
			}
		}
	}
	w := work("points only")
	must(js.Publish(e, "demo.dlq.jobs.ann", []byte("12,50")))
	must(js.Publish(e, "demo.dlq.jobs.bob", []byte("9.99")))
	for range 3 {
		wait("12,50", false)
	}

	e.Step("The server gives up after 3 deliveries and says so")
	ec := must(events.CreateOrUpdateConsumer(e, jetstream.ConsumerConfig{Durable: "dlq-handler", AckPolicy: jetstream.AckExplicitPolicy}))
	event := must(ec.Next(jetstream.FetchMaxWait(5 * time.Second)))
	var adv struct {
		Stream     string `json:"stream"`
		Consumer   string `json:"consumer"`
		StreamSeq  uint64 `json:"stream_seq"`
		Deliveries int    `json:"deliveries"`
	}
	check(json.Unmarshal(event.Data(), &adv))
	e.Expect(adv.StreamSeq == 1 && adv.Deliveries == 3, "advisory: %s/%s failed on seq %d after %d deliveries", adv.Stream, adv.Consumer, adv.StreamSeq, adv.Deliveries)

	e.Step("Copy the original to the dead-letter stream, with context, then ack the event")
	orig := must(jobs.GetMsg(e, adv.StreamSeq)) // the advisory has no payload
	letter := nats.NewMsg("demo.dlq.dead." + adv.Consumer)
	letter.Data = orig.Data
	letter.Header.Set("Dlq-Subject", orig.Subject)
	letter.Header.Set("Dlq-Deliveries", fmt.Sprint(adv.Deliveries))
	// If we crash before the ack below, the event comes back. The id keeps the
	// second attempt from storing the letter twice.
	id := fmt.Sprintf("%s-%s-%d", adv.Stream, adv.Consumer, adv.StreamSeq)
	must(js.PublishMsg(e, letter, jetstream.WithMsgID(id)))
	check(event.DoubleAck(e))
	e.Expect(must(dead.Info(e)).State.Msgs == 1 && must(c.Info(e)).NumPending == 0,
		"1 dead letter to look at, and the healthy jobs were never blocked")

	e.Step("Deploy the fix, then replay the dead letter to its original subject")
	w.Stop()
	<-w.Closed()
	w = work("commas")
	defer w.Stop()
	dc := must(dead.CreateOrUpdateConsumer(e, jetstream.ConsumerConfig{Durable: "replay", AckPolicy: jetstream.AckExplicitPolicy}))
	m := must(dc.Next(jetstream.FetchMaxWait(2 * time.Second)))
	must(js.Publish(e, m.Headers().Get("Dlq-Subject"), m.Data(), jetstream.WithMsgID("replay-"+id)))
	check(m.DoubleAck(e))
	wait("12,50", true)
	e.Expect(must(dead.Info(e)).State.Msgs == 0, "processed, and the dead-letter stream is empty again")
}

func exactlyOnce(e *Env) {
	_, js := e.JetStream()
	s := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_ONCE", Subjects: []string{"demo.once.deposits"}, Duplicates: 2 * time.Second})
	_ = js.DeleteKeyValue(e, "DEMO_ONCE_ACCOUNTS")
	accounts := must(js.CreateKeyValue(e, jetstream.KeyValueConfig{Bucket: "DEMO_ONCE_ACCOUNTS"}))
	e.Defer(func() { _ = js.DeleteKeyValue(context.Background(), "DEMO_ONCE_ACCOUNTS") })
	deposit := func() *jetstream.PubAck {
		return must(js.Publish(e, "demo.once.deposits", []byte("100"), jetstream.WithMsgID("deposit-1")))
	}

	e.Step("Publishing: the ack got lost, so the client sends the deposit again")
	first := deposit()
	e.Expect(deposit().Duplicate && must(s.Info(e)).State.Msgs == 1, "same message id: stored once, at seq %d", first.Sequence)

	// The new balance and the sequence that produced it are one KV value, so
	// they can never disagree, wherever the process dies.
	type account struct {
		Balance int    `json:"balance"`
		LastSeq uint64 `json:"last_seq"`
	}
	load := func(key string) (a account, rev uint64) {
		v, err := accounts.Get(e, key)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return a, 0
		}
		check(err)
		check(json.Unmarshal(v.Value(), &a))
		return a, v.Revision()
	}
	apply := func(key string, m jetstream.Msg, idempotent bool) {
		seq := must(m.Metadata()).Sequence.Stream
		a, rev := load(key)
		if idempotent && seq <= a.LastSeq {
			e.Say("%s: seq %d was already applied, skipping", key, seq)
			return
		}
		a.Balance, a.LastSeq = a.Balance+100, seq
		must(accounts.Update(e, key, must(json.Marshal(a)), rev)) // fails if someone else wrote
		e.Say("%s: applied seq %d", key, seq)
	}

	e.Step("Processing: two handlers apply the deposit, then crash before the ack")
	for _, key := range []string{"naive", "idempotent"} {
		c := must(s.CreateOrUpdateConsumer(e, jetstream.ConsumerConfig{Durable: key, AckPolicy: jetstream.AckExplicitPolicy, AckWait: 500 * time.Millisecond}))
		apply(key, must(c.Next(jetstream.FetchMaxWait(3*time.Second))), key == "idempotent")
		// crash: no ack, so the server delivers it again
		again := must(c.Next(jetstream.FetchMaxWait(3 * time.Second)))
		apply(key, again, key == "idempotent")

		// Ack only sends; DoubleAck waits until the server has recorded it.
		check(again.DoubleAck(e))
		e.Expect(must(c.Info(e)).AckFloor.Stream == first.Sequence, "%s: DoubleAck confirmed, it will not come back", key)
	}
	naive, _ := load("naive")
	idem, _ := load("idempotent")
	e.Expect(naive.Balance == 200, "the naive handler booked the deposit twice: %d", naive.Balance)
	e.Expect(idem.Balance == 100, "the idempotent handler booked it once: %d", idem.Balance)

	e.Step("The limit: a retry after the 2s duplicate window")
	e.Expect(waitFor(10*time.Second, func() bool { return !deposit().Duplicate }), "the id is forgotten and the deposit is stored again, under a new sequence")
	e.Say("Make the window longer than your longest retry, or compare a business id in the handler.")
}

func eventSource(e *Env) {
	_, js := e.JetStream()
	s := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_EVENTS", Subjects: []string{"demo.events.account.*"}, AllowRollup: true, DenyDelete: true})
	type event struct {
		Type   string `json:"type"`
		Amount int    `json:"amount"`
	}
	const ann, bob = "demo.events.account.ann", "demo.events.account.bob"

	// load replays one account's events and returns its balance, the sequence
	// of its last event, and how many events it had to read.
	load := func(subject string) (balance int, last uint64, read int) {
		c := must(s.OrderedConsumer(e, jetstream.OrderedConsumerConfig{FilterSubjects: []string{subject}}))
		it := must(c.Messages())
		defer it.Stop()
		for {
			m := must(it.Next(jetstream.NextMaxWait(3 * time.Second)))
			var ev event
			check(json.Unmarshal(m.Data(), &ev))
			switch ev.Type {
			case "snapshot":
				balance = ev.Amount
			case "deposited":
				balance += ev.Amount
			case "withdrawn":
				balance -= ev.Amount
			}
			read++
			md := must(m.Metadata())
			if last = md.Sequence.Stream; md.NumPending == 0 {
				return balance, last, read
			}
		}
	}
	// add appends an event, provided the account's last event is still last.
	add := func(subject string, last uint64, ev event) (uint64, error) {
		ack, err := js.Publish(e, subject, must(json.Marshal(ev)), jetstream.WithExpectLastSequencePerSubject(last))
		if err != nil {
			return 0, err
		}
		return ack.Sequence, nil
	}

	e.Step("Append events for two accounts; the stream is the only storage")
	seq := must(add(ann, 0, event{"deposited", 100})) // 0: must not exist yet
	must(add(bob, 0, event{"deposited", 7}))
	seq = must(add(ann, seq, event{"withdrawn", 30}))
	must(add(ann, seq, event{"deposited", 5}))
	balance, last, read := load(ann)
	e.Expect(balance == 75 && read == 3, "replaying ann's %d events gives a balance of %d", read, balance)

	e.Step("Two clients see 75 and both try to withdraw 50")
	_, err := add(ann, last, event{"withdrawn", 50})
	check(err)
	_, err = add(ann, last, event{"withdrawn", 50})
	var api *jetstream.APIError
	e.Expect(errors.As(err, &api) && api.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence, "the second one is rejected: %v", err)
	balance, last, _ = load(ann)
	e.Expect(balance == 25, "it reloads, sees %d, and must decide again: not enough money", balance)

	e.Step("Activity on another account is not a conflict")
	_, bobLast, _ := load(bob)
	must(add(bob, bobLast, event{"deposited", 1}))
	e.Expect(true, "the check is per subject, so accounts do not block each other")

	e.Step("Snapshot: a rollup message replaces ann's history")
	snap := nats.NewMsg(ann)
	snap.Data = must(json.Marshal(event{"snapshot", balance}))
	snap.Header.Set(jetstream.MsgRollup, "sub") // drop older messages of this subject
	must(js.PublishMsg(e, snap, jetstream.WithExpectLastSequencePerSubject(last)))
	balance, last, read = load(ann)
	e.Expect(balance == 25 && read == 1, "still %d, now from %d event", balance, read)
	must(add(ann, last, event{"deposited", 10}))
	balance, _, read = load(ann)
	bobBalance, _, bobRead := load(bob)
	e.Expect(balance == 35 && read == 2 && bobBalance == 8 && bobRead == 2, "new events continue from the snapshot; bob's history is untouched")
}

func partition(e *Env) {
	_, js := e.JetStream()
	e.Step("The problem: one consumer, two workers, two updates of one customer")
	plain := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_UNPARTITIONED", Subjects: []string{"demo.unpart.*"}})
	pubN(e, js, "demo.unpart.ann", 2)
	c := must(plain.CreateOrUpdateConsumer(e, jetstream.ConsumerConfig{Durable: "pool", AckPolicy: jetstream.AckExplicitPolicy}))
	one := fetch(c, 1, 2*time.Second)[0]
	two := fetch(c, 1, 2*time.Second)[0]
	check(two.DoubleAck(e)) // the second worker is faster
	check(one.DoubleAck(e))
	e.Expect(string(one.Data()) == "msg-1", "both were in flight at once, and %s was finished before %s", two.Data(), one.Data())

	e.Step("Partitioned: the stream adds a partition number, derived from the customer")
	const partitions, customers, updates = 3, 9, 5
	s := e.Stream(js, jetstream.StreamConfig{
		Name: "DEMO_PARTITIONED", Subjects: []string{"demo.part.*"},
		SubjectTransform: &jetstream.SubjectTransformConfig{
			Source: "demo.part.*", Destination: fmt.Sprintf("demo.part.{{partition(%d,1)}}.{{wildcard(1)}}", partitions),
		},
	})
	for u := 1; u <= updates; u++ {
		for n := range customers {
			must(js.Publish(e, fmt.Sprintf("demo.part.customer%d", n), fmt.Append(nil, u)))
		}
	}
	m := must(s.GetMsg(e, 1))
	e.Say("published as demo.part.customer0, stored as %s", m.Subject)

	e.Step("One consumer per partition, one message in flight each, two workers each")
	type update struct {
		partition int
		customer  string
		n         int
	}
	done := make(chan update, customers*updates)
	for p := range partitions {
		name := fmt.Sprintf("partition-%d", p)
		must(s.CreateOrUpdateConsumer(e, jetstream.ConsumerConfig{
			Durable: name, FilterSubject: fmt.Sprintf("demo.part.%d.*", p),
			AckPolicy: jetstream.AckExplicitPolicy, MaxAckPending: 1,
		}))
		for range 2 { // the second is a hot standby
			handle := must(js.Consumer(e, "DEMO_PARTITIONED", name))
			cc := must(handle.Consume(func(m jetstream.Msg) {
				u := update{partition: p, customer: m.Subject()}
				_, _ = fmt.Sscan(string(m.Data()), &u.n)
				time.Sleep(time.Duration(u.n) * time.Millisecond) // the work
				done <- u                                         // before the ack, which releases the next message
				_ = m.Ack()
			}, jetstream.PullMaxMessages(1)))
			defer cc.Stop()
		}
	}
	last, perPartition, inOrder := map[string]int{}, map[int]int{}, true
	for range customers * updates {
		select {
		case u := <-done:
			inOrder = inOrder && u.n == last[u.customer]+1
			last[u.customer] = u.n
			perPartition[u.partition]++
		case <-time.After(10 * time.Second):
			check(errors.New("the partition workers stopped making progress"))
		}
	}
	e.Expect(inOrder && len(last) == customers, "all %d customers had their updates processed in order", customers)
	e.Expect(len(perPartition) > 1, "while %d partitions worked in parallel: messages per partition %v", len(perPartition), perPartition)
}

// orders combines the building blocks of the other demos into one pipeline.
func orders(e *Env) {
	_, js := e.JetStream()
	e.Step("Set up: a work queue that can also schedule, a dead-letter stream, a status bucket")
	queue := e.Stream(js, jetstream.StreamConfig{
		Name: "DEMO_SHOP", Subjects: []string{"demo.shop.work.*.*", "demo.shop.timer.*"},
		Retention: jetstream.WorkQueuePolicy, AllowMsgSchedules: true, AllowMsgTTL: true,
	})
	dead := e.Stream(js, jetstream.StreamConfig{Name: "DEMO_SHOP_DEAD", Subjects: []string{"demo.shop.dead.*"}})
	_ = js.DeleteKeyValue(e, "DEMO_SHOP_STATUS")
	status := must(js.CreateKeyValue(e, jetstream.KeyValueConfig{Bucket: "DEMO_SHOP_STATUS", History: 10}))
	e.Defer(func() { _ = js.DeleteKeyValue(context.Background(), "DEMO_SHOP_STATUS") })

	shop := &shop{e: e, js: js, status: status}
	c := must(queue.CreateOrUpdateConsumer(e, jetstream.ConsumerConfig{
		Durable: "fulfilment", FilterSubject: "demo.shop.work.*.*",
		AckPolicy: jetstream.AckExplicitPolicy, AckWait: 5 * time.Second, MaxAckPending: 10,
	}))
	for range 2 {
		cc := must(c.Consume(shop.work, jetstream.PullMaxMessages(1)))
		defer cc.Stop()
	}
	reaches := func(id, want string) {
		var got string
		ok := waitFor(10*time.Second, func() bool {
			v, err := status.Get(e, id)
			if err == nil {
				got = string(v.Value())
			}
			return got == want
		})
		e.Expect(ok, "order %s is %q", id, want)
	}
	place := func(id, payment string) *jetstream.PubAck {
		return must(js.Publish(e, "demo.shop.work.placed."+id, []byte(payment), jetstream.WithMsgID("placed-"+id)))
	}

	e.Step("Order 1 pays by card; the shop's website submits it twice")
	place("1", "card")
	e.Expect(place("1", "card").Duplicate, "the second submit is dropped")
	reaches("1", "paid")

	e.Step("Order 2 hits a payment provider that is briefly down")
	place("2", "flaky-card")
	reaches("2", "paid")

	e.Step("Order 3 has a payment method that does not exist")
	place("3", "seashells")
	reaches("3", "rejected")
	letter := must(dead.GetLastMsgForSubject(e, "demo.shop.dead.3"))
	e.Expect(letter.Header.Get("Reason") != "", "it is in the dead-letter stream: %s", letter.Header.Get("Reason"))

	e.Step("Orders 4 and 5 pay by invoice; each gets a reminder timer of 2s")
	place("4", "invoice")
	place("5", "invoice")
	reaches("4", "awaiting payment")
	reaches("5", "awaiting payment")

	e.Step("Only order 5 is paid in time")
	must(js.Publish(e, "demo.shop.work.settled.5", nil, jetstream.WithMsgID("settled-5")))
	reaches("5", "paid")
	reaches("4", "reminded")

	e.Step("Afterwards")
	e.Expect(waitFor(10*time.Second, func() bool { return must(queue.Info(e)).State.Msgs == 0 }), "the work queue is empty: no job or timer is left")
	reaches("5", "paid")
	var trail []string
	for _, v := range must(status.History(e, "4")) {
		trail = append(trail, string(v.Value()))
	}
	e.Expect(len(trail) == 2, "the bucket remembers how order 4 got here: %q", trail)
}

// shop handles the messages of the orders demo.
type shop struct {
	e      *Env
	js     jetstream.JetStream
	status jetstream.KeyValue
}

// errRejected marks failures that no retry can fix.
var errRejected = errors.New("rejected")

// work runs in callbacks, so it reports errors to the server instead of
// calling check: retry later, or never.
func (s *shop) work(m jetstream.Msg) {
	event, id := subjectToken(m.Subject(), 3), subjectToken(m.Subject(), 4)
	err := s.handle(m, event, id)
	switch {
	case err == nil:
		s.e.Say("worker: %s %s done", event, id)
		_ = m.Ack()
	case errors.Is(err, errRejected):
		s.e.Say("worker: %s %s: %v", event, id, err)
		if s.reject(m, id, err) != nil {
			_ = m.NakWithDelay(200 * time.Millisecond) // could not store it: keep the job
			return
		}
		_ = m.TermWithReason(err.Error())
	default:
		s.e.Say("worker: %s %s: %v, retrying", event, id, err)
		_ = m.NakWithDelay(200 * time.Millisecond)
	}
}

// handle may run more than once for the same message, so every branch is safe
// to repeat.
func (s *shop) handle(m jetstream.Msg, event, id string) error {
	switch event {
	case "placed":
		md, err := m.Metadata()
		if err != nil {
			return err
		}
		switch payment := string(m.Data()); {
		case payment == "card", payment == "flaky-card" && md.NumDelivered > 1:
			_, err := s.status.PutString(s.e, id, "paid")
			return err
		case payment == "flaky-card":
			return errors.New("payment provider unavailable")
		case payment == "invoice":
			return s.invoice(id)
		default:
			return fmt.Errorf("%w: unknown payment method %q", errRejected, payment)
		}
	case "settled":
		_, err := s.status.PutString(s.e, id, "paid")
		return err
	case "reminder":
		v, err := s.status.Get(s.e, id)
		if err != nil {
			return err
		}
		if string(v.Value()) != "awaiting payment" {
			return nil // paid in the meantime
		}
		// Compare-and-set: if the payment arrives right now, this fails, the
		// message is retried, and the retry sees "paid".
		_, err = s.status.Update(s.e, id, []byte("reminded"), v.Revision())
		return err
	}
	return fmt.Errorf("%w: unknown event %q", errRejected, event)
}

func (s *shop) invoice(id string) error {
	// Timer first: a crash in between leaves a harmless extra timer. The other
	// way round, the order could wait forever without a reminder.
	_, err := s.js.Publish(s.e, "demo.shop.timer."+id, nil,
		jetstream.WithScheduleAt(time.Now().Add(2*time.Second)),
		jetstream.WithScheduleTarget("demo.shop.work.reminder."+id))
	if err != nil {
		return err
	}
	_, err = s.status.Create(s.e, id, []byte("awaiting payment"))
	if errors.Is(err, jetstream.ErrKeyExists) {
		return nil // a redelivery: never overwrite a later status
	}
	return err
}

func (s *shop) reject(m jetstream.Msg, id string, reason error) error {
	letter := nats.NewMsg("demo.shop.dead." + id)
	letter.Data = m.Data()
	letter.Header.Set("Reason", reason.Error())
	if _, err := s.js.PublishMsg(s.e, letter, jetstream.WithMsgID("dead-"+id)); err != nil {
		return err
	}
	_, err := s.status.PutString(s.e, id, "rejected")
	return err
}

// subjectToken returns the i-th token of a subject, counting from 0.
func subjectToken(subject string, i int) string {
	if t := strings.Split(subject, "."); i < len(t) {
		return t[i]
	}
	return ""
}
