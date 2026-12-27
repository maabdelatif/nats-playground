package demo

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
)

var coreDemos = []Demo{
	{Group: "Core NATS", Name: "pubsub", Summary: "Publish/subscribe: fire-and-forget fan-out to every subscriber.", Run: pubsub},
	{Group: "Core NATS", Name: "wildcards", Summary: "Subject hierarchies: * matches one token, > matches the rest.", Run: wildcards},
	{Group: "Core NATS", Name: "queue", Summary: "Queue groups: each message goes to one member of the group.", Run: queueGroups},
	{Group: "Core NATS", Name: "request", Summary: "Request/reply, fast failure without responders, and scatter-gather.", Run: requestReply},
	{Group: "Core NATS", Name: "headers", Summary: "Message headers: metadata next to the payload.", Run: headers},
	{Group: "Core NATS", Name: "mapping", Summary: "Server-side subject mapping: rename, canary split, partitioning.", Run: mapping},
	{Group: "Core NATS", Name: "resilience", Summary: "Reconnect with buffering, graceful drain, slow consumers.", OwnServer: true, Run: resilience},
}

func pubsub(e *Env) {
	nc := e.Connect()

	e.Step("Publish before anyone is listening")
	check(nc.Publish("demo.pubsub", []byte("lost")))

	e.Step("Subscribe twice, then publish once")
	a, b := must(nc.SubscribeSync("demo.pubsub")), must(nc.SubscribeSync("demo.pubsub"))
	check(nc.Publish("demo.pubsub", []byte("hello")))
	ma, mb := next(a), next(b)
	e.Say("subscriber A got %q, subscriber B got %q", ma.Data, mb.Data)
	e.Expect(string(ma.Data) == "hello" && string(mb.Data) == "hello", "every subscriber gets a copy")
	e.Expect(silent(a), "the earlier message is gone: core NATS is at-most-once (JetStream adds storage)")

	e.Step("Auto-unsubscribe after 2 messages")
	c := must(nc.SubscribeSync("demo.pubsub"))
	check(c.AutoUnsubscribe(2))
	for i := range 5 {
		check(nc.Publish("demo.pubsub", fmt.Appendf(nil, "%d", i)))
	}
	next(c)
	next(c)
	_, err := c.NextMsg(200 * time.Millisecond)
	e.Expect(errors.Is(err, nats.ErrMaxMessages), "third read fails: %v", err)
}

func wildcards(e *Env) {
	nc := e.Connect()
	patterns := []string{"demo.wild.eu.temp", "demo.wild.*.temp", "demo.wild.>"}
	subjects := []string{"demo.wild.eu.temp", "demo.wild.us.temp", "demo.wild.us.wind.speed"}

	e.Step("Subscribe to %v", patterns)
	subs := make([]*nats.Subscription, len(patterns))
	for i, p := range patterns {
		subs[i] = must(nc.SubscribeSync(p))
	}
	e.Step("Publish one message to each of %v", subjects)
	for _, s := range subjects {
		check(nc.Publish(s, nil))
	}
	check(nc.Flush())
	for i, want := range []int{1, 2, 3} {
		n, _, err := subs[i].Pending()
		check(err)
		e.Expect(n == want, "%-20s matched %d", patterns[i], n)
	}
}

func queueGroups(e *Env) {
	nc := e.Connect()
	const total = 300

	e.Step("Start 3 workers in queue group 'workers' and 1 plain subscriber")
	var counts [3]atomic.Int64
	for i := range counts {
		must(nc.QueueSubscribe("demo.queue", "workers", func(*nats.Msg) { counts[i].Add(1) }))
	}
	var audit atomic.Int64
	must(nc.Subscribe("demo.queue", func(*nats.Msg) { audit.Add(1) }))

	e.Step("Publish %d messages", total)
	for range total {
		check(nc.Publish("demo.queue", nil))
	}
	sum := func() int64 { return counts[0].Load() + counts[1].Load() + counts[2].Load() }
	waitFor(3*time.Second, func() bool { return sum() >= total && audit.Load() >= total })
	e.Say("workers handled %d / %d / %d", counts[0].Load(), counts[1].Load(), counts[2].Load())
	e.Expect(sum() == total, "the group handled each message exactly once between them")
	e.Expect(audit.Load() == total, "the plain subscriber still saw all %d", total)
}

func requestReply(e *Env) {
	nc := e.Connect()

	e.Step("Request with nobody listening")
	start := time.Now()
	_, err := nc.Request("demo.req", nil, 5*time.Second)
	e.Expect(errors.Is(err, nats.ErrNoResponders), "fails in %v instead of waiting 5s: %v", time.Since(start).Round(time.Microsecond), err)

	e.Step("Start a responder and ask it something")
	must(nc.Subscribe("demo.req", func(m *nats.Msg) { _ = m.Respond(append([]byte("hello "), m.Data...)) }))
	r := must(nc.Request("demo.req", []byte("nats"), time.Second))
	e.Expect(string(r.Data) == "hello nats", "reply: %q", r.Data)

	e.Step("Scatter-gather: one request, many replies")
	for i := range 3 {
		must(nc.Subscribe("demo.gather", func(m *nats.Msg) { _ = m.Respond(fmt.Appendf(nil, "node-%d", i)) }))
	}
	inbox := nc.NewRespInbox()
	sub := must(nc.SubscribeSync(inbox))
	check(nc.PublishRequest("demo.gather", inbox, nil))
	seen := map[string]bool{}
	for range 3 {
		seen[string(next(sub).Data)] = true
	}
	e.Expect(len(seen) == 3, "collected replies from %d responders", len(seen))
}

func headers(e *Env) {
	nc := e.Connect()
	sub := must(nc.SubscribeSync("demo.headers"))

	e.Step("Publish with a single and a multi-value header")
	m := nats.NewMsg("demo.headers")
	m.Data = []byte("payload")
	m.Header.Set("Trace-Id", "abc123")
	m.Header.Add("Tag", "red")
	m.Header.Add("Tag", "blue")
	check(nc.PublishMsg(m))
	got := next(sub)
	e.Say("Trace-Id=%s Tag=%v", got.Header.Get("Trace-Id"), got.Header.Values("Tag"))
	e.Expect(got.Header.Get("Trace-Id") == "abc123" && len(got.Header.Values("Tag")) == 2, "headers arrived with the message")
}

func mapping(e *Env) {
	nc := e.Connect()
	e.Say("The rules live in the server config (accounts.PLAY.mappings); clients are unaware of them.")

	e.Step("Rename: demo.map.legacy.*.* → demo.map.modern.{2}.{1}")
	modern := must(nc.SubscribeSync("demo.map.modern.>"))
	check(nc.Publish("demo.map.legacy.eu.temp", nil))
	m := next(modern)
	e.Expect(m.Subject == "demo.map.modern.temp.eu", "published to demo.map.legacy.eu.temp, received on %s", m.Subject)

	e.Step("Canary: demo.map.canary → 80%% v1, 20%% v2")
	v1, v2 := must(nc.SubscribeSync("demo.map.v1")), must(nc.SubscribeSync("demo.map.v2"))
	for range 1000 {
		check(nc.Publish("demo.map.canary", nil))
	}
	check(nc.Flush())
	n1, _, _ := v1.Pending()
	n2, _, _ := v2.Pending()
	e.Expect(n1+n2 == 1000 && n1 > n2 && n2 > 0, "1000 messages split into v1=%d v2=%d", n1, n2)

	e.Step("Partition: demo.map.orders.<id> → demo.map.shard.<0-2>.<id>")
	shards := must(nc.SubscribeSync("demo.map.shard.>"))
	first := map[string]string{}
	stable := true
	for range 2 {
		for i := range 6 {
			id := fmt.Sprintf("customer%d", i)
			check(nc.Publish("demo.map.orders."+id, nil))
			s := next(shards).Subject
			if prev, ok := first[id]; ok {
				stable = stable && prev == s
			} else {
				first[id] = s
				e.Say("%s → %s", id, s)
			}
		}
	}
	e.Expect(stable, "the same id always lands on the same shard")
}

func resilience(e *Env) {
	port := freePort()
	conf := fmt.Sprintf("listen: 127.0.0.1:%d", port)
	s := e.Server(conf)

	e.Step("Connect with reconnect handlers, then kill the server")
	reconnected := make(chan struct{}, 1)
	var asyncErr atomic.Value
	nc := e.ConnectTo(s.ClientURL(),
		nats.MaxReconnects(-1), nats.ReconnectWait(100*time.Millisecond), nats.ReconnectJitter(0, 0),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) { e.Say("disconnected: %v", err) }),
		nats.ReconnectHandler(func(c *nats.Conn) { e.Say("reconnected to %s", c.ConnectedUrl()); reconnected <- struct{}{} }),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) { asyncErr.Store(err) }),
	)
	sub := must(nc.SubscribeSync("work"))
	check(nc.Flush())
	s.Shutdown()
	s.WaitForShutdown()
	waitFor(3*time.Second, nc.IsReconnecting)

	e.Step("Publish while disconnected, then restart the server")
	check(nc.Publish("work", []byte("buffered")))
	e.Server(conf)
	select {
	case <-reconnected:
	case <-time.After(5 * time.Second):
		check(errors.New("client did not reconnect"))
	}
	e.Expect(string(next(sub).Data) == "buffered", "the subscription was restored and the buffered message delivered")

	e.Step("Slow consumer: subscription limited to 10 pending messages gets 100")
	slow := must(nc.SubscribeSync("slow"))
	check(slow.SetPendingLimits(10, -1))
	for range 100 {
		check(nc.Publish("slow", nil))
	}
	check(nc.Flush())
	waitFor(time.Second, func() bool { return asyncErr.Load() != nil })
	dropped := must(slow.Dropped())
	e.Expect(dropped == 90, "client dropped %d messages and reported: %v", dropped, asyncErr.Load())

	e.Step("Drain: stop receiving, finish what is in flight, then close")
	var done sync.WaitGroup
	done.Add(1)
	nc2 := e.ConnectTo(fmt.Sprintf("nats://127.0.0.1:%d", port), nats.ClosedHandler(func(*nats.Conn) { done.Done() }))
	var handled atomic.Int64
	must(nc2.Subscribe("jobs", func(*nats.Msg) { time.Sleep(2 * time.Millisecond); handled.Add(1) }))
	for range 50 {
		check(nc2.Publish("jobs", nil))
	}
	check(nc2.Flush())
	check(nc2.Drain())
	done.Wait()
	e.Expect(handled.Load() == 50, "all %d in-flight messages were processed before closing", handled.Load())
}
