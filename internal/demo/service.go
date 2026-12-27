package demo

import (
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go/micro"
)

var serviceDemos = []Demo{
	{Group: "Services", Name: "service", Summary: "Services framework: endpoints, load balancing, discovery, stats.", Run: service},
}

func service(e *Env) {
	nc := e.Connect()

	e.Step("Run 2 instances of a 'demo-calc' service")
	sum := micro.HandlerFunc(func(r micro.Request) {
		total := 0
		for _, f := range strings.Fields(string(r.Data())) {
			n, err := strconv.Atoi(f)
			if err != nil {
				_ = r.Error("400", "not a number: "+f, nil)
				return
			}
			total += n
		}
		_ = r.Respond([]byte(strconv.Itoa(total)))
	})
	for range 2 {
		s := must(micro.AddService(nc, micro.Config{Name: "demo-calc", Version: "1.0.0", Description: "adds numbers"}))
		e.Defer(func() { _ = s.Stop() })
		check(s.AddGroup("demo.calc").AddEndpoint("sum", sum))
	}

	e.Step("Call demo.calc.sum like any other request")
	r := must(nc.Request("demo.calc.sum", []byte("1 2 3"), time.Second))
	e.Expect(string(r.Data) == "6", "1 2 3 → %s", r.Data)
	r = must(nc.Request("demo.calc.sum", []byte("1 x"), time.Second))
	e.Expect(r.Header.Get(micro.ErrorCodeHeader) == "400", "errors travel in headers: %s %s",
		r.Header.Get(micro.ErrorCodeHeader), r.Header.Get(micro.ErrorHeader))
	for range 98 {
		must(nc.Request("demo.calc.sum", []byte("1"), time.Second))
	}

	e.Step("Discover instances and read their stats over $SRV.STATS.demo-calc")
	inbox := nc.NewRespInbox()
	sub := must(nc.SubscribeSync(inbox))
	check(nc.PublishRequest("$SRV.STATS.demo-calc", inbox, nil))
	requests, errs := 0, 0
	for range 2 {
		var st micro.Stats
		check(json.Unmarshal(next(sub).Data, &st))
		ep := st.Endpoints[0]
		e.Say("instance %s: %d requests, %d errors, avg %v", st.ID, ep.NumRequests, ep.NumErrors, ep.AverageProcessingTime)
		requests += ep.NumRequests
		errs += ep.NumErrors
	}
	e.Expect(requests == 100 && errs == 1, "both instances shared the %d requests", requests)
}
