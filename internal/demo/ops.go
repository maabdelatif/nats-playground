package demo

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/nats-io/nats.go"
)

var opsDemos = []Demo{
	{Group: "Operations", Name: "monitoring", Summary: "HTTP monitoring endpoints and system-account events.", Run: monitoring},
	{Group: "Operations", Name: "trace", Summary: "Message tracing: ask the servers how a message was routed.", Run: trace},
}

func monitoring(e *Env) {
	get := func(path string, v any) {
		req := must(http.NewRequestWithContext(e, http.MethodGet, e.HTTP+path, nil))
		resp := must(http.DefaultClient.Do(req))
		defer resp.Body.Close()
		check(json.Unmarshal(must(io.ReadAll(resp.Body)), v))
	}
	e.Step("Query %s", e.HTTP)
	var varz struct {
		Version     string `json:"version"`
		Connections int    `json:"connections"`
		InMsgs      int64  `json:"in_msgs"`
	}
	get("/varz", &varz)
	var health struct {
		Status string `json:"status"`
		Error  string `json:"error"`
	}
	// A stream that is being created right now counts as unhealthy for a moment.
	healthy := waitFor(5*time.Second, func() bool { get("/healthz", &health); return health.Status == "ok" })
	e.Say("/varz: version %s, %d connections, %d messages in", varz.Version, varz.Connections, varz.InMsgs)
	e.Expect(healthy, "/healthz: %s %s  (also: /connz /subsz /jsz /accountz /routez /leafz)", health.Status, health.Error)

	e.Step("Watch connection events as the system account user")
	sys := e.Connect(nats.UserInfo("sys", "sys"))
	ev := must(sys.SubscribeSync("$SYS.ACCOUNT.PARTNER.CONNECT"))
	check(sys.Flush())
	e.Connect(nats.UserInfo("partner", "partner"), nats.Name("noisy-neighbour"))
	var event struct {
		Client struct {
			Name    string `json:"name"`
			Account string `json:"acc"`
		} `json:"client"`
	}
	check(json.Unmarshal(next(ev).Data, &event))
	e.Expect(event.Client.Account == "PARTNER", "event: %q connected to account %s", event.Client.Name, event.Client.Account)

	e.Step("Ask the server for its status over NATS itself")
	r := must(sys.Request("$SYS.REQ.SERVER.PING", nil, 2*time.Second))
	e.Expect(json.Valid(r.Data), "got %d bytes of server statistics", len(r.Data))
}

func trace(e *Env) {
	nc := e.Connect()
	e.Step("Publish through a mapped subject with a Nats-Trace-Dest header")
	must(nc.SubscribeSync("demo.map.modern.>"))
	dest := must(nc.SubscribeSync(nc.NewRespInbox()))
	m := nats.NewMsg("demo.map.legacy.eu.trace")
	m.Header.Set("Nats-Trace-Dest", dest.Subject)
	m.Header.Set("Nats-Trace-Only", "true") // trace without delivering
	check(nc.PublishMsg(m))

	var report struct {
		Server struct {
			Name string `json:"name"`
		} `json:"server"`
		Events []map[string]any `json:"events"`
	}
	check(json.Unmarshal(next(dest).Data, &report))
	e.Say("report from server %q:", report.Server.Name)
	kinds := map[string]bool{}
	for _, ev := range report.Events {
		kind := fmt.Sprint(ev["type"])
		kinds[kind] = true
		delete(ev, "ts")
		var line bytes.Buffer
		check(json.NewEncoder(&line).Encode(ev))
		e.Say("%s", indent(line.String()))
	}
	e.Expect(kinds["in"] && kinds["sm"] && kinds["eg"], "the trace shows ingress (in), subject mapping (sm) and egress (eg)")
}
