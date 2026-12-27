package demo

import (
	"errors"
	"fmt"
	"strings"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const topoGroup = "Topology & protocols"

var topologyDemos = []Demo{
	{Group: topoGroup, Name: "cluster", Summary: "3-node cluster: replicated stream survives losing its leader.", OwnServer: true, Run: cluster},
	{Group: topoGroup, Name: "leafnode", Summary: "Leaf node: an edge server with its own JetStream domain.", OwnServer: true, Run: leafnode},
	{Group: topoGroup, Name: "gateway", Summary: "Supercluster: gateways join clusters, queue groups prefer local.", OwnServer: true, Run: gateway},
	{Group: topoGroup, Name: "websocket", Summary: "NATS over WebSocket, as used by browsers.", Run: websocket},
	{Group: topoGroup, Name: "mqtt", Summary: "MQTT devices and NATS clients on the same server.", Run: mqttBridge},
}

func cluster(e *Env) {
	e.Step("Start 3 servers that know each other's routes")
	ports := []int{freePort(), freePort(), freePort()}
	var routes []string
	for _, p := range ports {
		routes = append(routes, fmt.Sprintf("nats://127.0.0.1:%d", p))
	}
	dir := e.TempDir()
	nodes := make([]*server.Server, 3)
	var urls []string
	for i, p := range ports {
		nodes[i] = e.Server(fmt.Sprintf(`
			server_name: n%d
			listen: 127.0.0.1:-1
			jetstream { store_dir: %q }
			cluster { name: demo, listen: "127.0.0.1:%d", routes: [%s] }`,
			i+1, fmt.Sprintf("%s/n%d", dir, i+1), p, strings.Join(routes, ", ")))
		urls = append(urls, nodes[i].ClientURL())
	}
	ready := waitFor(20*time.Second, func() bool {
		for _, n := range nodes {
			if n.JetStreamIsLeader() {
				return len(n.JetStreamClusterPeers()) == 3
			}
		}
		return false
	})
	e.Expect(ready, "the cluster formed and elected a JetStream leader")

	nc := e.ConnectTo(strings.Join(urls, ","), nats.MaxReconnects(-1), nats.ReconnectWait(100*time.Millisecond))
	js := must(jetstream.New(nc))

	e.Step("Create a stream with 3 replicas")
	s := must(js.CreateStream(e, jetstream.StreamConfig{Name: "ORDERS", Subjects: []string{"orders.*"}, Replicas: 3}))
	pubN(e, js, "orders.new", 10)
	leader := must(s.Info(e)).Cluster.Leader
	e.Say("leader is %s", leader)

	e.Step("Kill %s", leader)
	for _, n := range nodes {
		if n.Name() == leader {
			n.Shutdown()
			n.WaitForShutdown()
		}
	}
	start := time.Now()
	recovered := waitFor(20*time.Second, func() bool {
		_, err := js.Publish(e, "orders.new", []byte("after failover"), jetstream.WithMsgID("after"))
		return err == nil
	})
	e.Expect(recovered, "publishing works again after %v", time.Since(start).Round(10*time.Millisecond))
	info := must(s.Info(e))
	e.Expect(info.State.Msgs == 11 && info.Cluster.Leader != leader, "all 11 messages are there, new leader is %s", info.Cluster.Leader)
}

func leafnode(e *Env) {
	port := freePort()
	dir := e.TempDir()
	e.Step("Start a hub, and an edge server that dials out to it")
	hub := e.Server(fmt.Sprintf(`
		server_name: hub
		listen: 127.0.0.1:-1
		jetstream { store_dir: "%s/hub", domain: hub }
		leafnodes { listen: "127.0.0.1:%d" }`, dir, port))
	edge := e.Server(fmt.Sprintf(`
		server_name: edge
		listen: 127.0.0.1:-1
		jetstream { store_dir: "%s/edge", domain: edge }
		leafnodes { remotes: [ { url: "nats://127.0.0.1:%d" } ] }`, dir, port))
	e.Expect(waitFor(10*time.Second, func() bool { return hub.NumLeafNodes() == 1 }), "the leaf connection is up")

	h, d := e.ConnectTo(hub.ClientURL()), e.ConnectTo(edge.ClientURL())
	e.Step("Request from the hub, answered at the edge")
	must(d.Subscribe("edge.status", func(m *nats.Msg) { _ = m.Respond([]byte("all good")) }))
	check(d.Flush())
	var r *nats.Msg
	ok := waitFor(5*time.Second, func() bool {
		var err error
		r, err = h.Request("edge.status", nil, time.Second)
		return err == nil
	})
	e.Expect(ok, "reply through the leaf connection: %q", r.Data)

	e.Step("Store sensor data at the edge, mirror it into the hub")
	ejs, hjs := must(jetstream.NewWithDomain(d, "edge")), must(jetstream.NewWithDomain(h, "hub"))
	must(ejs.CreateStream(e, jetstream.StreamConfig{Name: "SENSORS", Subjects: []string{"sensors.*"}}))
	pubN(e, ejs, "sensors.temp", 5)
	m := must(hjs.CreateStream(e, jetstream.StreamConfig{Name: "SENSORS_COPY", Mirror: &jetstream.StreamSource{Name: "SENSORS", Domain: "edge"}}))
	e.Expect(waitFor(15*time.Second, func() bool { return must(m.Info(e)).State.Msgs == 5 }),
		"5 messages replicated; after an outage the mirror would catch up")
	info := must(must(hjs.Stream(e, "SENSORS_COPY")).Info(e))
	e.Say("hub domain has %s with %d messages", info.Config.Name, info.State.Msgs)
}

func gateway(e *Env) {
	east, west := freePort(), freePort()
	node := func(name string, port int, peer string, peerPort int) *server.Server {
		return e.Server(fmt.Sprintf(`
			server_name: %s-1
			listen: 127.0.0.1:-1
			gateway { name: %s, listen: "127.0.0.1:%d", gateways: [ { name: %s, url: "nats://127.0.0.1:%d" } ] }`,
			name, name, port, peer, peerPort))
	}
	e.Step("Start clusters 'east' and 'west', joined by a gateway")
	es, ws := node("east", east, "west", west), node("west", west, "east", east)
	e.Expect(waitFor(10*time.Second, func() bool {
		return es.NumOutboundGateways() == 1 && ws.NumOutboundGateways() == 1
	}), "gateways connected both ways")

	ec, wc := e.ConnectTo(es.ClientURL()), e.ConnectTo(ws.ClientURL())
	e.Step("The same queue group runs in both regions")
	worker := func(nc *nats.Conn, region string) *nats.Subscription {
		s := must(nc.QueueSubscribe("work", "workers", func(m *nats.Msg) { _ = m.Respond([]byte(region)) }))
		check(nc.Flush())
		return s
	}
	local := worker(ec, "east")
	worker(wc, "west")
	onlyEast := true
	for range 20 {
		onlyEast = onlyEast && string(must(ec.Request("work", nil, 2*time.Second)).Data) == "east"
	}
	e.Expect(onlyEast, "20 requests from east were all served in east")

	e.Step("Stop the eastern worker")
	check(local.Unsubscribe())
	check(ec.Flush())
	r := must(ec.Request("work", nil, 3*time.Second))
	e.Expect(string(r.Data) == "west", "requests from east now go to %s", r.Data)
}

func websocket(e *Env) {
	e.Step("Connect one client to %s and one over TCP", e.WebSocket)
	ws, tcp := e.ConnectTo(e.WebSocket, nats.UserInfo("play", "play")), e.Connect()
	sub := must(ws.SubscribeSync("demo.ws"))
	check(ws.Flush())
	check(tcp.Publish("demo.ws", []byte("hello browser")))
	e.Expect(string(next(sub).Data) == "hello browser", "TCP → WebSocket works; it is the same NATS protocol")
}

func mqttBridge(e *Env) {
	wait := func(t mqtt.Token) {
		if !t.WaitTimeout(10 * time.Second) {
			check(errors.New("MQTT operation timed out"))
		}
		check(t.Error())
	}
	e.Step("Connect an MQTT client to %s", e.MQTT)
	mc := mqtt.NewClient(mqtt.NewClientOptions().AddBroker(e.MQTT).SetClientID("natsplay-demo").
		SetUsername("play").SetPassword("play").SetAutoReconnect(false))
	wait(mc.Connect())
	e.Defer(func() { mc.Disconnect(100) })
	nc := e.Connect()

	e.Step("MQTT publish (QoS 1) → NATS subscriber")
	sub := must(nc.SubscribeSync("demo.mqtt.>"))
	check(nc.Flush())
	wait(mc.Publish("demo/mqtt/temp", 1, false, "21.5"))
	m := next(sub)
	e.Expect(string(m.Data) == "21.5", "topic demo/mqtt/temp arrived as subject %s", m.Subject)

	e.Step("NATS publish → MQTT subscriber")
	got := make(chan string, 1)
	wait(mc.Subscribe("demo/mqttcmd/#", 0, func(_ mqtt.Client, m mqtt.Message) { got <- m.Topic() + " " + string(m.Payload()) }))
	check(nc.Publish("demo.mqttcmd.led", []byte("on")))
	select {
	case s := <-got:
		e.Expect(s == "demo/mqttcmd/led on", "MQTT client received %q", s)
	case <-time.After(5 * time.Second):
		check(errors.New("MQTT client received nothing"))
	}
}
