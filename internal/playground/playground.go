// Package playground runs the embedded NATS server.
package playground

import (
	_ "embed"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/nats-io/nats-server/v2/server"
)

// Config is the default playground configuration.
//
//go:embed playground.conf
var Config string

// Endpoints are the addresses a running playground listens on.
type Endpoints struct {
	NATS, HTTP, WebSocket, MQTT string
}

// DefaultEndpoints match playground.conf.
var DefaultEndpoints = Endpoints{
	NATS:      "nats://127.0.0.1:4222",
	HTTP:      "http://127.0.0.1:8222",
	WebSocket: "ws://127.0.0.1:8088",
	MQTT:      "tcp://127.0.0.1:1883",
}

// Options parses the playground config for the given bind address and store.
func Options(bind, store string) (*server.Options, error) {
	for k, v := range map[string]string{"NATS_BIND": bind, "NATS_STORE": store} {
		if err := os.Setenv(k, v); err != nil {
			return nil, err
		}
	}
	return Parse(Config)
}

// Parse turns NATS configuration text into server options.
func Parse(conf string) (*server.Options, error) {
	opts := &server.Options{}
	if err := opts.ProcessConfigString(conf); err != nil {
		return nil, fmt.Errorf("server config: %w", err)
	}
	opts.NoSigs = true
	return opts, nil
}

// Start runs a server and waits until it accepts clients.
func Start(opts *server.Options, log bool) (*server.Server, error) {
	s, err := server.NewServer(opts)
	if err != nil {
		return nil, err
	}
	if log {
		s.ConfigureLogger()
	}
	s.Start()
	if !s.ReadyForConnections(10 * time.Second) {
		s.Shutdown()
		return nil, errors.New("NATS server did not become ready (is a port already in use?)")
	}
	return s, nil
}

// StartEphemeral runs the playground config on random ports with its data in
// store, so it never collides with a server you already have running.
func StartEphemeral(store string) (*server.Server, Endpoints, error) {
	opts, err := Options("127.0.0.1", store)
	if err != nil {
		return nil, Endpoints{}, err
	}
	opts.Port, opts.HTTPPort, opts.Websocket.Port, opts.MQTT.Port = -1, -1, -1, -1
	s, err := Start(opts, false)
	if err != nil {
		return nil, Endpoints{}, err
	}
	return s, Endpoints{
		NATS:      s.ClientURL(),
		HTTP:      "http://" + s.MonitorAddr().String(),
		WebSocket: s.WebsocketURL(),
		MQTT:      fmt.Sprintf("tcp://127.0.0.1:%d", opts.MQTT.Port),
	}, nil
}
