// A small JetStream client to experiment with. Start `natsplay server`, then:
//
//	go run ./examples/client
//
// Change the settings or handle, and run it again. Every run starts with a
// fresh EXAMPLE stream. Stop it with Ctrl-C.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Settings to play with.
const (
	url        = nats.DefaultURL // nats://127.0.0.1:4222
	messages   = 5
	workers    = 1 // try 3: they share the messages
	workTime   = 200 * time.Millisecond
	ackWait    = 2 * time.Second // try 100ms with 10 workers: idle ones get messages still in work
	maxDeliver = 3               // deliveries before the server gives up
	retryDelay = time.Second
)

// handle processes one message. An error means: try again after retryDelay.
func handle(msg jetstream.Msg, delivery uint64) error {
	time.Sleep(workTime)
	if string(msg.Data()) == "message 3" && delivery == 1 {
		return errors.New("simulated failure")
	}
	return nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	nc, err := nats.Connect(url, nats.Name("example-client"))
	if err != nil {
		return fmt.Errorf("connect to %s (is `natsplay server` running?): %w", url, err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}

	// Start from scratch, so that every setting can be changed between runs.
	if err := js.DeleteStream(ctx, "EXAMPLE"); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
		return err
	}
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name:     "EXAMPLE",
		Subjects: []string{"example.>"},
	})
	if err != nil {
		return err
	}
	consumer, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:    "worker",
		AckPolicy:  jetstream.AckExplicitPolicy,
		AckWait:    ackWait,
		MaxDeliver: maxDeliver,
	})
	if err != nil {
		return err
	}

	for w := 1; w <= workers; w++ {
		cc, err := consumer.Consume(func(msg jetstream.Msg) { receive(w, msg) },
			jetstream.PullMaxMessages(1)) // reserve one at a time, to share fairly
		if err != nil {
			return err
		}
		defer cc.Stop()
	}

	for i := 1; i <= messages; i++ {
		ack, err := js.Publish(ctx, "example.hello", fmt.Appendf(nil, "message %d", i))
		if err != nil {
			return err
		}
		log.Printf("published  seq=%d", ack.Sequence)
	}

	log.Print("waiting for messages, Ctrl-C to stop")
	<-ctx.Done()
	return nil
}

// receive handles a message and tells the server how it went.
func receive(worker int, msg jetstream.Msg) {
	md, err := msg.Metadata()
	if err != nil {
		log.Print(err)
		return
	}
	info := fmt.Sprintf("worker=%d seq=%d delivery=%d %q", worker, md.Sequence.Stream, md.NumDelivered, msg.Data())
	log.Printf("received   %s", info)

	if err := handle(msg, md.NumDelivered); err != nil {
		log.Printf("failed     %s: %v", info, err)
		err = msg.NakWithDelay(retryDelay)
		if err != nil {
			log.Printf("nak: %v", err)
		}
		return
	}
	if err := msg.Ack(); err != nil {
		log.Printf("ack: %v", err)
		return
	}
	log.Printf("done       %s", info)
}
