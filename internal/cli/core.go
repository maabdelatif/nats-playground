package cli

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/spf13/cobra"
)

func pubCmd() *cobra.Command {
	var hdrs []string
	var count int
	var every, ttl, delay time.Duration
	var useJS bool
	var id string
	c := &cobra.Command{
		Use:   "pub <subject> [payload]",
		Short: "Publish messages (core NATS, or JetStream with --js)",
		Example: "  natsplay pub greet.joe hello\n  natsplay pub greet.joe 'nr {{n}}' --count 10 --every 1s\n" +
			"  natsplay pub orders.new '{}' --js --id order-1",
		Args: cobra.RangeArgs(1, 2),
	}
	c.RunE = withConn(func(ctx context.Context, nc *nats.Conn, args []string) error {
		h, err := parseHeaders(hdrs)
		if err != nil {
			return err
		}
		js, err := jetstream.New(nc)
		if err != nil {
			return err
		}
		if !useJS && (id != "" || ttl > 0 || delay > 0) {
			return errors.New("--id, --ttl and --delay need --js")
		}
		var opts []jetstream.PublishOpt
		if id != "" {
			opts = append(opts, jetstream.WithMsgID(id))
		}
		target := args[0]
		if delay > 0 {
			// The schedule itself is stored on a sibling subject.
			opts = append(opts, jetstream.WithScheduleAt(time.Now().Add(delay)), jetstream.WithScheduleTarget(target))
			if ttl > 0 {
				opts = append(opts, jetstream.WithScheduleTTL(ttl))
			}
			target += ".schedule." + nats.NewInbox()[len(nats.InboxPrefix):]
		} else if ttl > 0 {
			opts = append(opts, jetstream.WithMsgTTL(ttl))
		}
		for i := 1; i <= count; i++ {
			m := &nats.Msg{Subject: target, Header: h}
			if len(args) == 2 {
				m.Data = payload(args[1], i)
			}
			if useJS {
				ack, err := js.PublishMsg(ctx, m, opts...)
				if err != nil {
					return err
				}
				fmt.Printf("stored in %s seq=%d duplicate=%v\n", ack.Stream, ack.Sequence, ack.Duplicate)
			} else if err := nc.PublishMsg(m); err != nil {
				return err
			}
			if every > 0 && i < count {
				select {
				case <-time.After(every):
				case <-ctx.Done():
					return nil
				}
			}
		}
		if !useJS {
			// Wait for the server, so a permission error is reported instead.
			if err := nc.FlushTimeout(5 * time.Second); err != nil {
				return err
			}
			if err := nc.LastError(); err != nil {
				return err
			}
			fmt.Printf("published %d message(s) to %s\n", count, target)
		}
		return nil
	})
	f := c.Flags()
	f.StringArrayVarP(&hdrs, "header", "H", nil, "header Key:Value (repeatable)")
	f.IntVarP(&count, "count", "n", 1, "how many messages; {{n}} in the payload becomes the number")
	f.DurationVar(&every, "every", 0, "wait between messages")
	f.BoolVar(&useJS, "js", false, "publish to JetStream and wait for the ack")
	f.StringVar(&id, "id", "", "JetStream: message id for deduplication")
	f.DurationVar(&ttl, "ttl", 0, "JetStream: expire the message (stream needs --allow-ttl)")
	f.DurationVar(&delay, "delay", 0, "JetStream: deliver later (stream needs --allow-schedules and must capture <subject>.>)")
	return c
}

func subCmd() *cobra.Command {
	var queue string
	var count int
	c := &cobra.Command{
		Use:     "sub <subject>...",
		Short:   "Subscribe and print messages (wildcards: * and >)",
		Example: "  natsplay sub 'greet.*'\n  natsplay sub jobs --queue workers",
		Args:    cobra.MinimumNArgs(1),
	}
	c.RunE = withConn(func(ctx context.Context, nc *nats.Conn, args []string) error {
		msgs := make(chan *nats.Msg, 1024)
		for _, s := range args {
			var err error
			if queue != "" {
				_, err = nc.ChanQueueSubscribe(s, queue, msgs)
			} else {
				_, err = nc.ChanSubscribe(s, msgs)
			}
			if err != nil {
				return err
			}
		}
		if err := nc.Flush(); err != nil {
			return err
		}
		fmt.Printf("listening on %v (Ctrl-C to stop)\n", args)
		for i := 0; count == 0 || i < count; i++ {
			select {
			case m := <-msgs:
				printMsg(m.Subject, m.Header, m.Data)
			case <-ctx.Done():
				return nil
			}
		}
		return nil
	})
	c.Flags().StringVarP(&queue, "queue", "q", "", "join a queue group")
	c.Flags().IntVarP(&count, "count", "n", 0, "exit after this many messages")
	return c
}

func requestCmd() *cobra.Command {
	var hdrs []string
	var timeout time.Duration
	var replies int
	c := &cobra.Command{
		Use:   "request <subject> [payload]",
		Short: "Send a request and print the reply (or several with --replies)",
		Args:  cobra.RangeArgs(1, 2),
	}
	c.RunE = withConn(func(ctx context.Context, nc *nats.Conn, args []string) error {
		h, err := parseHeaders(hdrs)
		if err != nil {
			return err
		}
		m := &nats.Msg{Subject: args[0], Header: h, Reply: nc.NewRespInbox()}
		if len(args) == 2 {
			m.Data = []byte(args[1])
		}
		msgs, err := gather(ctx, nc, m, replies, timeout)
		if err != nil {
			return err
		}
		for _, r := range msgs {
			printMsg(r.Subject, r.Header, r.Data)
		}
		return nil
	})
	f := c.Flags()
	f.StringArrayVarP(&hdrs, "header", "H", nil, "header Key:Value (repeatable)")
	f.DurationVarP(&timeout, "timeout", "t", 2*time.Second, "how long to wait")
	f.IntVar(&replies, "replies", 1, "collect up to this many replies (0: all until the timeout)")
	return c
}

// gather publishes m and collects up to limit replies until the timeout.
func gather(ctx context.Context, nc *nats.Conn, m *nats.Msg, limit int, timeout time.Duration) ([]*nats.Msg, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	sub, err := nc.SubscribeSync(m.Reply)
	if err != nil {
		return nil, err
	}
	defer sub.Unsubscribe()
	if err := nc.PublishMsg(m); err != nil {
		return nil, err
	}
	var out []*nats.Msg
	for limit == 0 || len(out) < limit {
		r, err := sub.NextMsgWithContext(ctx)
		if err != nil {
			if len(out) > 0 && errors.Is(err, context.DeadlineExceeded) {
				return out, nil
			}
			return out, err
		}
		if len(r.Data) == 0 && r.Header.Get("Status") == "503" {
			return nil, nats.ErrNoResponders
		}
		out = append(out, r)
	}
	return out, nil
}

func replyCmd() *cobra.Command {
	var queue string
	c := &cobra.Command{
		Use:     "reply <subject> <response>",
		Short:   "Answer requests; {{request}} in the response echoes the payload",
		Example: "  natsplay reply greet 'hello {{request}}'",
		Args:    cobra.ExactArgs(2),
	}
	c.RunE = withConn(func(ctx context.Context, nc *nats.Conn, args []string) error {
		if _, err := nc.QueueSubscribe(args[0], queue, func(m *nats.Msg) {
			printMsg(m.Subject, m.Header, m.Data)
			if err := m.Respond(echo(args[1], m.Data)); err != nil {
				fmt.Println("cannot respond:", err)
			}
		}); err != nil {
			return err
		}
		fmt.Printf("answering on %s (Ctrl-C to stop)\n", args[0])
		<-ctx.Done()
		return nil
	})
	c.Flags().StringVarP(&queue, "queue", "q", "natsplay", "queue group, so several responders share the load")
	return c
}

func benchCmd() *cobra.Command {
	var count, size int
	c := &cobra.Command{
		Use:   "bench",
		Short: "Rough throughput and latency numbers on this machine",
		Args:  cobra.NoArgs,
	}
	c.RunE = withConn(func(ctx context.Context, nc *nats.Conn, _ []string) error {
		if count < 1 || size < 0 {
			return errors.New("--count must be at least 1 and --size not negative")
		}
		rx, err := connect()
		if err != nil {
			return err
		}
		defer rx.Close()
		data := make([]byte, size)
		subject := nats.NewInbox()
		var once sync.Once
		done, got := make(chan struct{}), 0
		sub, err := rx.Subscribe(subject, func(*nats.Msg) {
			if got++; got == count {
				once.Do(func() { close(done) })
			}
		})
		if err != nil {
			return err
		}
		if err := sub.SetPendingLimits(-1, -1); err != nil {
			return err
		}
		if err := rx.Flush(); err != nil {
			return err
		}
		start := time.Now()
		for range count {
			if err := nc.Publish(subject, data); err != nil {
				return err
			}
		}
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(60 * time.Second):
			return errors.New("messages were lost or delivery is too slow")
		}
		d := time.Since(start)
		fmt.Printf("pub/sub: %d msgs of %d bytes in %v = %.0f msgs/s, %.1f MB/s\n", count, size,
			d.Round(time.Millisecond), float64(count)/d.Seconds(), float64(count*size)/d.Seconds()/1e6)

		echoSubject := nats.NewInbox()
		if _, err := rx.Subscribe(echoSubject, func(m *nats.Msg) { _ = m.Respond(m.Data) }); err != nil {
			return err
		}
		if err := rx.Flush(); err != nil {
			return err
		}
		n := min(count, 5000)
		start = time.Now()
		for range n {
			if _, err := nc.RequestWithContext(ctx, echoSubject, data); err != nil {
				return err
			}
		}
		fmt.Printf("request/reply: %v average round trip over %d requests\n", (time.Since(start) / time.Duration(n)).Round(time.Microsecond), n)
		return nil
	})
	c.Flags().IntVarP(&count, "count", "n", 500000, "messages")
	c.Flags().IntVar(&size, "size", 128, "payload bytes")
	return c
}
