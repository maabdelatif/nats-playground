package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/spf13/cobra"
)

func printJSON(v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err == nil {
		fmt.Println(string(b))
	}
	return err
}

func streamCmd() *cobra.Command {
	var cfg jetstream.StreamConfig
	var retention, storage, mirror string
	var sources []string
	add := &cobra.Command{
		Use:     "add <name>",
		Short:   "Create or update a stream",
		Example: "  natsplay stream add ORDERS --subjects 'orders.>' --max-age 24h\n  natsplay stream add COPY --mirror ORDERS",
		Args:    cobra.ExactArgs(1),
		RunE: withJS(func(ctx context.Context, js jetstream.JetStream, args []string) error {
			cfg.Name = args[0]
			switch retention {
			case "limits":
				cfg.Retention = jetstream.LimitsPolicy
			case "workqueue":
				cfg.Retention = jetstream.WorkQueuePolicy
			case "interest":
				cfg.Retention = jetstream.InterestPolicy
			default:
				return fmt.Errorf("unknown retention %q", retention)
			}
			switch storage {
			case "file":
				cfg.Storage = jetstream.FileStorage
			case "memory":
				cfg.Storage = jetstream.MemoryStorage
			default:
				return fmt.Errorf("unknown storage %q", storage)
			}
			if mirror != "" {
				cfg.Mirror = &jetstream.StreamSource{Name: mirror}
			}
			for _, s := range sources {
				cfg.Sources = append(cfg.Sources, &jetstream.StreamSource{Name: s})
			}
			s, err := js.CreateOrUpdateStream(ctx, cfg)
			if err != nil {
				return err
			}
			fmt.Printf("stream %s is ready\n", s.CachedInfo().Config.Name)
			return nil
		}),
	}
	f := add.Flags()
	f.StringSliceVar(&cfg.Subjects, "subjects", nil, "subjects to capture (default: the stream name)")
	f.StringVar(&retention, "retention", "limits", "limits, workqueue or interest")
	f.StringVar(&storage, "storage", "file", "file or memory")
	f.Int64Var(&cfg.MaxMsgs, "max-msgs", -1, "keep at most this many messages")
	f.Int64Var(&cfg.MaxBytes, "max-bytes", -1, "keep at most this many bytes")
	f.Int64Var(&cfg.MaxMsgsPerSubject, "max-per-subject", -1, "keep at most this many messages per subject")
	f.DurationVar(&cfg.MaxAge, "max-age", 0, "drop messages older than this")
	f.IntVar(&cfg.Replicas, "replicas", 1, "replicas (needs a cluster)")
	f.StringVar(&mirror, "mirror", "", "mirror this stream")
	f.StringSliceVar(&sources, "source", nil, "aggregate these streams")
	f.BoolVar(&cfg.AllowMsgTTL, "allow-ttl", false, "allow per-message TTLs")
	f.BoolVar(&cfg.AllowMsgSchedules, "allow-schedules", false, "allow scheduled messages")

	ls := &cobra.Command{Use: "ls", Short: "List streams (KV_ and OBJ_ streams back the stores)", Args: cobra.NoArgs,
		RunE: withJS(func(ctx context.Context, js jetstream.JetStream, _ []string) error {
			l := js.ListStreams(ctx)
			for i := range l.Info() {
				fmt.Printf("%-20s %8d msgs %10d bytes  %d consumers  %v\n", i.Config.Name, i.State.Msgs, i.State.Bytes, i.State.Consumers, i.Config.Subjects)
			}
			return l.Err()
		})}
	info := &cobra.Command{Use: "info <name>", Short: "Show config and state", Args: cobra.ExactArgs(1),
		RunE: withJS(func(ctx context.Context, js jetstream.JetStream, args []string) error {
			s, err := js.Stream(ctx, args[0])
			if err != nil {
				return err
			}
			return printJSON(s.CachedInfo())
		})}
	get := &cobra.Command{Use: "get <name> <seq>", Short: "Read one message without a consumer", Args: cobra.ExactArgs(2),
		RunE: withJS(func(ctx context.Context, js jetstream.JetStream, args []string) error {
			seq, err := strconv.ParseUint(args[1], 10, 64)
			if err != nil {
				return err
			}
			s, err := js.Stream(ctx, args[0])
			if err != nil {
				return err
			}
			m, err := s.GetMsg(ctx, seq)
			if err != nil {
				return err
			}
			printMsg(m.Subject, m.Header, m.Data)
			return nil
		})}
	var subject string
	purge := &cobra.Command{Use: "purge <name>", Short: "Remove messages, keep the stream", Args: cobra.ExactArgs(1),
		RunE: withJS(func(ctx context.Context, js jetstream.JetStream, args []string) error {
			s, err := js.Stream(ctx, args[0])
			if err != nil {
				return err
			}
			var opts []jetstream.StreamPurgeOpt
			if subject != "" {
				opts = append(opts, jetstream.WithPurgeSubject(subject))
			}
			return s.Purge(ctx, opts...)
		})}
	purge.Flags().StringVar(&subject, "subject", "", "only messages on this subject")
	rm := &cobra.Command{Use: "rm <name>", Short: "Delete a stream and its messages", Args: cobra.ExactArgs(1),
		RunE: withJS(func(ctx context.Context, js jetstream.JetStream, args []string) error {
			return js.DeleteStream(ctx, args[0])
		})}
	return group("stream", "JetStream streams: durable message logs", add, ls, info, get, purge, rm)
}

func consumerCmd() *cobra.Command {
	cfg := jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy}
	var deliver string
	add := &cobra.Command{
		Use: "add <stream> <name>", Short: "Create or update a durable pull consumer", Args: cobra.ExactArgs(2),
		RunE: withJS(func(ctx context.Context, js jetstream.JetStream, args []string) error {
			switch deliver {
			case "all":
				cfg.DeliverPolicy = jetstream.DeliverAllPolicy
			case "new":
				cfg.DeliverPolicy = jetstream.DeliverNewPolicy
			case "last":
				cfg.DeliverPolicy = jetstream.DeliverLastPolicy
			default:
				return fmt.Errorf("unknown deliver policy %q", deliver)
			}
			cfg.Durable = args[1]
			if _, err := js.CreateOrUpdateConsumer(ctx, args[0], cfg); err != nil {
				return err
			}
			fmt.Printf("consumer %s on %s is ready\n", args[1], args[0])
			return nil
		}),
	}
	f := add.Flags()
	f.StringVar(&deliver, "deliver", "all", "where to start: all, new or last")
	f.StringSliceVar(&cfg.FilterSubjects, "filter", nil, "only these subjects")
	f.DurationVar(&cfg.AckWait, "ack-wait", 30*time.Second, "redeliver if not acked in time")
	f.IntVar(&cfg.MaxDeliver, "max-deliver", -1, "delivery attempts")
	f.IntVar(&cfg.MaxAckPending, "max-ack-pending", 1000, "unacked messages in flight")

	ls := &cobra.Command{Use: "ls <stream>", Short: "List consumers", Args: cobra.ExactArgs(1),
		RunE: withJS(func(ctx context.Context, js jetstream.JetStream, args []string) error {
			s, err := js.Stream(ctx, args[0])
			if err != nil {
				return err
			}
			l := s.ListConsumers(ctx)
			for i := range l.Info() {
				fmt.Printf("%-20s pending=%d unacked=%d redelivered=%d paused=%v\n", i.Name, i.NumPending, i.NumAckPending, i.NumRedelivered, i.Paused)
			}
			return l.Err()
		})}
	info := &cobra.Command{Use: "info <stream> <name>", Short: "Show config and state", Args: cobra.ExactArgs(2),
		RunE: withJS(func(ctx context.Context, js jetstream.JetStream, args []string) error {
			c, err := js.Consumer(ctx, args[0], args[1])
			if err != nil {
				return err
			}
			return printJSON(c.CachedInfo())
		})}

	var count int
	var wait time.Duration
	var action string
	var follow bool
	next := &cobra.Command{
		Use: "next <stream> <name>", Short: "Fetch messages and ack, nak, term or ignore them", Args: cobra.ExactArgs(2),
		Example: "  natsplay consumer next ORDERS worker --count 5\n  natsplay consumer next ORDERS worker --action nak\n  natsplay consumer next ORDERS worker --follow",
		RunE: withJS(func(ctx context.Context, js jetstream.JetStream, args []string) error {
			settle, err := settler(ctx, action)
			if err != nil {
				return err
			}
			c, err := js.Consumer(ctx, args[0], args[1])
			if err != nil {
				return err
			}
			handle := func(m jetstream.Msg) error {
				md, err := m.Metadata()
				if err != nil {
					return err
				}
				fmt.Printf("seq=%d delivery=%d remaining=%d → %s\n", md.Sequence.Stream, md.NumDelivered, md.NumPending, action)
				printMsg(m.Subject(), m.Headers(), m.Data())
				return settle(m)
			}
			if follow {
				it, err := c.Messages()
				if err != nil {
					return err
				}
				defer it.Stop()
				for {
					m, err := it.Next(jetstream.NextContext(ctx))
					if ctx.Err() != nil {
						return nil
					}
					if err != nil {
						return err
					}
					if err := handle(m); err != nil {
						return err
					}
				}
			}
			b, err := c.Fetch(count, jetstream.FetchMaxWait(wait))
			if err != nil {
				return err
			}
			n := 0
			for m := range b.Messages() {
				n++
				if err := handle(m); err != nil {
					return err
				}
			}
			if n == 0 && b.Error() == nil {
				fmt.Println("no messages")
			}
			return b.Error()
		}),
	}
	f = next.Flags()
	f.IntVarP(&count, "count", "n", 1, "how many messages")
	f.DurationVar(&wait, "wait", 2*time.Second, "how long to wait for them")
	f.StringVar(&action, "action", "ack", "ack, nak, term or none")
	f.BoolVarP(&follow, "follow", "f", false, "keep consuming until Ctrl-C")

	var pauseFor time.Duration
	pause := &cobra.Command{Use: "pause <stream> <name>", Short: "Pause delivery", Args: cobra.ExactArgs(2),
		RunE: withJS(func(ctx context.Context, js jetstream.JetStream, args []string) error {
			_, err := js.PauseConsumer(ctx, args[0], args[1], time.Now().Add(pauseFor))
			return err
		})}
	pause.Flags().DurationVar(&pauseFor, "for", time.Minute, "how long")
	resume := &cobra.Command{Use: "resume <stream> <name>", Short: "Resume delivery", Args: cobra.ExactArgs(2),
		RunE: withJS(func(ctx context.Context, js jetstream.JetStream, args []string) error {
			_, err := js.ResumeConsumer(ctx, args[0], args[1])
			return err
		})}
	rm := &cobra.Command{Use: "rm <stream> <name>", Short: "Delete a consumer", Args: cobra.ExactArgs(2),
		RunE: withJS(func(ctx context.Context, js jetstream.JetStream, args []string) error {
			return js.DeleteConsumer(ctx, args[0], args[1])
		})}
	return group("consumer", "JetStream consumers: positions in a stream", add, ls, info, next, pause, resume, rm)
}

func settler(ctx context.Context, action string) (func(jetstream.Msg) error, error) {
	switch action {
	case "ack":
		return func(m jetstream.Msg) error { return m.DoubleAck(ctx) }, nil
	case "nak":
		return jetstream.Msg.Nak, nil
	case "term":
		return jetstream.Msg.Term, nil
	case "none":
		return func(jetstream.Msg) error { return nil }, nil
	}
	return nil, errors.New("--action must be ack, nak, term or none")
}
