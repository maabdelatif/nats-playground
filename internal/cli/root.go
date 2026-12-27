// Package cli implements the natsplay command line.
package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/spf13/cobra"

	"nats-playground/internal/playground"
)

// conn holds the global connection flags.
var conn struct {
	url, user, password, creds, nkey, ca, cert, key string
}

// Main runs the CLI and returns the exit code.
func Main() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := newRoot().ExecuteContext(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", explain(err))
		return 1
	}
	return 0
}

func newRoot() *cobra.Command {
	root := &cobra.Command{
		Use:           "natsplay",
		Short:         "A NATS playground: run a server, connect to it, explore every feature",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	def := os.Getenv("NATS_URL")
	if def == "" {
		def = playground.DefaultEndpoints.NATS
	}
	f := root.PersistentFlags()
	f.StringVarP(&conn.url, "url", "s", def, "server URL: nats://, tls:// or ws:// (env NATS_URL)")
	f.StringVar(&conn.user, "user", "", "user name (playground users: play, viewer, partner, sys)")
	f.StringVar(&conn.password, "password", "", "password (defaults to the user name, as in the playground)")
	f.StringVar(&conn.creds, "creds", "", "JWT credentials file")
	f.StringVar(&conn.nkey, "nkey", "", "NKey seed file")
	f.StringVar(&conn.ca, "tlsca", "", "CA certificate to trust")
	f.StringVar(&conn.cert, "tlscert", "", "client certificate")
	f.StringVar(&conn.key, "tlskey", "", "client certificate key")
	root.MarkFlagsRequiredTogether("tlscert", "tlskey")

	root.AddCommand(serverCmd(), demoCmd(),
		pubCmd(), subCmd(), requestCmd(), replyCmd(), benchCmd(),
		streamCmd(), consumerCmd(), kvCmd(), objectCmd(), serviceCmd(),
		monitorCmd(), eventsCmd())
	return root
}

// explain adds a hint to errors that playground users commonly run into.
func explain(err error) string {
	switch {
	case errors.Is(err, nats.ErrNoServers), strings.Contains(err.Error(), "connection refused"):
		return err.Error() + "\nIs the server running? Start it in another terminal: natsplay server"
	case errors.Is(err, nats.ErrNoResponders):
		return err.Error() + " (nobody is subscribed to that subject, or JetStream is not enabled for this account)"
	}
	return err.Error()
}

func connect(opts ...nats.Option) (*nats.Conn, error) {
	opts = append([]nats.Option{
		nats.Name("natsplay"),
		nats.MaxReconnects(-1),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if err != nil {
				fmt.Fprintln(os.Stderr, "disconnected:", err)
			}
		}),
		nats.ReconnectHandler(func(c *nats.Conn) { fmt.Fprintln(os.Stderr, "reconnected to", c.ConnectedUrlRedacted()) }),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) { fmt.Fprintln(os.Stderr, "async error:", err) }),
	}, opts...)
	if conn.user != "" {
		pw := conn.password
		if pw == "" {
			pw = conn.user
		}
		opts = append(opts, nats.UserInfo(conn.user, pw))
	}
	if conn.creds != "" {
		opts = append(opts, nats.UserCredentials(conn.creds))
	}
	if conn.nkey != "" {
		o, err := nats.NkeyOptionFromSeed(conn.nkey)
		if err != nil {
			return nil, err
		}
		opts = append(opts, o)
	}
	if conn.ca != "" {
		opts = append(opts, nats.RootCAs(conn.ca))
	}
	if conn.cert != "" {
		opts = append(opts, nats.ClientCert(conn.cert, conn.key))
	}
	return nats.Connect(conn.url, opts...)
}

// withConn adapts a function needing a connection to a cobra RunE.
func withConn(f func(ctx context.Context, nc *nats.Conn, args []string) error) func(*cobra.Command, []string) error {
	return func(cmd *cobra.Command, args []string) error {
		nc, err := connect()
		if err != nil {
			return err
		}
		defer nc.Close()
		if err := f(cmd.Context(), nc, args); err != nil {
			return err
		}
		if err := nc.FlushTimeout(5 * time.Second); err != nil {
			return err
		}
		// Permission errors for publishes arrive asynchronously.
		if err := nc.LastError(); errors.Is(err, nats.ErrPermissionViolation) {
			return err
		}
		return nil
	}
}

// withJS is withConn for commands that need JetStream.
func withJS(f func(ctx context.Context, js jetstream.JetStream, args []string) error) func(*cobra.Command, []string) error {
	return withConn(func(ctx context.Context, nc *nats.Conn, args []string) error {
		js, err := jetstream.New(nc)
		if err != nil {
			return err
		}
		return f(ctx, js, args)
	})
}

func parseHeaders(in []string) (nats.Header, error) {
	h := nats.Header{}
	for _, s := range in {
		k, v, ok := strings.Cut(s, ":")
		if !ok || strings.TrimSpace(k) == "" {
			return nil, fmt.Errorf("header %q must look like Key:Value", s)
		}
		h.Add(strings.TrimSpace(k), strings.TrimSpace(v))
	}
	return h, nil
}

func printMsg(subject string, h nats.Header, data []byte) {
	fmt.Printf("[%s] %s", time.Now().Format("15:04:05.000"), subject)
	for k, vs := range h {
		fmt.Printf("  %s=%s", k, strings.Join(vs, ","))
	}
	fmt.Printf("\n%s\n", data)
}

func group(use, short string, sub ...*cobra.Command) *cobra.Command {
	c := &cobra.Command{Use: use, Short: short}
	c.AddCommand(sub...)
	return c
}
