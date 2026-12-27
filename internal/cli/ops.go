package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/micro"
	"github.com/spf13/cobra"

	"nats-playground/internal/playground"
)

func payload(tmpl string, n int) []byte {
	return []byte(strings.ReplaceAll(tmpl, "{{n}}", strconv.Itoa(n)))
}

func echo(tmpl string, req []byte) []byte {
	return bytes.ReplaceAll([]byte(tmpl), []byte("{{request}}"), req)
}

func serviceCmd() *cobra.Command {
	run := &cobra.Command{Use: "run", Short: "Run an example text service (start several to see load balancing)", Args: cobra.NoArgs,
		RunE: withConn(func(ctx context.Context, nc *nats.Conn, _ []string) error {
			s, err := micro.AddService(nc, micro.Config{Name: "text", Version: "1.0.0", Description: "string helpers"})
			if err != nil {
				return err
			}
			defer s.Stop()
			g := s.AddGroup("text")
			for name, f := range map[string]func(string) string{
				"upper": strings.ToUpper,
				"lower": strings.ToLower,
				"count": func(s string) string { return strconv.Itoa(len(strings.Fields(s))) },
			} {
				if err := g.AddEndpoint(name, micro.HandlerFunc(func(r micro.Request) {
					fmt.Printf("%s %q\n", r.Subject(), r.Data())
					_ = r.Respond([]byte(f(string(r.Data()))))
				})); err != nil {
					return err
				}
			}
			fmt.Printf("instance %s serves text.upper, text.lower, text.count (Ctrl-C to stop)\ntry: natsplay request text.upper hello\n", s.Info().ID)
			<-ctx.Done()
			return nil
		})}
	discover := func(use, verb, short string) *cobra.Command {
		return &cobra.Command{Use: use + " [name]", Short: short, Args: cobra.MaximumNArgs(1),
			RunE: withConn(func(ctx context.Context, nc *nats.Conn, args []string) error {
				m := &nats.Msg{Subject: "$SRV." + verb, Reply: nc.NewRespInbox()}
				if len(args) == 1 {
					m.Subject += "." + args[0]
				}
				rs, err := gather(ctx, nc, m, 0, 500*time.Millisecond)
				if errors.Is(err, nats.ErrNoResponders) {
					fmt.Println("no services found")
					return nil
				}
				if err != nil {
					return err
				}
				for _, r := range rs {
					if err := printRaw(r.Data); err != nil {
						return err
					}
				}
				return nil
			})}
	}
	return group("service", "Services framework (micro)", run,
		discover("ls", "PING", "Find running service instances"),
		discover("info", "INFO", "Show endpoints"),
		discover("stats", "STATS", "Show request counts and latency"))
}

func printRaw(data []byte) error {
	var b bytes.Buffer
	if err := json.Indent(&b, data, "", "  "); err != nil {
		return err
	}
	fmt.Println(b.String())
	return nil
}

func monitorCmd() *cobra.Command {
	var base string
	c := &cobra.Command{
		Use:       "monitor [endpoint]",
		Short:     "Query the HTTP monitoring port: varz, connz, subsz, jsz, accountz, routez, leafz, gatewayz, healthz",
		Example:   "  natsplay monitor connz\n  natsplay monitor 'jsz?streams=true'",
		Args:      cobra.MaximumNArgs(1),
		ValidArgs: []string{"varz", "connz", "subsz", "jsz", "accountz", "routez", "leafz", "gatewayz", "healthz"},
		RunE: func(cmd *cobra.Command, args []string) error {
			path := "varz"
			if len(args) == 1 {
				path = args[0]
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 5*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(base, "/")+"/"+strings.TrimPrefix(path, "/"), nil)
			if err != nil {
				return err
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				return err
			}
			if resp.StatusCode != http.StatusOK {
				return fmt.Errorf("%s: %s", req.URL, resp.Status)
			}
			return printRaw(body)
		},
	}
	c.Flags().StringVar(&base, "http", playground.DefaultEndpoints.HTTP, "monitoring URL")
	return c
}

func eventsCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "events",
		Short: "Follow client connects, disconnects and auth errors (system account)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if conn.user == "" && conn.creds == "" && conn.nkey == "" {
				conn.user = "sys"
			}
			return withConn(func(ctx context.Context, nc *nats.Conn, _ []string) error {
				for _, s := range []string{"$SYS.ACCOUNT.*.CONNECT", "$SYS.ACCOUNT.*.DISCONNECT", "$SYS.SERVER.*.CLIENT.AUTH.ERR"} {
					if _, err := nc.Subscribe(s, printEvent); err != nil {
						return err
					}
				}
				fmt.Println("waiting for events (Ctrl-C to stop)")
				<-ctx.Done()
				return nil
			})(cmd, args)
		},
	}
}

func printEvent(m *nats.Msg) {
	var ev struct {
		Client struct {
			Name, Host, User, Lang string
			Account                string `json:"acc"`
		} `json:"client"`
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(m.Data, &ev); err != nil {
		fmt.Println(m.Subject, err)
		return
	}
	kind := m.Subject[strings.LastIndex(m.Subject, ".")+1:]
	if kind == "ERR" {
		kind = "AUTH ERROR"
	}
	fmt.Printf("[%s] %-10s account=%s user=%s name=%q lang=%s host=%s %s\n", time.Now().Format("15:04:05"),
		kind, ev.Client.Account, ev.Client.User, ev.Client.Name, ev.Client.Lang, ev.Client.Host, ev.Reason)
}
