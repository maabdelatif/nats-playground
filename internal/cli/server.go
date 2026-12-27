package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/spf13/cobra"

	"nats-playground/internal/demo"
	"nats-playground/internal/playground"
)

func serverCmd() *cobra.Command {
	var bind, store, config string
	var debug, trace, printConfig bool
	c := &cobra.Command{
		Use:   "server",
		Short: "Run the playground NATS server (no installation needed)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if printConfig {
				fmt.Print(playground.Config)
				return nil
			}
			var opts *server.Options
			var err error
			if config == "" {
				opts, err = playground.Options(bind, store)
			} else {
				opts, err = server.ProcessConfigFile(config)
			}
			if err != nil {
				return err
			}
			opts.NoSigs = true // Ctrl-C is handled here
			opts.Debug, opts.Trace = opts.Debug || debug || trace, opts.Trace || trace
			s, err := playground.Start(opts, true)
			if err != nil {
				return err
			}
			if config == "" {
				ep := playground.DefaultEndpoints
				fmt.Printf("\n  Playground is up. Data is stored in %s\n"+
					"    NATS       %s\n    WebSocket  %s\n    MQTT       %s\n    Monitoring %s\n"+
					"  In another terminal try: natsplay demo\n\n", store, ep.NATS, ep.WebSocket, ep.MQTT, ep.HTTP)
			}
			<-cmd.Context().Done()
			s.Shutdown()
			s.WaitForShutdown()
			return nil
		},
	}
	f := c.Flags()
	f.StringVar(&bind, "bind", "127.0.0.1", "address to listen on (the playground passwords are public: avoid 0.0.0.0)")
	f.StringVar(&store, "store", "data", "JetStream storage directory")
	f.StringVarP(&config, "config", "c", "", "use your own nats-server config file")
	f.BoolVarP(&debug, "debug", "D", false, "debug logging")
	f.BoolVarP(&trace, "trace", "V", false, "log every protocol message")
	f.BoolVar(&printConfig, "print-config", false, "print the built-in config and exit")
	return c
}

func demoCmd() *cobra.Command {
	ep := playground.DefaultEndpoints
	var embedded, pause bool
	c := &cobra.Command{
		Use:   "demo [name...|all]",
		Short: "Run narrated, self-checking feature demos (no name: list them)",
		ValidArgsFunction: func(*cobra.Command, []string, string) ([]string, cobra.ShellCompDirective) {
			names := []string{"all"}
			for _, d := range demo.All {
				names = append(names, d.Name)
			}
			return names, cobra.ShellCompDirectiveNoFileComp
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) == 0 {
				listDemos()
				return nil
			}
			var run []demo.Demo
			for _, a := range args {
				if a == "all" {
					run = append(run, demo.All...)
					continue
				}
				d, ok := demo.Find(a)
				if !ok {
					return fmt.Errorf("unknown demo %q; run 'natsplay demo' for the list", a)
				}
				run = append(run, d)
			}
			ep.NATS = conn.url
			if embedded {
				dir, err := os.MkdirTemp("", "natsplay-")
				if err != nil {
					return err
				}
				defer os.RemoveAll(dir)
				s, addrs, err := playground.StartEphemeral(dir)
				if err != nil {
					return err
				}
				defer func() { s.Shutdown(); s.WaitForShutdown() }()
				ep = addrs
			}
			return runDemos(cmd.Context(), run, ep, pause)
		},
	}
	f := c.Flags()
	f.BoolVarP(&embedded, "embedded", "e", false, "run against a temporary in-process server")
	f.BoolVarP(&pause, "pause", "p", false, "wait for Enter before each step")
	f.StringVar(&ep.HTTP, "http", ep.HTTP, "monitoring URL")
	f.StringVar(&ep.WebSocket, "ws", ep.WebSocket, "WebSocket URL")
	f.StringVar(&ep.MQTT, "mqtt", ep.MQTT, "MQTT URL")
	return c
}

func runDemos(ctx context.Context, run []demo.Demo, ep playground.Endpoints, pause bool) error {
	color := false
	if st, err := os.Stdout.Stat(); err == nil {
		color = st.Mode()&os.ModeCharDevice != 0 && os.Getenv("NO_COLOR") == ""
	}
	var errs []error
	start := time.Now()
	for _, d := range run {
		if ctx.Err() != nil {
			return errors.New("interrupted")
		}
		env := &demo.Env{Context: ctx, Endpoints: ep, Out: os.Stdout, Color: color, Pause: pause}
		if err := demo.Run(env, d); err != nil {
			fmt.Printf("  ✘ %s\n", explain(err))
			errs = append(errs, err)
		}
	}
	fmt.Printf("\n%d of %d demos passed in %v\n", len(run)-len(errs), len(run), time.Since(start).Round(100*time.Millisecond))
	return errors.Join(errs...)
}

func listDemos() {
	last := ""
	for _, d := range demo.All {
		if d.Group != last {
			fmt.Printf("\n%s\n", d.Group)
			last = d.Group
		}
		mark := " "
		if d.OwnServer {
			mark = "*"
		}
		fmt.Printf("  %-12s%s %s\n", d.Name, mark, d.Summary)
	}
	fmt.Print("\n* starts its own private servers, the others use the playground server\n\n" +
		"Run some:   natsplay demo pubsub kv\nStep by step: natsplay demo --pause acks\nEverything, without a running server: natsplay demo --embedded all\n")
}
