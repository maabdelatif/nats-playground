// Package demo contains narrated, self-checking demonstrations of NATS features.
//
// Every demo creates its own resources (prefixed DEMO_ / demo.), verifies what
// it claims with Expect, and cleans up. Demos therefore double as tests.
package demo

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"nats-playground/internal/playground"
)

// Demo is one runnable demonstration.
type Demo struct {
	Group, Name, Summary string
	// OwnServer demos start private in-process servers and do not need the
	// playground server.
	OwnServer bool
	Run       func(*Env)
}

// All lists every demo, JetStream first, each group in teaching order.
var All = concat(jetstreamDemos, storeDemos, coreDemos, serviceDemos, securityDemos, topologyDemos, opsDemos)

func concat(groups ...[]Demo) (out []Demo) {
	for _, g := range groups {
		out = append(out, g...)
	}
	return out
}

// Find returns the demo with the given name.
func Find(name string) (Demo, bool) {
	for _, d := range All {
		if d.Name == name {
			return d, true
		}
	}
	return Demo{}, false
}

// Env is what a demo gets to work with.
type Env struct {
	context.Context
	playground.Endpoints
	Out   io.Writer
	Color bool
	Pause bool // wait for Enter before each step

	cleanups []func()
}

// failure is the panic value used by check/must/Expect, recovered in Run.
type failure struct{ err error }

// Run executes a demo and always runs its cleanups.
func Run(base *Env, d Demo) (err error) {
	run := *base // background goroutines may outlive the demo, so never share it
	e := &run
	defer func() {
		r := recover()
		for i := len(e.cleanups) - 1; i >= 0; i-- {
			e.cleanups[i]()
		}
		if r != nil {
			f, ok := r.(failure)
			if !ok {
				panic(r)
			}
			err = fmt.Errorf("demo %s: %w", d.Name, f.err)
		}
	}()
	ctx, cancel := context.WithTimeout(e.Context, 60*time.Second)
	if e.Pause {
		cancel()
		ctx, cancel = context.WithCancel(e.Context)
	}
	defer cancel()
	if _, ok := e.Out.(*syncWriter); !ok {
		e.Out = &syncWriter{w: e.Out}
	}
	e.Context = ctx

	fmt.Fprintf(e.Out, "\n%s\n%s\n", e.paint("1;36", "━━ "+d.Name+" ━━"), d.Summary)
	d.Run(e)
	return nil
}

// syncWriter lets message callbacks and the demo print concurrently.
type syncWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

// check and must abort the demo on error. They may only be called from the
// demo's own goroutine, never from message callbacks.
func check(err error) {
	if err != nil {
		panic(failure{err})
	}
}

func must[T any](v T, err error) T {
	check(err)
	return v
}

func (e *Env) paint(code, s string) string {
	if !e.Color {
		return s
	}
	return "\x1b[" + code + "m" + s + "\x1b[0m"
}

// Step announces the next thing the demo does.
func (e *Env) Step(format string, a ...any) {
	fmt.Fprintf(e.Out, "\n%s\n", e.paint("1;33", "▸ "+fmt.Sprintf(format, a...)))
	if e.Pause {
		fmt.Fprint(e.Out, e.paint("2", "  [Enter] "))
		_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
	}
}

// Say prints one line of output. It is safe to call from callbacks.
func (e *Env) Say(format string, a ...any) {
	fmt.Fprintf(e.Out, "    %s\n", fmt.Sprintf(format, a...))
}

// Expect prints a verified claim, or aborts the demo if it does not hold.
func (e *Env) Expect(ok bool, format string, a ...any) {
	msg := fmt.Sprintf(format, a...)
	if !ok {
		panic(failure{fmt.Errorf("expected: %s", msg)})
	}
	fmt.Fprintf(e.Out, "  %s %s\n", e.paint("32", "✔"), msg)
}

// Defer registers a cleanup.
func (e *Env) Defer(f func()) { e.cleanups = append(e.cleanups, f) }

// Connect opens a connection to the playground server.
func (e *Env) Connect(opts ...nats.Option) *nats.Conn { return e.ConnectTo(e.NATS, opts...) }

// ConnectTo opens a connection to any server and closes it after the demo.
func (e *Env) ConnectTo(url string, opts ...nats.Option) *nats.Conn {
	nc := must(nats.Connect(url, append([]nats.Option{nats.Name("natsplay-demo")}, opts...)...))
	e.Defer(nc.Close)
	return nc
}

// JetStream connects to the playground and returns a JetStream context.
func (e *Env) JetStream() (*nats.Conn, jetstream.JetStream) {
	nc := e.Connect()
	return nc, must(jetstream.New(nc))
}

// Stream (re)creates a stream and removes it after the demo.
func (e *Env) Stream(js jetstream.JetStream, cfg jetstream.StreamConfig) jetstream.Stream {
	_ = js.DeleteStream(e, cfg.Name) // left over from an interrupted run
	s := must(js.CreateStream(e, cfg))
	e.Defer(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = js.DeleteStream(ctx, cfg.Name)
	})
	return s
}

// TempDir returns a directory that is removed after the demo.
func (e *Env) TempDir() string {
	dir := must(os.MkdirTemp("", "natsplay-"))
	e.Defer(func() { _ = os.RemoveAll(dir) })
	return dir
}

// Server starts a private in-process server from NATS config text.
func (e *Env) Server(conf string) *server.Server {
	s := must(playground.Start(must(playground.Parse(conf)), false))
	e.Defer(func() { s.Shutdown(); s.WaitForShutdown() })
	return s
}

// freePort asks the kernel for a port that is currently unused.
func freePort() int {
	l := must(net.Listen("tcp", "127.0.0.1:0"))
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// waitFor polls until ok returns true or the timeout passes.
func waitFor(timeout time.Duration, ok func() bool) bool {
	for deadline := time.Now().Add(timeout); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if ok() {
			return true
		}
	}
	return ok()
}

// fetch pulls up to n messages, giving up after wait.
func fetch(c jetstream.Consumer, n int, wait time.Duration, opts ...jetstream.FetchOpt) []jetstream.Msg {
	batch := must(c.Fetch(n, append([]jetstream.FetchOpt{jetstream.FetchMaxWait(wait)}, opts...)...))
	var out []jetstream.Msg
	for m := range batch.Messages() {
		out = append(out, m)
	}
	check(batch.Error())
	return out
}

// next returns the next message of a synchronous subscription.
func next(s *nats.Subscription) *nats.Msg { return must(s.NextMsg(3 * time.Second)) }

// silent reports whether nothing arrives on s for a moment.
func silent(s *nats.Subscription) bool {
	_, err := s.NextMsg(200 * time.Millisecond)
	return err == nats.ErrTimeout
}

func indent(s string) string { return strings.ReplaceAll(strings.TrimSpace(s), "\n", "\n    ") }
