package demo

import (
	"bytes"
	"os"
	"strings"
	"testing"

	"nats-playground/internal/playground"
)

// TestDemos runs every demo in parallel against one ephemeral playground.
func TestDemos(t *testing.T) {
	s, ep, err := playground.StartEphemeral(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })

	for _, d := range All {
		t.Run(d.Name, func(t *testing.T) {
			t.Parallel()
			var out bytes.Buffer
			env := &Env{Context: t.Context(), Endpoints: ep, Out: &out}
			if err := Run(env, d); err != nil {
				t.Fatalf("%v\n%s", err, out.String())
			}
		})
	}
}

// TestDocs checks that every JetStream demo has a section on the page of its
// group, and that both overviews mention it there.
func TestDocs(t *testing.T) {
	read := func(path string) string {
		b, err := os.ReadFile("../../" + path)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	readme, guide := read("README.md"), read("docs/jetstream/README.md")
	for _, d := range All {
		page, ok := strings.CutPrefix(d.Group, "JetStream: ")
		if !ok {
			continue
		}
		page += ".md"
		if !strings.Contains(read("docs/jetstream/"+page), "\n## "+d.Name+"\n") {
			t.Errorf("docs/jetstream/%s has no section for demo %s", page, d.Name)
		}
		for name, text := range map[string]string{"README.md": readme, "docs/jetstream/README.md": guide} {
			listed := false
			for line := range strings.Lines(text) {
				listed = listed || strings.Contains(line, page+")") && strings.Contains(line, "`"+d.Name+"`")
			}
			if !listed {
				t.Errorf("%s does not list demo %s next to %s", name, d.Name, page)
			}
		}
	}
}
