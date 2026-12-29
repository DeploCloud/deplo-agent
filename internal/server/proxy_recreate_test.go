package server

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// c39: a recreated proxy refused new visitors for the 10 s Docker gives the old one to drain: 3 s now.
func TestBringUpTraefik_theOldProxyDrainsThreeSeconds(t *testing.T) {
	argv := dockerOnPath(t, "")
	dir := t.TempDir()
	path := filepath.Join(dir, "docker-compose.yml")
	if err := os.WriteFile(path, []byte("services: {traefik: {image: traefik}}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	s := New(t.TempDir(), t.TempDir(), "/", t.TempDir())
	_ = s.bringUpTraefik(context.Background(), path, false)
	cleared := false
	for _, l := range argv() {
		cleared = cleared || l == "compose -f "+path+" rm -f"
		if strings.HasPrefix(l, "compose -f "+path+" up") {
			if !cleared {
				t.Error("what a cut recreate left behind is still there")
			}
			if !strings.HasSuffix(l, "--timeout 3") {
				t.Fatalf("the proxy is recreated with %q", l)
			}
			return
		}
	}
	t.Fatalf("no recreate in %v", argv())
}

// c39: the proxy stopped to change its certificate store turned new visitors away for 11 s while it drained.
func TestStopProxy_drainsThreeSeconds(t *testing.T) {
	argv := dockerOnPath(t, "")
	_ = stopProxy(context.Background())
	if got := strings.Join(argv(), "\n"); got != "stop -t 3 "+traefikContainer {
		t.Fatalf("the proxy is stopped with %q", got)
	}
}

// A tunnel connector added beside the proxy took the panel and every app down while the proxy was recreated.
func TestBringUpTraefik_recreatesTheProxyOnlyWhenItChanged(t *testing.T) {
	const proxy = "services:\n  traefik: {image: traefik}\n"
	const connector = "  deplo-dns-tunnel-x: {image: cloudflared, environment: [TUNNEL_TOKEN=a]}\n"
	cases := []struct {
		name, was, now string
		recreate       bool
	}{
		{"connector added", proxy, proxy + connector, false},
		{"connector removed", proxy + connector, proxy, false},
		{"proxy changed", proxy, "services:\n  traefik: {image: traefik, command: [--x]}\n", true},
		{"certificates changed", proxy, proxy + "configs:\n  c: {content: x}\n", true},
		{"no previous stack", "", proxy, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			argv := dockerOnPath(t, "")
			path := filepath.Join(t.TempDir(), "docker-compose.yml")
			if c.was != "" {
				if err := os.WriteFile(path+".bak", []byte(c.was), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(path, []byte(c.now), 0o600); err != nil {
				t.Fatal(err)
			}
			s := New(t.TempDir(), t.TempDir(), "/", t.TempDir())
			_ = s.bringUpTraefik(context.Background(), path, false)
			got := strings.Contains(strings.Join(argv(), "\n"), "--force-recreate")
			if got != c.recreate {
				t.Fatalf("force-recreate %v, want %v: %v", got, c.recreate, argv())
			}
		})
	}
}

func TestLastLine_isTheReasonAfterTheProgress(t *testing.T) {
	if got := lastLine(" Container a Stopping \nError: port 80 is taken\n"); got != "Error: port 80 is taken" {
		t.Fatalf("got %q", got)
	}
}
