package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// The panel reads the stack file back: one that never came up was taken for the running one, so nothing retried it.
func TestReroute_aFailedOnePutsTheStackFileBack(t *testing.T) {
	dockerOnPath(t, `case "$*" in *" up "*) echo boom >&2; exit 1 ;; esac
exit 0`)
	s := New(t.TempDir(), t.TempDir(), "/", "")
	const before = "services:\n  web:\n    image: nginx:1\n"
	mustWrite(t, s.stackPath("shop"), before)
	res, err := s.Reroute(t.Context(), &pb.RerouteRequest{Slug: "shop", Network: testNetwork,
		ComposeYaml: "services:\n  web:\n    image: nginx:2\n"})
	if err != nil || res.GetOk() || !strings.Contains(res.GetError(), "boom") {
		t.Fatalf("want compose's failure, got %+v (%v)", res, err)
	}
	if got, _ := os.ReadFile(s.stackPath("shop")); string(got) != before {
		t.Fatalf("stack file = %q, want the one that runs", got)
	}
}

// A stack with no variables lost its relative configs, secrets and env files on its first reroute.
func TestReroute_noVariablesKeepsTheProjectFolder(t *testing.T) {
	argv := dockerOnPath(t, "exit 0")
	s := New(t.TempDir(), t.TempDir(), "/", "")
	root := s.filesRoot("shop")
	mustWrite(t, filepath.Join(root, ".env"), "GONE=1\n")
	res, err := s.Reroute(t.Context(), &pb.RerouteRequest{Slug: "shop", Network: testNetwork,
		ComposeYaml: "services:\n  web:\n    image: nginx\n"})
	if err != nil || !res.GetOk() {
		t.Fatalf("reroute: %+v (%v)", res, err)
	}
	if got := strings.Join(argv(), "\n"); !strings.Contains(got, "--project-directory "+root+" --env-file /dev/null up ") {
		t.Fatalf("compose looks for the stack's files elsewhere:\n%s", got)
	}
}

func TestStopLimit_givesEachServiceItsGracePeriod(t *testing.T) {
	for yaml, want := range map[string]time.Duration{
		"":                                  time.Minute,
		"services:\n  web:\n    image: x\n": time.Minute,
		"services:\n  web:\n    stop_grace_period: 1m30s\n  db:\n    stop_grace_period: 2m\n":                        4*time.Minute + 30*time.Second,
		"services:\n  web:\n    stop_grace_period: ${GRACE}\n  db:\n    stop_grace_period: 90s\n    labels: [a=b]\n": 2*time.Minute + 30*time.Second,
		"services:\n  web:\n    stop_grace_period: 9999h\n":                                                          maxStopWait,
	} {
		if got := stopLimit(yaml); got != want {
			t.Errorf("stopLimit(%q) = %s, want %s", yaml, got, want)
		}
	}
}

func TestDefaultBuildTmp_isOnTheDataDisk(t *testing.T) {
	if got := DefaultBuildTmp("/data/stacks", ""); got != "/data/build-tmp" {
		t.Errorf("next to the stacks: %q", got)
	}
	if got := DefaultBuildTmp("/data/stacks", "/srv"); got != "/srv/build-tmp" {
		t.Errorf("under the data root: %q", got)
	}
}
