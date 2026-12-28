package server

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// runningHost is a server whose docker says what runs (up) and what is there but off (off), as "id project" lines.
func runningHost(t *testing.T) (s *Service, set func(up, off string), restartDocker func(), docker func() []string) {
	t.Helper()
	dir := t.TempDir()
	was := dockerPidFile
	dockerPidFile = filepath.Join(dir, "docker.pid")
	t.Cleanup(func() { dockerPidFile = was })
	mustWrite(t, dockerPidFile, "1")
	docker = dockerOnPath(t, `case "$*" in
"ps --no-trunc"*) cat `+dir+`/up;;
"ps -aq"*) p=${*##*project=}; awk -v p="$p" '$2 == p { print $1 }' `+dir+`/off;;
esac
exit 0`)
	set = func(up, off string) {
		mustWrite(t, filepath.Join(dir, "up"), up)
		mustWrite(t, filepath.Join(dir, "off"), off)
	}
	at := time.Now()
	restartDocker = func() {
		at = at.Add(time.Hour)
		if err := os.Chtimes(dockerPidFile, at, at); err != nil {
			t.Fatal(err)
		}
	}
	stacks := t.TempDir()
	mustWrite(t, filepath.Join(stacks, "notes.yml"), "services:\n  web:\n    image: nginx\n")
	return New(stacks, t.TempDir(), "/", dir), set, restartDocker, docker
}

func composeStarts(log []string) (out []string) {
	for _, l := range log {
		if strings.HasPrefix(l, "compose") && strings.HasSuffix(l, " start") {
			out = append(out, l)
		}
	}
	return out
}

func TestRunningStacks_startsAgainWhatADockerRestartLeftOff(t *testing.T) {
	s, set, restartDocker, docker := runningHost(t)
	set("aaa deplo-notes\nbbb deplo-notes\nccc deplo-shop\n", "")
	if err := s.applyRunningStacks(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Same Docker: a container that ended by itself stays as its Compose file wants it.
	set("ccc deplo-shop\n", "aaa deplo-notes\nbbb deplo-notes\n")
	if err := s.applyRunningStacks(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := composeStarts(docker()); len(got) != 0 {
		t.Fatalf("started without a restart: %q", got)
	}

	set("aaa deplo-notes\nbbb deplo-notes\nccc deplo-shop\n", "")
	_ = s.applyRunningStacks(t.Context())
	restartDocker()
	set("ccc deplo-shop\n", "aaa deplo-notes\nbbb deplo-notes\n")
	if err := s.applyRunningStacks(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := composeStarts(docker()); len(got) != 1 || !strings.Contains(got[0], "deplo-notes") {
		t.Fatalf("started %q, want notes once", got)
	}
}

func TestRunningStacks_leavesWhatIsNoLongerThere(t *testing.T) {
	s, set, restartDocker, docker := runningHost(t)
	set("aaa deplo-notes\n", "")
	_ = s.applyRunningStacks(t.Context())
	restartDocker()
	set("", "zzz deplo-notes\n") // deployed again since, and stopped
	if err := s.applyRunningStacks(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := composeStarts(docker()); len(got) != 0 {
		t.Fatalf("started %q", got)
	}
}

func TestStopStack_isNotStartedAgainLater(t *testing.T) {
	s, _, _, _ := runningHost(t)
	s.stopLocked(t.Context(), "notes", nil)
	if len(s.running.kicks) != 1 {
		t.Fatal("a stop does not refresh what is known to run")
	}
}

func TestListRunningStacks_readsOnlyDeploStacks(t *testing.T) {
	s, set, _, _ := runningHost(t)
	_ = s
	set("bbb deplo-notes\naaa deplo-notes\nccc deplo-web_next\nddd other\neee \n", "")
	got, err := listRunningStacks(t.Context())
	if err != nil || len(got) != 1 || !slices.Equal(got["notes"], []string{"aaa", "bbb"}) {
		t.Fatalf("got %v %v", got, err)
	}
}
