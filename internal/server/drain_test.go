package server

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// drainDocker is a host where a deploy replaces web (w1) and leaves api (a1) alone, both routed and healthy; the
// stand-in's copies are n1 and n2. compose says so in a dry run, the way it prints it.
func drainDocker(t *testing.T, interval time.Duration, extra string) func() []string {
	t.Helper()
	was := drainSettle
	drainSettle = 0
	t.Cleanup(func() { drainSettle = was })
	row := `{"id":"$id","labels":{"traefik.enable":"true"},"check":{"Interval":` + strconv.FormatInt(int64(interval), 10) + `},"health":"healthy"}`
	return dockerOnPath(t, `case "$*" in
`+extra+`
"compose --dry-run "*) printf ' Container deplo-shop-api-1 Running \n Container w1 Recreate \n Container w1 Recreated \n' >&2 ;;
"ps "*"label=com.docker.compose.project=deplo-shop_next"*) printf 'n1\nn2\n' ;;
"ps "*"label=com.docker.compose.project=deplo-shop"*) printf 'w1\na1\n' ;;
"inspect -f {\"id\":{{json .Id}},\"labels\""*) shift 3; for id; do echo "`+strings.ReplaceAll(row, `"`, `\"`)+`"; done ;;
"inspect -f {{.Id}} {{json .State.StartedAt}}"*) shift 3; for id; do echo "$id \"2026-01-01T00:00:00.123456789Z\""; done ;;
"inspect -f {{json .Config.Labels}} "*) shift 3; for id; do echo '{"traefik.enable":"true"}'; done ;;
"inspect -f {\"id\""*) shift 3; for id; do echo "{\"id\":\"$id\",\"name\":\"/$id\",\"project\":\"deplo-shop\",\"service\":\"web\",\"status\":\"running\",\"restarts\":0,\"created\":\"2026-01-01T00:00:00Z\",\"startedAt\":\"2026-01-01T00:00:00Z\",\"pid\":0,\"exitCode\":0,\"oomKilled\":false,\"health\":\"healthy\",\"restartPolicy\":\"unless-stopped\",\"ip\":\"10.0.0.2 \"}"; done ;;
"ps "*"label=deplo.slug="*) printf 'w1\na1\n' ;;
"image inspect "*) echo null ;;
*" config --images"*) echo acme/web:2 ;;
*" config --format json"*) echo '{"services":{}}' ;;
esac
exit 0`)
}

const proxyRead = "run --name deplo-helper-"

func TestDrain_visitorsLeaveEachCopyBeforeItStops(t *testing.T) {
	calls := drainDocker(t, 30*time.Second, "")
	s := New(t.TempDir(), t.TempDir(), "/", "")
	if res := lateDeploy(t, s, stackRequest()); !res.GetReady() {
		t.Fatalf("deploy failed: %q", res.GetError())
	}
	got := calls()
	next := func(from int, parts ...string) int {
		t.Helper()
		i := callAt(got[from:], parts...)
		if i < 0 {
			t.Fatalf("no %q after call %d in:\n%s", parts, from, strings.Join(got, "\n"))
		}
		return from + i
	}
	at := next(0, "pause w1")
	at = next(at, "unpause w1")
	at = next(at, proxyRead)
	at = next(at, stackLiveUp, " up -d")
	for _, id := range []string{"n1", "n2"} {
		at = next(at, "pause "+id)
		at = next(at, "unpause "+id)
	}
	at = next(at, proxyRead)
	next(at, stackStandInUp, " down")
	// compose keeps api and may wait on its health: taking it out would fail the deploy.
	if slices.Contains(got, "pause a1") {
		t.Fatalf("a container compose keeps was taken out:\n%s", strings.Join(got, "\n"))
	}
	if left, _ := filepath.Glob(filepath.Join(s.holdJournalDir(), "*")); len(left) != 0 {
		t.Fatalf("journal left behind: %v", left)
	}
}

func TestDrain_aQuickCheckNeverPutsTheContainerBack(t *testing.T) {
	calls := drainDocker(t, 100*time.Millisecond, "")
	release := New(t.TempDir(), t.TempDir(), "/", "").drain([]string{"w1"}, quietEmitter())
	time.Sleep(time.Second)
	release()
	count := func() (n int) {
		for _, c := range calls() {
			if c == "pause w1" {
				n++
			}
		}
		return n
	}
	held := count()
	if held < 4 {
		t.Fatalf("held out %d times in a second, with a check every 100 ms", held)
	}
	time.Sleep(300 * time.Millisecond)
	if count() != held {
		t.Fatal("still taking the container out after its release")
	}
}

// A pause that timed out may still have worked, so it is undone whatever docker answered.
func TestDrain_aPauseThatFailedIsUndoneToo(t *testing.T) {
	calls := drainDocker(t, time.Hour, `"pause w1") echo "context deadline exceeded" >&2; exit 1 ;;`)
	New(t.TempDir(), t.TempDir(), "/", "").drain([]string{"w1"}, quietEmitter())()
	if got := calls(); callAt(got, "unpause w1") < 0 {
		t.Fatalf("left paused:\n%s", strings.Join(got, "\n"))
	}
}

// What a restart left behind serves an unconfirmed release, so it goes at once.
func TestDrain_aStartingAgentDoesNotWait(t *testing.T) {
	calls := drainDocker(t, time.Hour, "")
	dir := t.TempDir()
	mustWrite(t, filepath.Join(dir, "shop"+standInSuffix+".yml"), "services: {}\n")
	New(dir, t.TempDir(), "/", "")
	waitWithin(t, 10*time.Second, "the leftover to go", func() bool {
		return !isFile(filepath.Join(dir, "shop"+standInSuffix+".yml"))
	})
	if got := calls(); callAt(got, "pause ") >= 0 || callAt(got, stackStandInUp, " down") < 0 {
		t.Fatalf("want the leftover taken down with no drain:\n%s", strings.Join(got, "\n"))
	}
}

func TestDrain_leavesAloneWhatComposeStartedAgain(t *testing.T) {
	calls := drainDocker(t, 100*time.Millisecond, `"inspect -f {{.Id}} {{json .State.StartedAt}}"*) echo 'w1 "2999-01-01T00:00:00Z"' ;;`)
	New(t.TempDir(), t.TempDir(), "/", "").drain([]string{"w1"}, quietEmitter())()
	if got := calls(); callAt(got, "pause w1") >= 0 {
		t.Fatalf("paused a container that started after the drain began:\n%s", strings.Join(got, "\n"))
	}
}

// Nothing to take out: no visitors reach it, or no health check can say so. Stopping it is all there is to do.
func TestDrain_skipsWhatTheProxyDoesNotServeOrCannotSkip(t *testing.T) {
	for name, row := range map[string]string{
		"not routed": `{"id":"w1","labels":{"traefik.enable":"false"},"check":null,"health":"healthy"}`,
		"no check":   `{"id":"w1","labels":{"traefik.enable":"true"},"check":null,"health":""}`,
		"starting":   `{"id":"w1","labels":{"traefik.enable":"true"},"check":{"Interval":1000000000},"health":"starting"}`,
	} {
		t.Run(name, func(t *testing.T) {
			calls := drainDocker(t, time.Second, `"inspect -f {\"id\":{{json .Id}},\"labels\""*) echo '`+row+`' ;;`)
			New(t.TempDir(), t.TempDir(), "/", "").drain([]string{"w1"}, quietEmitter())()
			if got := calls(); callAt(got, "pause w1") >= 0 || callAt(got, proxyRead) >= 0 {
				t.Fatalf("drained:\n%s", strings.Join(got, "\n"))
			}
		})
	}
}

// The agent dies between a pause and its unpause: the next run finds the container in the journal and resumes it.
func TestDrain_aContainerIsInTheJournalWhileItIsPaused(t *testing.T) {
	dir := t.TempDir()
	calls := drainDocker(t, time.Hour, `"pause w1") cat `+dir+`/backup-holds/*.json > `+dir+`/seen ;;`)
	s := New(t.TempDir(), t.TempDir(), "/", dir)
	s.drain([]string{"w1"}, quietEmitter())()
	if b, _ := os.ReadFile(filepath.Join(dir, "seen")); string(b) != `["w1"]` {
		t.Fatalf("journal during the pause = %q; calls:\n%s", b, strings.Join(calls(), "\n"))
	}
}

func quietEmitter() *emitter { return &emitter{send: func(*pb.DeployEvent) error { return nil }} }
