package server

import (
	"context"
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

const batchDocker = `case "$*" in
"ps -aq --filter label=deplo.slug") printf 'a1\nb1\nb2\n' ;;
"ps -aq --filter label=deplo.slug="*) printf 'a1\n' ;;
"inspect -f {\"id\""*) shift 3; for id; do
  case $id in a*) slug=alpha ;; b*) slug=beta ;; esac
  echo "{\"id\":\"$id\",\"name\":\"/$id\",\"slug\":\"$slug\",\"status\":\"running\",\"created\":\"2026-01-01T00:00:00Z\",\"startedAt\":\"2026-01-01T00:00:00Z\",\"health\":\"healthy\",\"ip\":\"10.0.0.2 \"}"; done ;;
esac`

// A server of forty Apps ran sixteen docker commands a second for this, all day.
func TestWatcher_asksDockerOnceForEveryApp(t *testing.T) {
	calls := dockerOnPath(t, batchDocker)
	w := newRestartWatcher(t.TempDir())
	w.listAll = sampleApps
	probed := map[string]bool{}
	w.probe = func(_ context.Context, _ *pb.RestartRule, c readySample) bool { probed[c.id] = true; return true }
	w.release("alpha", httpRule(), true)
	w.release("beta", httpRule(), true)
	w.tick(context.Background())
	if len(probed) != 3 {
		t.Fatalf("probed %v, want every container of both apps", probed)
	}
	if got := calls(); len(got) != 2 {
		t.Fatalf("want one listing and one inspect for both apps, got %d calls:\n%v", len(got), got)
	}
}

func TestWatcher_asksForEachAppWhenDockerDoesNotListThemAll(t *testing.T) {
	h := &fakeHost{now: rt0.Add(10 * time.Minute), containers: []readySample{web(rt0)}}
	w := newWatcherOn(t, h)
	asked := 0
	w.listAll = func(context.Context) map[string][]readySample { asked++; return nil }
	w.release("web", httpRule(), true)
	runTicks(w, h, 3)
	if len(h.restarted) != 1 || asked != 3 {
		t.Fatalf("restarted %v after %d listings, want one restart and one listing per tick", h.restarted, asked)
	}
}

func TestWatcher_aMissOnAContainerThatChangedSinceTheListingDoesNotCount(t *testing.T) {
	h := &fakeHost{now: rt0.Add(10 * time.Minute), containers: []readySample{web(rt0)}}
	w := newWatcherOn(t, h)
	stale := web(rt0)
	w.listAll = func(context.Context) map[string][]readySample { return map[string][]readySample{"web": {stale}} }
	w.release("web", httpRule(), true)
	h.containers = []readySample{web(rt0.Add(5 * time.Minute))}
	runTicks(w, h, 5)
	if len(h.restarted) != 0 {
		t.Fatalf("an app that restarted since the listing was restarted again: %v", h.restarted)
	}
	h.containers = []readySample{stale}
	runTicks(w, h, 3)
	if len(h.restarted) != 1 {
		t.Fatalf("a hung app was not restarted: %v", h.restarted)
	}
}

// One container Docker hangs on ran the shared inspect into its deadline, and no app was looked at any more.
func TestWatcher_oneStuckContainerLeavesTheOtherAppsWatched(t *testing.T) {
	// Killed like a call past its deadline, whenever the stuck container is asked about.
	dockerOnPath(t, `case "$*" in *b2*) kill -9 $$ ;; "ps -aq --filter label=deplo.slug=beta") printf 'b1\nb2\n'; exit ;; esac
`+batchDocker)
	if all := sampleApps(context.Background()); all != nil {
		t.Fatalf("a call cut short answered %v, want no answer", all)
	}
	w := newRestartWatcher(t.TempDir())
	w.listAll = sampleApps
	probed := map[string]bool{}
	w.probe = func(_ context.Context, _ *pb.RestartRule, c readySample) bool { probed[c.id] = true; return true }
	w.release("alpha", httpRule(), true)
	w.release("beta", httpRule(), true)
	w.tick(context.Background())
	if !probed["a1"] {
		t.Fatal("an app was not watched because another one's container is stuck")
	}
}

func TestWatcher_aMissCountsWhenTheContainerRestartedOnlyAfterIt(t *testing.T) {
	h := &fakeHost{now: rt0.Add(10 * time.Minute), containers: []readySample{web(rt0)}}
	w := newWatcherOn(t, h)
	c := web(rt0)
	asked := rt0.Add(20 * time.Minute)
	for _, tc := range []struct {
		name    string
		started time.Time
		want    bool
	}{
		{"same start", rt0, true},
		{"restarted before the probe", asked.Add(-time.Second), false},
		{"restarted while the probe waited", asked.Add(time.Second), true},
	} {
		h.containers = []readySample{web(tc.started)}
		if got := w.unchanged(context.Background(), "web", httpRule(), c, asked); got != tc.want {
			t.Errorf("%s: counts = %v, want %v", tc.name, got, tc.want)
		}
	}
	h.containers = []readySample{web(rt0)}
	h.containers[0].health = "starting"
	if !w.unchanged(context.Background(), "web", httpRule(), c, asked) {
		t.Error("Docker's own health decided a miss of the App's HTTP check")
	}
}
