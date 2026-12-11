package server

import (
	"context"
	"strings"
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// startDeploy drives req as Deploy does, under id, and returns its record.
func startDeploy(s *Service, id string, req *pb.DeployRequest) *inflight {
	ctx, cancel := context.WithCancel(context.Background())
	f := newInflight(cancel)
	s.mu.Lock()
	s.deploys[id] = f
	s.mu.Unlock()
	go s.driveDeploy(ctx, id, req, "", f)
	return f
}

func resultOf(t *testing.T, f *inflight, within time.Duration) *pb.DeployResult {
	t.Helper()
	end := time.Now().Add(within)
	for {
		f.mu.Lock()
		for _, ev := range f.events {
			if r := ev.GetResult(); r != nil {
				f.mu.Unlock()
				return r
			}
		}
		f.mu.Unlock()
		if time.Now().After(end) {
			t.Fatalf("no result within %s", within)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A "Stop build" used to mark the deployment canceled while the server agent went on and put it live.
func TestCancelDeploy_stopsADeployBeforeItGoesLive(t *testing.T) {
	argv := dockerOnPath(t, `case "$*" in "pull "*) exec sleep 30 ;; esac`)
	s := New(t.TempDir(), t.TempDir(), "/", "")
	const id = "deplo-agent-test-cancel"
	f := startDeploy(s, id, &pb.DeployRequest{
		DeployId: id, Slug: id, ImageRef: "deplo-agent-test-img:1", PullImage: true,
		SourceKind: pb.SourceKind_SOURCE_KIND_IMAGE, BuildKind: pb.BuildKind_BUILD_KIND_NONE,
		ComposeYaml: "services: {}\n", Network: testNetwork, ReadyTimeoutMs: 1,
	})
	waitWithin(t, 10*time.Second, "the pull to start", func() bool {
		return strings.Contains(strings.Join(argv(), "\n"), "pull deplo-agent-test-img:1")
	})

	res, err := s.CancelDeploy(context.Background(), &pb.CancelDeployRequest{DeployId: id})
	if err != nil || !res.GetFound() {
		t.Fatalf("CancelDeploy = %v, %v; want found", res, err)
	}
	r := resultOf(t, f, 15*time.Second)
	if r.GetReady() || r.GetError() != deployCanceled {
		t.Fatalf("result = %+v, want not ready and %q", r, deployCanceled)
	}
	for _, a := range argv() {
		if strings.Contains(a, " up ") {
			t.Fatalf("a canceled deploy still brought its stack up: %q", a)
		}
	}
}

func TestCancelDeploy_aDeployThatIsNotRunningIsNotFound(t *testing.T) {
	s := New(t.TempDir(), t.TempDir(), "/", "")
	res, err := s.CancelDeploy(context.Background(), &pb.CancelDeployRequest{DeployId: "nothing"})
	if err != nil || res.GetFound() {
		t.Fatalf("CancelDeploy of an unknown deploy = %v, %v", res, err)
	}

	f := newInflight(func() {})
	f.append(&pb.DeployEvent{Event: &pb.DeployEvent_Result{Result: &pb.DeployResult{Ready: true}}})
	s.deploys["done"] = f
	if res, _ := s.CancelDeploy(context.Background(), &pb.CancelDeployRequest{DeployId: "done"}); res.GetFound() {
		t.Fatal("a finished deploy was reported as canceled")
	}
}

// Once compose up starts, a cancel changes nothing: a stack is never left half switched.
func TestCancelDeploy_aDeployGoingLiveFinishes(t *testing.T) {
	argv := dockerOnPath(t, `case "$*" in *" up "*) sleep 1 ;; esac`)
	s := New(t.TempDir(), t.TempDir(), "/", "")
	const id = "deplo-agent-test-cancel-live"
	f := startDeploy(s, id, &pb.DeployRequest{
		DeployId: id, Slug: id, SourceKind: pb.SourceKind_SOURCE_KIND_COMPOSE,
		ComposeYaml: "services: {}\n", Network: testNetwork, ReadyTimeoutMs: 1,
	})
	waitWithin(t, 10*time.Second, "compose up to start", func() bool {
		return strings.Contains(strings.Join(argv(), "\n"), " up -d")
	})
	if _, err := s.CancelDeploy(context.Background(), &pb.CancelDeployRequest{DeployId: id}); err != nil {
		t.Fatal(err)
	}
	if r := resultOf(t, f, 15*time.Second); r.GetError() == deployCanceled {
		t.Fatalf("a deploy already going live reported %q", r.GetError())
	}
}
