package server

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// atResult runs a stack deploy and calls check while its result is being sent.
func atResult(t *testing.T, s *Service, check func(*pb.DeployResult)) {
	t.Helper()
	seen := false
	s.runDeploy(context.Background(), stackRequest(), &emitter{send: func(ev *pb.DeployEvent) error {
		if r := ev.GetResult(); r != nil {
			seen = true
			check(r)
		}
		return nil
	}})
	if !seen {
		t.Fatal("the deploy sent no result")
	}
}

func TestStandInFinish_aReadyDeployAnswersBeforeItsStandInIsGone(t *testing.T) {
	calls := stackDocker(t, append(liveCopies(), standInCopies("healthy")...), "")
	s := New(t.TempDir(), t.TempDir(), "/", "")
	locked := make(chan struct{})
	atResult(t, s, func(r *pb.DeployResult) {
		if !r.GetReady() {
			t.Fatalf("deploy failed: %q", r.GetError())
		}
		got := calls()
		if live := callAt(got, stackLiveUp, " up -d"); live < 0 || callAt(got[live:], stackStandInUp, " down") >= 0 {
			t.Fatalf("want the live stack replaced and the stand-in still there; got:\n%s", strings.Join(got, "\n"))
		}
		if !standInLeaves("/deplo-shop_next-web_next-1") {
			t.Fatal("a stand-in on its way out still counts as a copy of the app")
		}
		go func() {
			defer close(locked)
			defer s.lockStack("shop")()
			if _, err := os.Stat(s.stackPath("shop" + standInSuffix)); !os.IsNotExist(err) {
				t.Errorf("a stop, a delete or the next deploy got the stack before its stand-in was gone: %v", err)
			}
		}()
		time.Sleep(50 * time.Millisecond)
	})
	<-locked
	got := calls()
	if callAt(got[callAt(got, stackLiveUp, " up -d"):], stackStandInUp, " down") < 0 {
		t.Fatalf("the stand-in was left running:\n%s", strings.Join(got, "\n"))
	}
	if standInLeaves("deplo-shop_next-web_next-1") {
		t.Fatal("the next deploy's stand-in would be hidden")
	}
}

func TestStandInFinish_aFailedSwapTakesTheStandInDownFirst(t *testing.T) {
	live := liveCopies()
	live[0].health = "starting"
	calls := stackDocker(t, append(live, standInCopies("healthy")...), "")
	atResult(t, New(t.TempDir(), t.TempDir(), "/", ""), func(r *pb.DeployResult) {
		got := calls()
		up := callAt(got, stackLiveUp, " up -d")
		if r.GetReady() || up < 0 {
			t.Fatalf("want a live stack that was replaced and never got ready, got ready=%v:\n%s", r.GetReady(), strings.Join(got, "\n"))
		}
		if callAt(got[up:], stackStandInUp, " down") < 0 {
			t.Fatalf("the stand-in outlived a failed deploy:\n%s", strings.Join(got, "\n"))
		}
	})
}

func TestStandInLeft_aStopOrDeleteTakesItAlong(t *testing.T) {
	for name, call := range map[string]func(*Service) (*pb.StackResult, error){
		"stop": func(s *Service) (*pb.StackResult, error) {
			return s.StopStack(context.Background(), &pb.StackRef{Slug: "shop"})
		},
		"delete": func(s *Service) (*pb.StackResult, error) {
			return s.DestroyStack(context.Background(), &pb.StackRef{Slug: "shop"})
		},
	} {
		t.Run(name, func(t *testing.T) {
			calls := stackDocker(t, liveCopies(), "")
			s := New(t.TempDir(), t.TempDir(), "/", "")
			for _, slug := range []string{"shop", "shop" + standInSuffix} {
				mustWrite(t, s.stackPath(slug), "services: {}\n")
			}
			leave, _, err := s.gate.enter(context.Background(), "shop", false, time.Second, nil)
			if err != nil {
				t.Fatal(err)
			}
			s.dropLeftStandIn("shop")
			if callAt(calls(), stackStandInUp, " down") >= 0 {
				t.Fatal("the stand-in of a deploy still running was taken from it")
			}
			leave()
			if res, err := call(s); err != nil || !res.GetOk() {
				t.Fatalf("%v %v", res, err)
			}
			if got := calls(); callAt(got, stackStandInUp, " down") < 0 {
				t.Fatalf("the left stand-in still serves:\n%s", strings.Join(got, "\n"))
			}
		})
	}
}

func TestStandInLeaves_onlyTheDeployThatEnded(t *testing.T) {
	leavingStandIns.Store("shop", true)
	defer leavingStandIns.Delete("shop")
	for name, want := range map[string]bool{
		"deplo-shop_next": true, "/deplo-shop_next-web_next-2": true,
		"deplo-shop-web-1": false, "deplo-shop-web_next-1": false, "deplo-blog_next": false, "deplo-shop_nextcloud-1": false,
	} {
		if got := standInLeaves(name); got != want {
			t.Errorf("standInLeaves(%q) = %v, want %v", name, got, want)
		}
	}
}

// The stand-in a restart left is taken down behind the start, and never under a deploy that runs.
func TestSweepStandIns_behindTheStart(t *testing.T) {
	was := standInSweepRetry
	standInSweepRetry = 10 * time.Millisecond
	t.Cleanup(func() { standInSweepRetry = was })
	dockerOnPath(t, `case "$*" in *" down "*) sleep 1 ;; esac`)
	stacks := t.TempDir()
	left := filepath.Join(stacks, "web"+standInSuffix+".yml")
	mustWrite(t, left, "services: {}\n")
	start := time.Now()
	s := New(stacks, t.TempDir(), "/", t.TempDir())
	if took := time.Since(start); took > 900*time.Millisecond {
		t.Fatalf("the start waited %v for the stand-in", took)
	}
	gone := func() bool { _, err := os.Stat(left); return os.IsNotExist(err) }
	waitWithin(t, 10*time.Second, "the stand-in to go", gone)

	mustWrite(t, left, "services: {}\n")
	leave, _, err := s.gate.enter(context.Background(), "web", false, time.Second, func() {})
	if err != nil {
		t.Fatal(err)
	}
	s.sweepStandIns()
	time.Sleep(100 * time.Millisecond)
	if gone() {
		t.Fatal("the running deploy lost its stand-in")
	}
	leave()
	waitWithin(t, 10*time.Second, "the stand-in to go once the deploy ended", gone)
}
