package server

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

func lastResult(events []*pb.DeployEvent) *pb.DeployResult {
	for i := len(events) - 1; i >= 0; i-- {
		if r := events[i].GetResult(); r != nil {
			return r
		}
	}
	return nil
}

// teamBuildHost is a quotaHost where the team's quota is applied and docker has no builder for it yet.
func teamBuildHost(t *testing.T, onBuild string) (docker func() []string) {
	t.Helper()
	mustWrite(t, filepath.Join(unitDir, teamSlice(testTeam)), "[Slice]\n")
	return dockerOnPath(t, `case "$1 $2" in
"inspect --format") exit 1;;
"buildx inspect") exit 1;;
"buildx build") `+onBuild+`;;
esac
exit 0`)
}

func teamBuildReq() *pb.DeployRequest {
	return &pb.DeployRequest{DeployId: "d1", Slug: "web", ImageRef: "deplo/web:1",
		TeamQuota: &pb.TeamQuotaBuild{TeamId: testTeam}}
}

func TestStreamBuild_aTeamWithAQuotaBuildsInItsOwnBuilder(t *testing.T) {
	calls := quotaHost(t)
	docker := teamBuildHost(t, "exit 0")
	s := New(t.TempDir(), t.TempDir(), "/", "")
	e, events := collectEmitter()
	req := teamBuildReq()
	args := append([]string{"build", "-f", "Dockerfile"}, imageOutputArgs(t.Context(), req)...)
	if !s.streamBuild(t.Context(), req, append(args, "."), nil, e, "") {
		t.Fatalf("result %v", lastResult(*events))
	}
	slice := "deplo-t-" + testTeam + "-build.slice"
	if !slices.Equal(*calls, []string{"start " + slice, "set-property --runtime " + slice + " CPUWeight=100"}) {
		t.Fatalf("systemctl calls %q", *calls)
	}
	name := "deplo-builder-" + testTeam
	log := strings.Join(docker(), "\n")
	for _, want := range []string{
		"run -d --name " + name + " --privileged --security-opt no-new-privileges=false --cgroup-parent=" + slice + " -v " + name + ":/var/lib/buildkit --label deplo.team-builder=" + testTeam + " " + teamBuilderImage,
		name + " buildctl debug workers",
		"buildx create --name " + name + " --driver remote docker-container://" + name,
		"buildx build --builder " + name + " -f Dockerfile -t deplo/web:1 --load .",
		"buildx prune --builder " + name + " --force --max-used-space=3072mb",
	} {
		if !strings.Contains(log, want) {
			t.Fatalf("docker never ran %q:\n%s", want, log)
		}
	}
}

func TestRunTeamBuild_saysWhichLimitOfThePlanItHit(t *testing.T) {
	buildDir := func() string { return sliceDir(childSlice(testTeam, "build")) }
	for _, c := range []struct {
		name    string
		onBuild func() string
		want    pb.QuotaFailure
		message string
	}{
		{"memory", func() string {
			return "echo 'oom_kill 1' > " + filepath.Join(buildDir(), "memory.events") + "; echo 'exit code: 137'; exit 1"
		}, pb.QuotaFailure_QUOTA_FAILURE_BUILD_MEMORY, buildMemoryMessage},
		{"processes", func() string {
			return "echo 'max 4' > " + filepath.Join(sliceDir(teamSlice(testTeam)), "pids.events") + "; exit 1"
		}, pb.QuotaFailure_QUOTA_FAILURE_PROCESSES, processesMessage},
		{"neither", func() string { return "exit 1" }, pb.QuotaFailure_QUOTA_FAILURE_UNSPECIFIED, "docker build failed (exit 1)"},
	} {
		t.Run(c.name, func(t *testing.T) {
			quotaHost(t)
			mustWrite(t, filepath.Join(buildDir(), "memory.events"), "oom_kill 0\n")
			mustWrite(t, filepath.Join(sliceDir(teamSlice(testTeam)), "pids.events"), "max 0\n")
			teamBuildHost(t, c.onBuild())
			s := New(t.TempDir(), t.TempDir(), "/", "")
			e, events := collectEmitter()
			if s.runTeamBuild(t.Context(), teamBuildReq(), []string{"build", "."}, nil, "docker build", "", e) {
				t.Fatal("a failed build passed")
			}
			r := lastResult(*events)
			if r.GetQuotaFailure() != c.want || !strings.Contains(r.GetError(), c.message) {
				t.Fatalf("result %v", r)
			}
		})
	}
}

// Never a build without limits: a team whose slice is not here is refused, not built in dockerd's builder.
func TestRunTeamBuild_refusesATeamWhoseQuotaIsNotHere(t *testing.T) {
	quotaHost(t)
	docker := dockerOnPath(t, "exit 0")
	s := New(t.TempDir(), t.TempDir(), "/", "")
	e, events := collectEmitter()
	if s.runTeamBuild(t.Context(), teamBuildReq(), []string{"build", "."}, nil, "docker build", "", e) {
		t.Fatal("built")
	}
	if r := lastResult(*events); r.GetQuotaFailure() != pb.QuotaFailure_QUOTA_FAILURE_NOT_APPLIED {
		t.Fatalf("result %v", r)
	}
	if log := docker(); len(log) > 0 && log[0] != "" {
		t.Fatalf("docker ran %q", log)
	}
}

func TestHoldTeamBuild_oneBuildAtATimeThenTheBuilderStops(t *testing.T) {
	docker := dockerOnPath(t, "exit 0")
	was := teamBuilderIdle
	teamBuilderIdle = 50 * time.Millisecond
	t.Cleanup(func() { teamBuilderIdle = was })
	s := New(t.TempDir(), t.TempDir(), "/", "")
	e, events := collectEmitter()
	release, ok := s.holdTeamBuild(t.Context(), testTeam, e)
	if !ok {
		t.Fatal("first build waited")
	}
	second := make(chan func())
	go func() {
		r, _ := s.holdTeamBuild(t.Context(), testTeam, &emitter{send: func(*pb.DeployEvent) error { return nil }})
		second <- r
	}()
	select {
	case <-second:
		t.Fatal("two builds of one team ran at once")
	case <-time.After(100 * time.Millisecond):
	}
	// Another team is not held up.
	if r, ok := s.holdTeamBuild(t.Context(), "team_ffffffffffffffff", e); !ok {
		t.Fatal("another team waited")
	} else {
		r()
	}
	release()
	(<-second)()
	waitWithin(t, 5*time.Second, "the idle builder to stop", func() bool {
		return slices.Contains(docker(), "stop deplo-builder-"+testTeam)
	})
	if len(*events) != 0 {
		t.Fatalf("the first build was told to wait: %v", *events)
	}
}

func TestTeamBuildArgs_aimsDockerAndComposeAtTheTeamsBuilder(t *testing.T) {
	name := "deplo-builder-" + testTeam
	if got := teamBuildArgs([]string{"build", "--no-cache", "."}, testTeam); !slices.Equal(got,
		[]string{"buildx", "build", "--builder", name, "--no-cache", "."}) {
		t.Fatalf("%q", got)
	}
	compose := []string{"compose", "-p", "deplo-web", "-f", "/s/web.yml", "build", "--pull"}
	if got := teamBuildArgs(compose, testTeam); !slices.Equal(got,
		[]string{"compose", "-p", "deplo-web", "-f", "/s/web.yml", "build", "--builder", name, "--pull"}) {
		t.Fatalf("%q", got)
	}
}

func TestImageOutputArgs_aTeamsBuildLoadsIntoDocker(t *testing.T) {
	if got := imageOutputArgs(t.Context(), teamBuildReq()); !slices.Equal(got, []string{"-t", "deplo/web:1", "--load"}) {
		t.Fatalf("%q", got)
	}
}

// DEP-274: runc says "Resource temporarily unavailable" to a new container in a full team; the slice says why.
func TestProcessLimitHit_readsTheTeamsRefusedForks(t *testing.T) {
	quotaHost(t)
	events := filepath.Join(sliceDir(teamSlice(testTeam)), "pids.events")
	mustWrite(t, events, "max 2\n")
	before := teamForks(teamBuildReq())
	if processLimitHit(teamBuildReq(), before) {
		t.Fatal("hit with no new refusal")
	}
	mustWrite(t, events, "max 3\n")
	if !processLimitHit(teamBuildReq(), before) {
		t.Fatal("a refused fork went unseen")
	}
	if noQuota := (&pb.DeployRequest{}); processLimitHit(noQuota, teamForks(noQuota)) {
		t.Fatal("a team without a quota hit a limit")
	}
}

// The agent's start stopped every builder, the one a build that had just started was using too.
func TestStartQuota_leavesTheBuilderOfABuildThatStarted(t *testing.T) {
	const other = "team_fedcba9876543210"
	argv := dockerOnPath(t, `case "$*" in *"--format"*) printf '`+testTeam+`\n`+other+`\n';; ps*) printf '`+testTeam+`\n`+other+`\n';; esac`)
	s := New(t.TempDir(), t.TempDir(), "/", t.TempDir())
	release, ok := s.holdTeamBuild(t.Context(), testTeam, &emitter{send: func(*pb.DeployEvent) error { return nil }})
	if !ok {
		t.Fatal("no build")
	}
	defer release()
	s.StartQuota(t.Context())
	var stops []string
	for _, l := range argv() {
		if strings.HasPrefix(l, "stop ") {
			stops = append(stops, l)
		}
	}
	if len(stops) != 1 || stops[0] != "stop "+teamBuilderName(other) {
		t.Fatalf("stopped %q", stops)
	}
}
