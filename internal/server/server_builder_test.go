package server

import (
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

func TestServerBuild_startsOnceForBuildsAtOnceAndStopsWhenIdle(t *testing.T) {
	docker := dockerOnPath(t, `case "$1 $2" in
"inspect --format") grep -q "^run -d" "$(dirname "$0")/argv.log" && echo true || exit 1;;
"buildx inspect") grep -q "^buildx create" "$(dirname "$0")/argv.log" || exit 1;;
esac
exit 0`)
	was := teamBuilderIdle
	teamBuilderIdle = 50 * time.Millisecond
	t.Cleanup(func() { teamBuilderIdle = was })
	s := New(t.TempDir(), t.TempDir(), "/", "")
	for range 2 {
		if err := s.serverBuild.hold(t.Context(), nil, "/"); err != nil {
			t.Fatal(err)
		}
	}
	s.serverBuild.release()
	s.serverBuild.whenIdle("rm", "-f", serverBuilder)
	time.Sleep(100 * time.Millisecond)
	log := docker()
	count := func(prefix string) (n int) {
		for _, l := range log {
			if strings.HasPrefix(l, prefix) {
				n++
			}
		}
		return n
	}
	if count("run -d --name "+serverBuilder) != 1 || count("buildx create --name "+serverBuilder) != 1 {
		t.Fatalf("not one builder for two builds:\n%s", strings.Join(log, "\n"))
	}
	if count("stop") != 0 || count("rm") != 0 {
		t.Fatalf("a build was still in it:\n%s", strings.Join(log, "\n"))
	}
	s.serverBuild.release()
	waitWithin(t, 2*time.Second, "the idle builder to stop", func() bool { return slices.Contains(docker(), "stop "+serverBuilder) })
}

func TestRunServerBuild_aimsTheBuildAtItsBuilder(t *testing.T) {
	docker := dockerOnPath(t, "exit 0")
	s := New(t.TempDir(), t.TempDir(), "/", "")
	e, events := collectEmitter()
	req := &pb.DeployRequest{DeployId: "d1", Slug: "web", ImageRef: "deplo/web:1"}
	if !s.runServerBuild(t.Context(), req, []string{"build", "-t", "deplo/web:1", "--load", "."}, nil, e, "") {
		t.Fatalf("result %v", lastResult(*events))
	}
	if want := "buildx build --builder " + serverBuilder + " -t deplo/web:1 --load ."; !slices.Contains(docker(), want) {
		t.Fatalf("docker never ran %q:\n%s", want, strings.Join(docker(), "\n"))
	}
}

func TestRemoveBuilders_takesTheContainersAndTheirCaches(t *testing.T) {
	docker := dockerOnPath(t, `[ "$1" = ps ] && echo deplo-builder-team_a; exit 0`)
	New(t.TempDir(), t.TempDir(), "/", "").removeBuilders(t.Context())
	want := []string{"rm -f " + serverBuilder, "volume rm -f " + serverBuilder, "rm -f deplo-builder-team_a", "volume rm -f deplo-builder-team_a"}
	if got := docker()[1:]; !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestServerBuilderRunArgs(t *testing.T) {
	was := hostCPUs
	hostCPUs = func() int { return 4 }
	t.Cleanup(func() { hostCPUs = was })
	got := strings.Join(serverBuilderRunArgs(false, 6<<30, 20e9), " ")
	want := "run -d --name deplo.builder --privileged --security-opt no-new-privileges=false --cpus 3.0 --cpu-shares 512 " +
		"--memory 6442450944 --memory-swap -1 -v deplo.builder:/var/lib/buildkit --label deplo.builder=server " + teamBuilderImage +
		" --oci-worker-gc-keepstorage=1000,20000,20000"
	if got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
	hostCPUs = func() int { return 1 }
	if got := strings.Join(serverBuilderRunArgs(true, 0, 0), " "); !strings.Contains(got, "--userns=host --cpus 0.5") ||
		strings.Contains(got, "--memory") || !strings.HasSuffix(got, teamBuilderImage) {
		t.Fatalf("got %s", got)
	}
}

func TestClassicImageStore(t *testing.T) {
	for name, c := range map[string]struct {
		docker string
		want   bool
	}{
		"classic":    {`echo '[["Backing Filesystem","extfs"]]'`, true},
		"containerd": {`echo '[["driver-type","io.containerd.snapshotter.v1"]]'`, false},
		"no answer":  {"exit 1", false},
	} {
		t.Run(name, func(t *testing.T) {
			dockerOnPath(t, c.docker)
			if got := dockercli.ClassicImageStore(t.Context()); got != c.want {
				t.Fatalf("got %v, want %v", got, c.want)
			}
		})
	}
}
