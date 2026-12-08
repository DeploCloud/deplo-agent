package server

import (
	"context"
	"strings"
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// End-to-end (real docker): a RUN step reads its own cgroup and finds the build CPU cap on it.
func TestE2E_BuildCPUCapReachesTheStep(t *testing.T) {
	ctx := context.Background()
	if !dockercli.Available(ctx) {
		t.Skip("docker not available")
	}
	prevDir := buildStepCgroupDir
	buildStepCgroupDir = "/sys/fs/cgroup/system.slice"
	t.Cleanup(func() { buildStepCgroupDir = prevDir })
	if why := buildCapLayout(buildStepCgroupDir); why != "" {
		t.Skipf("no build cap on this host: %s", why)
	}

	const image = "deplo-agent-test-cpucap:e2e"
	buildDir := t.TempDir()
	mustWrite(t, buildDir+"/Dockerfile", "FROM busybox:1.37\nRUN sleep 2 && echo \"cap=$(cat /sys/fs/cgroup/cpu.max) weight=$(cat /sys/fs/cgroup/cpu.weight)\"\n")
	t.Cleanup(func() { _, _ = dockercli.Run(context.Background(), 60*time.Second, "rmi", "-f", image) })

	rec := &e2eBuildRecorder{}
	s := New(t.TempDir(), t.TempDir(), "/", "")
	req := &pb.DeployRequest{
		Slug: "deplo-agent-test-cpucap", ProjectId: "prj_deplo-agent-test-cpucap", ImageRef: image, NoBuildCache: true,
		BuildKind: pb.BuildKind_BUILD_KIND_DOCKERFILE, Dockerfile: &pb.DockerfileBuild{DockerfilePath: "Dockerfile"},
	}
	if !s.buildImage(ctx, req, buildDir, rec.emitter()) {
		t.Fatalf("build failed; log:\n%s", rec.joined())
	}
	want := "cap=" + buildStepCPUMax() + " weight=" + buildStepCPUWeight
	if !strings.Contains(rec.joined(), want) {
		t.Fatalf("the step did not run under %q; log:\n%s", want, rec.joined())
	}
}
