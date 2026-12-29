package server

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// The BuildKit railpack builds in when Docker keeps the classic image store: its frontend needs mergeop, which
// dockerd's own builder has only with the containerd store. The dot keeps the name off every App's
// container and volume. uninstall.sh reads the label.
const (
	serverBuilder      = "deplo.builder"
	serverBuilderLabel = "deplo.builder"
)

type serverBuild struct {
	mu   sync.Mutex
	refs int
	idle *time.Timer
}

// hold keeps the builder up for one build, starting it when it is not; release always follows, also on an error.
func (b *serverBuild) hold(ctx context.Context, env []string, dataDir string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refs++
	if b.idle != nil {
		b.idle.Stop()
		b.idle = nil
	}
	return startBuilder(ctx, serverBuilder, env, func() []string {
		return serverBuilderRunArgs(usernsRemapped(ctx), hostMemTotal()*3/4, buildCacheCeiling(dataDir))
	})
}

func (b *serverBuild) release() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.refs--; b.refs == 0 {
		b.idle = time.AfterFunc(teamBuilderIdle, func() { b.whenIdle("stop", serverBuilder) })
	}
}

// whenIdle runs a docker command on the builder unless a build holds it.
func (b *serverBuild) whenIdle(args ...string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.refs == 0 {
		_, _ = dockercli.Run(context.Background(), time.Minute, args...)
	}
}

// serverBuilderRunArgs holds every build in it to what dockerd's build steps get: 75% of the memory, all cores but
// one and a low weight. Its cache stays under the ceiling cleanup keeps dockerd's to.
func serverBuilderRunArgs(remapped bool, memory, cache int64) []string {
	args := slices.Concat([]string{"run", "-d", "--name", serverBuilder, "--privileged", "--security-opt", "no-new-privileges=false"},
		hostUserns(remapped),
		[]string{"--cpus", fmt.Sprintf("%.1f", max(float64(hostCPUs()-1), 0.5)), "--cpu-shares", "512"})
	if memory > 0 {
		args = append(args, "--memory", fmt.Sprint(memory), "--memory-swap", "-1")
	}
	args = append(args, "-v", serverBuilder+":/var/lib/buildkit", "--label", serverBuilderLabel+"=server", teamBuilderImage)
	if cache > 0 {
		mb := cache / 1e6
		args = append(args, fmt.Sprintf("--oci-worker-gc-keepstorage=1000,%d,%d", mb, mb))
	}
	return args
}

// removeBuilders takes every builder and its cache off a server the agent is leaving.
func (s *Service) removeBuilders(ctx context.Context) {
	names := []string{serverBuilder}
	if res, err := dockercli.Run(ctx, 30*time.Second, "ps", "-a", "--filter", "label="+teamBuilderLabel, "--format", "{{.Names}}"); err == nil {
		names = append(names, strings.Fields(res.Stdout)...)
	}
	for _, name := range names {
		removeBuilder(ctx, name)
	}
}

// removeBuilder removes a builder's container and the cache it keeps in a volume of the same name.
func removeBuilder(ctx context.Context, name string) {
	_, _ = dockercli.Run(ctx, time.Minute, "rm", "-f", name)
	_, _ = dockercli.Run(ctx, time.Minute, "volume", "rm", "-f", name)
}

// runServerBuild is a build in the server's own builder. false: the result is sent.
func (s *Service) runServerBuild(ctx context.Context, req *pb.DeployRequest, args, env []string, e *emitter, nodeMajor string) bool {
	e.log("info", "Building with BuildKit in a container of its own: this server's Docker keeps the classic image store.")
	defer s.serverBuild.release()
	if err := s.serverBuild.hold(ctx, dockerConfigEnv(req), s.dataDir); err != nil {
		e.result(false, "start the server's builder: "+strings.TrimSpace(err.Error()), "")
		return false
	}
	return s.runBuildKit(ctx, req, builderArgs(args, serverBuilder), env, e, nodeMajor)
}
