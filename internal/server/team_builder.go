package server

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// A team with a quota builds in a buildkitd of its own inside its build slice: dockerd's builder keeps railpack and
// compose builds outside any slice (deplo ADR-0057, DEP-274).
const (
	teamBuilderImage   = "moby/buildkit:v0.35.1@sha256:baf6138eb8c37644800c7c913fba051e840ebb9ba13eaf92d92ef9a1712d0b4c"
	teamBuilderLabel   = "deplo.team-builder"
	defaultBuildStore  = 3072
	buildMemoryMessage = "This build needs more memory than your plan has."
	processesMessage   = "Your plan's process limit is full."
)

var teamBuilderIdle = 5 * time.Minute

// teamBuilderName names the team's builder container, its store volume and its buildx instance alike.
func teamBuilderName(team string) string { return "deplo-builder-" + team }

type teamBuilds struct {
	mu    sync.Mutex
	teams map[string]*teamBuild
}

type teamBuild struct {
	sem  chan struct{}
	refs int // builds running or waiting
	idle *time.Timer
}

// team is the team's entry; its caller holds mu.
func (tb *teamBuilds) team(team string) *teamBuild {
	if tb.teams == nil {
		tb.teams = map[string]*teamBuild{}
	}
	b := tb.teams[team]
	if b == nil {
		b = &teamBuild{sem: make(chan struct{}, 1)}
		tb.teams[team] = b
	}
	return b
}

// holdTeamBuild waits for the team's other build to end: a team builds one App at a time on a server.
func (s *Service) holdTeamBuild(ctx context.Context, team string, e *emitter) (release func(), ok bool) {
	tb := &s.builds
	tb.mu.Lock()
	b := tb.team(team)
	b.refs++
	if b.idle != nil {
		b.idle.Stop()
		b.idle = nil
	}
	tb.mu.Unlock()
	select {
	case b.sem <- struct{}{}:
	default:
		e.log("info", "Waiting for this team's other build to finish: a team builds one App at a time.")
		select {
		case b.sem <- struct{}{}:
		case <-ctx.Done():
			s.leaveTeamBuild(team, b, false)
			return nil, false
		}
	}
	return func() { s.leaveTeamBuild(team, b, true) }, true
}

func (s *Service) leaveTeamBuild(team string, b *teamBuild, held bool) {
	if held {
		<-b.sem
	}
	s.builds.mu.Lock()
	defer s.builds.mu.Unlock()
	if b.refs--; b.refs == 0 {
		b.idle = time.AfterFunc(teamBuilderIdle, func() { s.stopIdleBuilder(team, b) })
	}
}

// stopIdleBuilder stops the builder once no build of the team runs or waits; its store stays for the next one.
func (s *Service) stopIdleBuilder(team string, b *teamBuild) {
	select {
	case b.sem <- struct{}{}:
	default:
		return
	}
	defer func() { <-b.sem }()
	s.builds.mu.Lock()
	busy := b.refs > 0
	s.builds.mu.Unlock()
	if !busy {
		_, _ = dockercli.Run(context.Background(), time.Minute, "stop", teamBuilderName(team))
	}
}

// stopTeamBuilders stops what a previous run of the agent left building: nothing would stop it when idle. A build
// that starts meanwhile keeps its builder, or waits for the stop.
func (s *Service) stopTeamBuilders(ctx context.Context) {
	res, err := dockercli.Run(ctx, 30*time.Second, "ps", "--filter", "label="+teamBuilderLabel,
		"--format", `{{.Label "`+teamBuilderLabel+`"}}`)
	if err != nil || res.Code != 0 {
		return
	}
	for _, team := range strings.Fields(res.Stdout) {
		s.builds.mu.Lock()
		b := s.builds.team(team)
		s.builds.mu.Unlock()
		s.stopIdleBuilder(team, b)
	}
}

func (s *Service) removeTeamBuilder(ctx context.Context, team string) {
	name := teamBuilderName(team)
	_, _ = dockercli.Run(ctx, time.Minute, "rm", "-f", name)
	_, _ = dockercli.Run(ctx, time.Minute, "volume", "rm", "-f", name)
	_, _ = dockercli.Run(ctx, 30*time.Second, "buildx", "rm", name)
}

// startTeamBuilder starts the build slice, then the builder in it.
func startTeamBuilder(ctx context.Context, team string, env []string) error {
	slice, name := childSlice(team, "build"), teamBuilderName(team)
	// Started before the builder, or the first build makes it a bare cgroup without its weight.
	if err := systemctl(ctx, "start", slice); err != nil {
		return err
	}
	if err := systemctl(ctx, "set-property", "--runtime", slice, "CPUWeight=100"); err != nil {
		return err
	}
	return startBuilder(ctx, name, env, func() []string { return teamBuilderRunArgs(team, slice, usernsRemapped(ctx)) })
}

// startBuilder brings the BuildKit container name up, made with runArgs when it is not there, and names it to buildx
// in env's docker config.
func startBuilder(ctx context.Context, name string, env []string, runArgs func() []string) error {
	res, _ := dockercli.Run(ctx, 30*time.Second, "inspect", "--format", "{{.State.Running}}", name)
	switch strings.TrimSpace(res.Stdout) {
	case "true":
	case "false":
		if r, err := dockercli.Run(ctx, time.Minute, "start", name); err != nil || r.Code != 0 {
			return fmt.Errorf("start %s: %v %s", name, err, strings.TrimSpace(r.Stderr))
		}
	default:
		r, err := dockercli.Run(ctx, 10*time.Minute, runArgs()...)
		if err != nil || r.Code != 0 {
			return fmt.Errorf("run %s: %v %s", name, err, strings.TrimSpace(r.Stderr))
		}
	}
	for i := 0; ; i++ {
		r, err := dockercli.Run(ctx, 10*time.Second, "exec", name, "buildctl", "debug", "workers")
		if err == nil && r.Code == 0 {
			break
		}
		if i == 30 || ctx.Err() != nil {
			return fmt.Errorf("the builder did not answer: %v %s", err, strings.TrimSpace(r.Stderr))
		}
		time.Sleep(time.Second)
	}
	if r, err := dockercli.RunEnv(ctx, 30*time.Second, env, "buildx", "inspect", name); err == nil && r.Code == 0 {
		return nil
	}
	r, err := dockercli.RunEnv(ctx, 30*time.Second, env, "buildx", "create", "--name", name, "--driver", "remote",
		"docker-container://"+name)
	if err != nil || r.Code != 0 {
		return fmt.Errorf("buildx create: %v %s", err, strings.TrimSpace(r.Stderr))
	}
	return nil
}

// teamBuilderRunArgs starts the builder in the slice by NAME (an absolute path is for BuildKit's own cgroups).
// A hosting daemon's no-new-privileges would reach every RUN step through BuildKit, so sudo in a Dockerfile failed.
func teamBuilderRunArgs(team, slice string, remapped bool) []string {
	name := teamBuilderName(team)
	return slices.Concat([]string{"run", "-d", "--name", name, "--privileged", "--security-opt", "no-new-privileges=false"},
		hostUserns(remapped),
		[]string{"--cgroup-parent=" + slice, "-v", name + ":/var/lib/buildkit", "--label", teamBuilderLabel + "=" + team, teamBuilderImage})
}

// builderArgs aims a docker build or compose build at a builder.
func builderArgs(args []string, builder string) []string {
	i := slices.Index(args, "build")
	if i < 0 {
		return args
	}
	head := slices.Clone(args[:i])
	if i == 0 {
		head = append(head, "buildx")
	}
	return append(append(head, "build", "--builder", builder), args[i+1:]...)
}

// runTeamBuild is a build of a team with a quota: one at a time per team, in its builder, its failures read from
// its slices. false: the result is sent.
func (s *Service) runTeamBuild(ctx context.Context, req *pb.DeployRequest, args, env []string, what, nodeMajor string, e *emitter) bool {
	tq := req.GetTeamQuota()
	team := tq.GetTeamId()
	if err := validQuotaID("team", team); err != nil {
		e.result(false, err.Error(), "")
		return false
	}
	if _, err := os.Stat(filepath.Join(unitDir, teamSlice(team))); err != nil {
		e.quotaFailure = pb.QuotaFailure_QUOTA_FAILURE_NOT_APPLIED
		e.result(false, "This team's resource limits are not set up on this server yet.", "")
		return false
	}
	release, ok := s.holdTeamBuild(ctx, team, e)
	if !ok {
		e.result(false, buildRunError(what, ctx.Err()), "")
		return false
	}
	defer release()
	if err := startTeamBuilder(ctx, team, env); err != nil {
		e.result(false, "start the team's builder: "+err.Error(), "")
		return false
	}
	store := tq.GetBuildStoreMb()
	if store <= 0 {
		store = defaultBuildStore
	}
	defer func() {
		_, _ = dockercli.RunEnv(context.WithoutCancel(ctx), 5*time.Minute, env, "buildx", "prune", "--builder",
			teamBuilderName(team), "--force", fmt.Sprintf("--max-used-space=%dmb", store))
	}()
	buildDir, teamDir := sliceDir(childSlice(team, "build")), sliceDir(teamSlice(team))
	oom, forks := cgroupKey(buildDir, "memory.events", "oom_kill"), cgroupKey(teamDir, "pids.events", "max")
	args = builderArgs(args, teamBuilderName(team))
	e.log("command", "docker "+strings.Join(args, " "))
	tail := &lineTail{max: 200}
	code, err := dockercli.StreamEnv(ctx, buildTimeout, func(l string) { tail.add(l); e.log("info", l) }, env, args...)
	if err != nil {
		e.result(false, buildRunError(what, err), "")
		return false
	}
	if code == 0 {
		return true
	}
	switch {
	case cgroupKey(buildDir, "memory.events", "oom_kill") > oom:
		e.quotaFailure = pb.QuotaFailure_QUOTA_FAILURE_BUILD_MEMORY
		e.result(false, fmt.Sprintf("%s failed (exit %d). %s", what, code, buildMemoryMessage), "")
	case cgroupKey(teamDir, "pids.events", "max") > forks:
		e.quotaFailure = pb.QuotaFailure_QUOTA_FAILURE_PROCESSES
		e.result(false, fmt.Sprintf("%s failed (exit %d). %s", what, code, processesMessage), "")
	default:
		e.result(false, buildFailure(what, code, tail.lines, 0, req, nodeMajor), "")
	}
	return false
}

// teamForks is how often the team's slice refused a process so far; -1 without a team quota.
func teamForks(req *pb.DeployRequest) int64 {
	team := req.GetTeamQuota().GetTeamId()
	if !quotaID.MatchString(team) {
		return -1
	}
	return cgroupKey(sliceDir(teamSlice(team)), "pids.events", "max")
}

// processLimitHit: the team's slice refused a process since before was read.
func processLimitHit(req *pb.DeployRequest, before int64) bool {
	return before >= 0 && teamForks(req) > before
}
