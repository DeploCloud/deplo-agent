package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

type emitter struct {
	send func(*pb.DeployEvent) error
	// What auto detection chose to build with, reported on every result after it.
	builtWith string
	// The paths the image this deploy built declares as volumes, read once it is built.
	imageVolumes []string
	// The command that starts the services held back until the deploy is ready (see startLate).
	lateArgs []string
	// live: the new version started going live, so a cancel no longer stops it.
	live atomic.Bool
	// Why the deploy failed on its team's quota, sent with the result.
	quotaFailure pb.QuotaFailure
}

// validText is s as gRPC takes it: one byte that is not UTF-8 fails the whole message, and with it the call.
func validText(s string) string { return strings.ToValidUTF8(s, "\uFFFD") }

func (e *emitter) log(level, text string) {
	_ = e.send(&pb.DeployEvent{Event: &pb.DeployEvent_Log{
		Log: &pb.LogLine{Level: level, Text: validText(text)},
	}})
}

func (e *emitter) phase(p pb.DeployPhase) {
	_ = e.send(&pb.DeployEvent{Event: &pb.DeployEvent_Phase{
		Phase: &pb.PhaseChange{Phase: p},
	}})
}

func (e *emitter) result(ready bool, errMsg, commitSha string) {
	e.finish(&pb.DeployResult{Ready: ready, Error: errMsg, CommitSha: commitSha})
}

// finish sends the deploy's result.
func (e *emitter) finish(r *pb.DeployResult) {
	r.BuiltWith, r.ImageVolumes = e.builtWith, e.imageVolumes
	r.Error = validText(r.Error)
	if !r.GetReady() && r.QuotaFailure == pb.QuotaFailure_QUOTA_FAILURE_UNSPECIFIED {
		r.QuotaFailure = e.quotaFailure
	}
	_ = e.send(&pb.DeployEvent{Event: &pb.DeployEvent_Result{Result: r}})
}

// runDeployFrom deploys, reading an upload's build context from contextFile when set, else from the request.
func (s *Service) runDeployFrom(ctx context.Context, req *pb.DeployRequest, contextFile string, e *emitter) {
	if slug := req.GetSlug(); validateSlug(slug) == nil && !req.GetBuildOnly() {
		w := s.restartWatch()
		w.holdFor(slug)
		send, deployed, observed := e.send, false, int32(0)
		e.send = func(ev *pb.DeployEvent) error {
			if r := ev.GetResult(); r != nil {
				deployed, observed = r.GetReady(), r.GetObservedPort()
			}
			return send(ev)
		}
		defer func() {
			e.send = send
			w.release(slug, ruleOnObservedPort(req.GetRestartRule(), req.GetReady().GetPort(), observed), deployed)
		}()
	}
	s.runDeployBody(ctx, req, contextFile, e)
}

func (s *Service) runDeployBody(ctx context.Context, req *pb.DeployRequest, contextFile string, e *emitter) {
	started := time.Now()
	slug := req.GetSlug()
	if err := validateSlug(slug); err != nil {
		e.result(false, err.Error(), "")
		return
	}
	// Both reach the build argv and its --label values, where a "-" or a newline would be read as more.
	// A stack built from its source names its images in the compose file instead.
	if k := req.GetSourceKind(); (k == pb.SourceKind_SOURCE_KIND_UPLOAD || k == pb.SourceKind_SOURCE_KIND_GIT) &&
		req.GetBuildKind() != pb.BuildKind_BUILD_KIND_COMPOSE {
		if err := validateImageRef(req.GetImageRef()); err != nil {
			e.result(false, err.Error(), "")
			return
		}
	}
	if p := req.GetProjectId(); p != "" && !servicePattern.MatchString(p) {
		e.result(false, fmt.Sprintf("invalid project id %q", p), "")
		return
	}
	name := "deplo-" + slug
	stackFile := s.stackPath(slug)
	if k := req.GetSourceKind(); req.GetBuildKind() == pb.BuildKind_BUILD_KIND_COMPOSE &&
		k != pb.SourceKind_SOURCE_KIND_GIT && k != pb.SourceKind_SOURCE_KIND_UPLOAD {
		e.result(false, "a stack built from its source needs a git or upload source", "")
		return
	}

	if req.GetCheckoutOnly() && req.GetBuildKind() != pb.BuildKind_BUILD_KIND_COMPOSE {
		e.result(false, "checkout-only is for a stack built from its source", "")
		return
	}
	if req.GetBuildOnly() {
		if isStack(req) {
			e.result(false, "build-only is not supported for a compose stack (no single image to move)", "")
			return
		}
		if req.GetBuildKind() == pb.BuildKind_BUILD_KIND_NONE ||
			req.GetBuildKind() == pb.BuildKind_BUILD_KIND_UNSPECIFIED {
			e.result(false, "build-only requires a build method (nothing would be built)", "")
			return
		}
	}

	if err := os.MkdirAll(s.stackDir, 0o755); err != nil {
		e.result(false, "create stack dir: "+err.Error(), "")
		return
	}
	if !req.GetBuildOnly() && !req.GetCheckoutOnly() && !readsCompose(req) {
		warning, err := s.ensureTenantNetworkWarned(ctx, req.GetNetwork())
		if err != nil {
			e.result(false, "ensure network: "+err.Error(), "")
			return
		}
		if warning != "" {
			e.log("warn", warning)
		}
		s.bandwidth().kick()
	}
	dropAuth, err := writeDockerConfig(req)
	if err != nil {
		e.result(false, "write registry credentials: "+err.Error(), "")
		return
	}
	defer dropAuth()
	dropPolicy, err := s.writeStackPolicy(req)
	if err != nil {
		e.result(false, "write the build policy: "+err.Error(), "")
		return
	}
	defer dropPolicy()

	imageRef := req.GetImageRef()
	commitSha := ""

	e.phase(pb.DeployPhase_DEPLOY_PHASE_PREPARING)
	switch req.GetSourceKind() {
	case pb.SourceKind_SOURCE_KIND_IMAGE:
		if req.GetPullImage() {
			if err := pullImage(ctx, req, e); err != nil {
				e.result(false, err.Error(), "")
				return
			}
		}
	case pb.SourceKind_SOURCE_KIND_UPLOAD:
		var src io.Reader = bytes.NewReader(req.GetContextTar())
		if contextFile != "" {
			f, err := os.Open(contextFile)
			if err != nil {
				e.result(false, "materialise context: "+err.Error(), "")
				return
			}
			defer f.Close()
			src = f
		}
		buildDir, cleanup, err := s.materializeUploadFrom(src, slug)
		if err != nil {
			e.result(false, "materialise context: "+err.Error(), "")
			return
		}
		defer cleanup()
		if !s.fromSource(ctx, req, buildDir, "", e) {
			return
		}
	case pb.SourceKind_SOURCE_KIND_GIT:
		if sha, ok := reuseBuiltImage(ctx, req, e); ok {
			commitSha = sha
			break
		}
		g := req.GetGit()
		if req.GetBuildKind() == pb.BuildKind_BUILD_KIND_COMPOSE && !readsCompose(req) {
			// The working copy holds the whole repository; the subdir is its project directory.
			g = proto.Clone(g).(*pb.GitSource)
			g.Subdir = ""
		}
		buildDir, sha, cleanup, err := s.materializeGit(ctx, g, slug, e)
		if err != nil {
			e.result(false, "git clone: "+err.Error(), "")
			return
		}
		defer cleanup()
		commitSha = sha
		if sha != "" {
			e.log("info", "Checked out "+shortSha(sha))
		}
		if !s.fromSource(ctx, req, buildDir, commitSha, e) {
			return
		}
	case pb.SourceKind_SOURCE_KIND_COMPOSE:
		if err := s.writeMountFiles(slug, req.GetMounts(), e); err != nil {
			e.result(false, "write mount files: "+err.Error(), "")
			return
		}
	default:
		e.result(false, "unknown source kind", "")
		return
	}

	if req.GetCheckoutOnly() {
		e.log("info", "The app's source is checked out here: nothing is built or started")
		e.result(true, "", commitSha)
		return
	}
	// Read where it was built, so Deplo keeps what the image declares as a Volume (https://deplo.build/docs/guides/configure/storage#rows-you-did-not-add).
	if req.GetSourceKind() != pb.SourceKind_SOURCE_KIND_IMAGE && !isStack(req) {
		e.imageVolumes = builtImageVolumes(ctx, imageRef)
	}
	if req.GetBuildOnly() {
		e.log("info", "Built "+imageRef+" (build server: nothing is started here)")
		e.result(true, "", commitSha)
		return
	}

	isCompose := isStack(req)

	e.phase(pb.DeployPhase_DEPLOY_PHASE_STARTING)
	if req.GetComposeYaml() == "" {
		e.result(false, "deploy request missing rendered compose", "")
		return
	}
	if err := s.checkStackBinds(slug, req.GetComposeYaml(), req.GetFilesBindSources()); err != nil {
		e.result(false, err.Error(), "")
		return
	}
	var admitErr error
	if isCompose {
		// compose pull/build read the stack from disk. Written under the lock like every other write of it, and
		// again by startStack.
		unlock := s.lockStack(slug)
		envFile, projectDir, ok := s.writeReadableStack(ctx, req, e)
		unlock()
		if !ok {
			return
		}
		base := composeBaseArgs(name, stackFile, envFile, projectDir)
		if req.GetBuildKind() == pb.BuildKind_BUILD_KIND_COMPOSE {
			if err := checkSourceStack(ctx, req, base, s.srcDir(slug)); err != nil {
				e.result(false, err.Error(), "")
				return
			}
			e.phase(pb.DeployPhase_DEPLOY_PHASE_BUILDING)
		}
		images, ok := s.prepareStackImages(ctx, req, base, e)
		if !ok {
			return
		}
		admitErr = admitImages(ctx, images, nil)
	} else {
		var pull func() error
		if req.GetSourceKind() == pb.SourceKind_SOURCE_KIND_IMAGE {
			pull = func() error { return pullImage(ctx, req, e) }
		}
		admitErr = admitImages(ctx, []string{imageRef}, pull)
	}
	if admitErr != nil {
		e.result(false, admitErr.Error(), "")
		return
	}
	leave, ok := s.waitForBackup(ctx, slug, e)
	if !ok {
		return
	}
	defer leave()
	// The last point a cancel stops the deploy: past it the new version goes live whole, never half switched.
	if ctx.Err() != nil {
		e.result(false, deployCanceled, commitSha)
		return
	}
	e.live.Store(true)
	ctx = context.WithoutCancel(ctx)
	// The live container keeps serving until a copy of the new version is up beside it.
	standIn := false
	// A stack's stand-in is judged by the deploy's ready check, so one without it swaps in place.
	if req.GetStandInComposeYaml() != "" && (!isCompose || req.GetReady() != nil) {
		var failed *pb.DeployResult
		if standIn, failed = s.startStandIn(ctx, req, name, started, commitSha, e); failed != nil {
			e.finish(failed)
			return
		}
	}
	if !s.startStack(ctx, req, standIn, e) {
		if standIn {
			s.removeStandIn(slug, e)
		}
		return
	}

	e.phase(pb.DeployPhase_DEPLOY_PHASE_WAITING)
	res := s.awaitStarted(ctx, req, name, isCompose, replicaCount(req.GetComposeYaml()), started, commitSha, e)
	res = s.startLate(ctx, req, res, e)
	if standIn && res.GetReady() {
		s.finishBesideStandIn(slug, res, e)
		return
	}
	if standIn {
		s.removeStandIn(slug, e)
	}
	e.finish(res)
}

// awaitStarted waits for container (or the whole stack) to count as up, and says how it went.
// With replicas > 1 the container is a compose project and every one of its copies has to be up.
func (s *Service) awaitStarted(ctx context.Context, req *pb.DeployRequest, container string, isCompose bool, replicas int, started time.Time, commitSha string, e *emitter) *pb.DeployResult {
	project := !isCompose && runsAsProject(req.GetComposeYaml())
	if req.GetReady() != nil {
		if project {
			return s.waitReadyWith(ctx, req, false, started, commitSha, e, func() []readySample { return sampleProject(ctx, container) })
		}
		return s.waitReady(ctx, req, container, isCompose, started, commitSha, e)
	}
	timeout := time.Duration(req.GetReadyTimeoutMs()) * time.Millisecond
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	if isCompose {
		e.log("info", "Waiting for the stack to become healthy…")
		if waitStackRunning(ctx, req.GetSlug(), timeout) {
			return &pb.DeployResult{Ready: true, CommitSha: commitSha}
		}
		return &pb.DeployResult{Error: "Stack did not reach a running state", CommitSha: commitSha}
	}
	if project {
		e.log("info", fmt.Sprintf("Waiting for all %d replicas to become healthy.", replicas))
		if waitProjectRunning(ctx, container, replicas, timeout) {
			return &pb.DeployResult{Ready: true, CommitSha: commitSha}
		}
		return &pb.DeployResult{Error: "Not every replica reached a running state", CommitSha: commitSha}
	}
	e.log("info", "Waiting for the container to become healthy…")
	if waitRunning(ctx, container, timeout) {
		return &pb.DeployResult{Ready: true, CommitSha: commitSha}
	}
	return &pb.DeployResult{Error: "Container did not reach a running state", CommitSha: commitSha}
}

// isStack: the deploy runs a compose stack, not one container.
func isStack(req *pb.DeployRequest) bool {
	return req.GetSourceKind() == pb.SourceKind_SOURCE_KIND_COMPOSE || req.GetBuildKind() == pb.BuildKind_BUILD_KIND_COMPOSE
}

// readsCompose: a compose deploy the control plane has not rendered yet only reads the source's file.
func readsCompose(req *pb.DeployRequest) bool {
	return req.GetBuildKind() == pb.BuildKind_BUILD_KIND_COMPOSE && req.GetComposeYaml() == "" && !req.GetCheckoutOnly()
}

// fromSource takes the materialised source on: it answers with the compose file the control plane
// asked for, moves a stack's working copy to it, or builds the image. false: the result is sent.
func (s *Service) fromSource(ctx context.Context, req *pb.DeployRequest, dir, commitSha string, e *emitter) bool {
	switch {
	case readsCompose(req):
		redirectToCompose(req, dir, commitSha, e)
		return false
	case req.GetBuildKind() == pb.BuildKind_BUILD_KIND_COMPOSE:
		return s.updateWorkingCopy(req, dir, e)
	case req.GetBuildKind() == pb.BuildKind_BUILD_KIND_RAILPACK && req.GetBuildSpec().GetAutoMethod():
		return s.buildDetected(ctx, req, dir, commitSha, e)
	}
	return s.buildImage(ctx, req, dir, e)
}

func pullImage(ctx context.Context, req *pb.DeployRequest, e *emitter) error {
	e.log("command", "docker pull "+req.GetImageRef())
	code, err := dockercli.StreamEnv(ctx, 10*time.Minute, func(l string) { e.log("info", l) },
		dockerConfigEnv(req), "pull", req.GetImageRef())
	if err != nil {
		return fmt.Errorf("docker pull: %w", err)
	}
	if code != 0 {
		return fmt.Errorf("docker pull failed (exit %d)", code)
	}
	return nil
}

func waitStackRunning(ctx context.Context, slug string, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if dockercli.StackRunning(ctx, slug) {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(2 * time.Second):
		}
	}
	return false
}

func shortSha(sha string) string {
	if len(sha) > 12 {
		return sha[:12]
	}
	return sha
}

func waitRunning(ctx context.Context, name string, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if dockercli.IsRunning(ctx, name) {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(2 * time.Second):
		}
	}
	return false
}

func orDefault(v, def string) string {
	if strings.TrimSpace(v) == "" {
		return def
	}
	return v
}

// builtImageVolumes is the absolute paths an image declares with VOLUME; none when it cannot be read.
func builtImageVolumes(ctx context.Context, imageRef string) []string {
	res, err := dockercli.Run(ctx, 30*time.Second, "image", "inspect", "--format", "{{json .Config.Volumes}}", imageRef)
	if err != nil || res.Code != 0 {
		return nil
	}
	return imageVolumePaths(res.Stdout)
}

// imageVolumePaths reads `{{json .Config.Volumes}}`: an object keyed by path, or null.
func imageVolumePaths(raw string) []string {
	var vols map[string]json.RawMessage
	if json.Unmarshal([]byte(strings.TrimSpace(raw)), &vols) != nil {
		return nil
	}
	var out []string
	for p := range vols {
		if strings.HasPrefix(p, "/") {
			out = append(out, p)
		}
	}
	sort.Strings(out)
	return out
}
