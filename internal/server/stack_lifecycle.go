package server

// A stack's life on this server: stopped, started, destroyed, rerouted and read back.

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// stackUpTimeout bounds a start or an up, which waits for every service another one needs healthy first.
const stackUpTimeout = 5 * time.Minute

// StopStack stops a compose-managed stack, or just the named services (falls back to
// the bare container only when stopping the whole stack).
func (s *Service) StopStack(ctx context.Context, ref *pb.StackRef) (*pb.StackResult, error) {
	slug := ref.GetSlug()
	if err := validateSlug(slug); err != nil {
		return nil, err
	}
	services := ref.GetServices()
	for _, name := range services {
		if !servicePattern.MatchString(name) {
			return nil, status.Errorf(codes.InvalidArgument, "invalid service %q", name)
		}
	}
	defer s.lockStack(slug)()
	if len(services) == 0 {
		s.dropLeftStandIn(slug)
	}
	return s.stopLocked(ctx, slug, services), nil
}

// stopLocked is StopStack for a caller that holds the stack's lock.
func (s *Service) stopLocked(ctx context.Context, slug string, services []string) *pb.StackResult {
	defer s.running.kick() // a stopped stack must not start again with Docker
	stack, _ := os.ReadFile(s.stackPath(slug))
	limit := stopLimit(string(stack))
	res, err := dockercli.Run(ctx, limit, s.composeCtl(slug, append([]string{"stop"}, services...)...)...)
	if err == nil && res.Code == 0 {
		return &pb.StackResult{Ok: true}
	}
	// A single-image app has no compose service to name, so its fallback is the stack's own container.
	if len(services) > 0 {
		return &pb.StackResult{Ok: false, Error: stackFailure(res, err, dockercli.Result{}, nil)}
	}
	r2, err2 := dockercli.Run(ctx, limit, "stop", "deplo-"+slug)
	if err2 == nil && r2.Code == 0 {
		return &pb.StackResult{Ok: true}
	}
	return &pb.StackResult{Ok: false, Error: stackFailure(res, err, r2, err2)}
}

// stopLimit is how long a stop of the stack may take: a minute, and every stop_grace_period it asks for,
// since services that depend on each other stop one after the other.
func stopLimit(composeYaml string) time.Duration {
	var doc struct {
		Services map[string]struct {
			Grace string `yaml:"stop_grace_period"`
		} `yaml:"services"`
	}
	limit := time.Minute
	_ = yaml.Unmarshal([]byte(composeYaml), &doc)
	for _, svc := range doc.Services {
		if d, err := time.ParseDuration(svc.Grace); err == nil && d > 0 {
			limit += d
		}
	}
	return min(limit, maxStopWait)
}

// maxStopWait bounds a stop whatever the stack asks for: it holds the stack's lock.
const maxStopWait = time.Hour

// stopForRestore stops the stack before its data is replaced; it fails while any of it still runs.
func (s *Service) stopForRestore(ctx context.Context, slug string) error {
	res := s.stopLocked(ctx, slug, nil)
	if res.GetOk() {
		return nil
	}
	// A server the App never ran on has nothing to stop, and that is no reason to refuse.
	for _, f := range []string{"label=com.docker.compose.project=deplo-" + slug, "name=^deplo-" + slug + "$"} {
		ps, err := dockercli.Run(ctx, 15*time.Second, "ps", "-q", "--filter", f, "--filter", "status=running")
		if err != nil || ps.Code != 0 || strings.TrimSpace(ps.Stdout) != "" {
			return fmt.Errorf("the app could not be stopped, so nothing was changed: %s", res.GetError())
		}
	}
	return nil
}

// StartStack starts a previously stopped stack.
func (s *Service) StartStack(ctx context.Context, ref *pb.StackRef) (*pb.StackResult, error) {
	slug := ref.GetSlug()
	if err := validateSlug(slug); err != nil {
		return nil, err
	}
	defer s.lockStack(slug)()
	return s.startLocked(context.WithoutCancel(ctx), slug)
}

// startLocked is StartStack for a caller that holds the stack's lock.
func (s *Service) startLocked(ctx context.Context, slug string) (*pb.StackResult, error) {
	s.restartWatch().resume(slug, "restart")
	if err := s.stripSourceLinks(slug); err != nil {
		return &pb.StackResult{Ok: false, Error: err.Error()}, nil
	}
	if err := s.checkStoredBinds(slug); err != nil {
		return &pb.StackResult{Ok: false, Error: err.Error()}, nil
	}
	var res dockercli.Result
	var err error
	stack, _ := os.ReadFile(s.stackPath(slug))
	if late := lateServices(string(stack), nil); len(late) > 0 {
		res, err = s.startHolding(ctx, slug, late)
	} else {
		res, err = dockercli.Run(ctx, stackUpTimeout, s.composeCtl(slug, "start")...)
	}
	if err == nil && res.Code == 0 {
		return &pb.StackResult{Ok: true}, nil
	}
	r2, err2 := dockercli.Run(ctx, 30*time.Second, "start", "deplo-"+slug)
	if err2 == nil && r2.Code == 0 {
		return &pb.StackResult{Ok: true}, nil
	}
	return &pb.StackResult{Ok: false, Error: stackFailure(res, err, r2, err2)}, nil
}

// DestroyStack stops and removes a stack (compose down, falling back to rm -f).
func (s *Service) DestroyStack(ctx context.Context, ref *pb.StackRef) (*pb.StackResult, error) {
	slug := ref.GetSlug()
	if err := validateSlug(slug); err != nil {
		return nil, err
	}
	defer s.lockStack(slug)()
	s.dropLeftStandIn(slug)
	return s.destroyStack(ctx, ref)
}

// destroyStack is DestroyStack for a caller that already holds the stack's lock.
func (s *Service) destroyStack(ctx context.Context, ref *pb.StackRef) (*pb.StackResult, error) {
	slug := ref.GetSlug()
	previewNets := stackPreviewNetworks(ctx, slug)
	if !isFile(s.stackPath(slug)) {
		r2, err := removeStackContainers(ctx, slug)
		if err != nil {
			return &pb.StackResult{Ok: false, Error: err.Error()}, nil
		}
		reclaimed := s.reclaimVolumes(ctx, ref.GetReclaimVolumes())
		if r2.Code == 0 {
			removePreviewNetworks(ctx, previewNets)
			s.removeStackFiles(slug)
			return &pb.StackResult{Ok: true, Error: reclaimed}, nil
		}
		return &pb.StackResult{Ok: false, Error: strings.TrimSpace(r2.Stderr)}, nil
	}
	downArgs := s.composeCtl(slug, "down", "--remove-orphans")
	if ref.GetRemoveVolumes() {
		downArgs = append(downArgs, "-v")
	}
	res, err := dockercli.Run(ctx, 90*time.Second, downArgs...)
	reclaimed := s.reclaimVolumes(ctx, ref.GetReclaimVolumes())
	if err == nil && res.Code == 0 {
		s.removeStackFiles(slug)
		removePreviewNetworks(ctx, previewNets)
		return &pb.StackResult{Ok: true, Error: reclaimed}, nil
	}
	r2, err := removeStackContainers(ctx, slug)
	if err != nil {
		return &pb.StackResult{Ok: false, Error: err.Error()}, nil
	}
	if r2.Code == 0 {
		removePreviewNetworks(ctx, previewNets)
		// With the containers gone nothing holds the volumes: what the first down left can go now.
		if res, err := dockercli.Run(ctx, 90*time.Second, downArgs...); err == nil && res.Code == 0 {
			reclaimed = s.reclaimVolumes(ctx, ref.GetReclaimVolumes())
			s.removeStackFiles(slug)
			return &pb.StackResult{Ok: true, Error: reclaimed}, nil
		}
		// A compose file Docker cannot read never comes down: what compose made goes by its label instead.
		if err := removeProjectLeft(ctx, slug, ref.GetRemoveVolumes()); err == nil {
			s.removeStackFiles(slug)
			return &pb.StackResult{Ok: true, Error: s.reclaimVolumes(ctx, ref.GetReclaimVolumes())}, nil
		}
	}
	if ref.GetRemoveVolumes() {
		msg := r2.Stderr
		if msg == "" {
			msg = "down -v failed; container force-removed but the named volume was not reclaimed (stack file kept for retry)"
		}
		if reclaimed != "" {
			msg += "; " + reclaimed
		}
		return &pb.StackResult{Ok: false, Error: msg}, nil
	}
	return &pb.StackResult{Ok: r2.Code == 0, Error: r2.Stderr}, nil
}

func removeStackContainers(ctx context.Context, slug string) (dockercli.Result, error) {
	args := []string{"rm", "-f", "deplo-" + slug}
	ls, err := dockercli.Run(ctx, 30*time.Second, "ps", "-aq",
		"--filter", "label=com.docker.compose.project=deplo-"+slug)
	if err != nil {
		return ls, err
	}
	if ls.Code == 0 {
		args = append(args, splitLines(ls.Stdout)...)
	}
	return dockercli.Run(ctx, 60*time.Second, args...)
}

// removeProjectLeft removes the networks, and the volumes if asked to, that compose made for a stack.
func removeProjectLeft(ctx context.Context, slug string, volumes bool) error {
	kinds := []string{"network"}
	if volumes {
		kinds = append(kinds, "volume")
	}
	for _, kind := range kinds {
		res, err := dockercli.Run(ctx, 30*time.Second, kind, "ls", "-q",
			"--filter", "label=com.docker.compose.project=deplo-"+slug)
		if names := splitLines(res.Stdout); err == nil && res.Code == 0 && len(names) > 0 {
			res, err = dockercli.Run(ctx, 60*time.Second, append([]string{kind, "rm"}, names...)...)
		}
		if err != nil {
			return err
		}
		if res.Code != 0 {
			return errors.New(strings.TrimSpace(res.Stderr))
		}
	}
	return nil
}

func (s *Service) removeStackFiles(slug string) {
	s.restartWatch().forget(slug)
	_ = os.Remove(s.stackPath(slug))
	_ = os.Remove(s.legacyEnvPath(slug))
	_ = os.Remove(filepath.Join(s.stackDir, "files", slug, ".env"))
	_ = os.RemoveAll(s.filesRoot(slug))
	s.removeWorkingCopy(slug)
}

func (s *Service) reclaimVolumes(ctx context.Context, names []string) string {
	var failed []string
	for _, name := range names {
		if !strings.HasPrefix(name, "deplo-") || strings.ContainsAny(name, " \t/") {
			continue
		}
		vctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		res, err := dockercli.Run(vctx, 20*time.Second, "volume", "rm", "-f", name)
		cancel()
		if err != nil {
			failed = append(failed, name+": "+err.Error())
			continue
		}
		if res.Code != 0 {
			failed = append(failed, name+": "+strings.TrimSpace(res.Stderr))
		}
	}
	if len(failed) == 0 {
		return ""
	}
	return "could not reclaim " + strings.Join(failed, "; ")
}

// Reroute re-renders a running stack in place: the control plane changed the stack's domain/label set (or rotated env) and ships the freshly rendered compose, env and mount files so the agent rewrites them and runs `up -d` to pick up the new config WITHOUT a rebuild.
func (s *Service) Reroute(ctx context.Context, req *pb.RerouteRequest) (*pb.StackResult, error) {
	slug := req.GetSlug()
	if err := validateSlug(slug); err != nil {
		return nil, err
	}
	leave, _, gerr := s.gate.enter(ctx, slug, false, appGateWait, nil)
	if gerr != nil {
		return &pb.StackResult{Ok: false, Error: fmt.Sprintf("this app was still paused by a backup after %s: %v", spoken(appGateWait), gerr)}, nil
	}
	defer leave()
	defer s.lockStack(slug)()
	return s.rerouteLocked(ctx, req)
}

// composeServiceName is what compose accepts as a service's name.
var composeServiceName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$`)

// rerouteLocked is Reroute for a caller that holds the stack's lock.
func (s *Service) rerouteLocked(ctx context.Context, req *pb.RerouteRequest) (out *pb.StackResult, _ error) {
	slug := req.GetSlug()
	name := "deplo-" + slug

	if req.GetComposeYaml() == "" {
		return &pb.StackResult{Ok: false, Error: "reroute request missing rendered compose"}, nil
	}
	if err := s.checkStackBinds(slug, req.GetComposeYaml(), req.GetFilesBindSources()); err != nil {
		return &pb.StackResult{Ok: false, Error: err.Error()}, nil
	}

	if err := os.MkdirAll(s.stackDir, 0o755); err != nil {
		return &pb.StackResult{Ok: false, Error: "create stack dir: " + err.Error()}, nil
	}
	if err := s.ensureTenantNetwork(ctx, req.GetNetwork()); err != nil {
		return &pb.StackResult{Ok: false, Error: "ensure network: " + err.Error()}, nil
	}

	stackFile := s.stackPath(slug)
	was, readErr := os.ReadFile(stackFile)
	if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
		return &pb.StackResult{Ok: false, Error: "read stack file: " + readErr.Error()}, nil
	}
	// The panel reads this file back to tell what still has to change: one that never came up must not stay in it.
	defer func() {
		if readErr == nil && !out.GetOk() {
			if err := writeFileAtomic(stackFile, was, 0o600); err != nil {
				log.Printf("deplo-agent: put the stack file of %s back: %v", slug, err)
			}
		}
	}()
	if err := writeFileAtomic(stackFile, []byte(req.GetComposeYaml()), 0o600); err != nil {
		return &pb.StackResult{Ok: false, Error: "write stack file: " + err.Error()}, nil
	}

	if len(req.GetMounts()) > 0 {
		discard := &emitter{send: func(*pb.DeployEvent) error { return nil }}
		if err := s.writeMountFiles(slug, req.GetMounts(), discard); err != nil {
			return &pb.StackResult{Ok: false, Error: "write mount files: " + err.Error()}, nil
		}
	}

	envFile := ""
	projectDir := ""
	if len(req.GetEnv()) > 0 {
		var err error
		if envFile, projectDir, err = s.writeComposeEnv(slug, req.GetEnv()); err != nil {
			return &pb.StackResult{Ok: false, Error: "write env file: " + err.Error()}, nil
		}
	} else if root := s.filesRoot(slug); isFile(filepath.Join(root, ".env")) {
		// A stack deployed with no variables still finds its relative configs, secrets and env files here.
		envFile, projectDir = os.DevNull, root
	}
	if err := admitStackImages(ctx, composeBaseArgs(name, stackFile, envFile, projectDir), req.GetPullImages()); err != nil {
		return &pb.StackResult{Ok: false, Error: err.Error()}, nil
	}
	if err := s.stripSourceLinks(slug); err != nil {
		return &pb.StackResult{Ok: false, Error: err.Error()}, nil
	}
	// Past here a caller that goes away must not leave the App half recreated.
	ctx = context.WithoutCancel(ctx)
	// Again, after the pulls: the stack still running could have swapped a link in since.
	if err := s.checkStackBinds(slug, req.GetComposeYaml(), req.GetFilesBindSources()); err != nil {
		return &pb.StackResult{Ok: false, Error: err.Error()}, nil
	}
	if only := req.GetServices(); len(only) > 0 {
		for _, svc := range only {
			if !composeServiceName.MatchString(svc) {
				return &pb.StackResult{Ok: false, Error: fmt.Sprintf("%q is not a compose service", svc)}, nil
			}
		}
		args := append(composeBaseArgs(name, stackFile, envFile, projectDir), "up", "-d", "--no-deps")
		args = append(append(args, sanitizeComposeArgs(req.GetComposeUpArgs())...), only...)
		res, err := dockercli.Run(ctx, stackUpTimeout, args...)
		if err != nil {
			return &pb.StackResult{Ok: false, Error: err.Error()}, nil
		}
		return &pb.StackResult{Ok: res.Code == 0, Error: res.Stderr}, nil
	}
	held := heldBack(ctx, name, lateServices(req.GetComposeYaml(), nil))
	composeArgs := withoutLate(composeUpArgs(name, stackFile, envFile, projectDir, false, req.GetComposeUpArgs()), held)

	res, err := dockercli.Run(ctx, stackUpTimeout, composeArgs...)
	if err == nil && res.Code == 0 && len(held) > 0 {
		// ponytail: a reroute carries no ready check, so "ready" here is the rest of the stack being up.
		res, err = dockercli.Run(ctx, stackUpTimeout, lateUp(composeBaseArgs(name, stackFile, envFile, projectDir), held)...)
	}
	if err != nil {
		return &pb.StackResult{Ok: false, Error: err.Error()}, nil
	}
	return &pb.StackResult{Ok: res.Code == 0, Error: res.Stderr}, nil
}

// ReadStack returns the rendered stack YAML on disk for a slug so the control plane can preview/diff it before a reroute.
func (s *Service) ReadStack(ctx context.Context, ref *pb.StackRef) (*pb.ReadStackResponse, error) {
	if err := validateSlug(ref.GetSlug()); err != nil {
		return &pb.ReadStackResponse{Exists: false, Yaml: ""}, nil
	}
	out := &pb.ReadStackResponse{}
	if contents, err := os.ReadFile(s.stackPath(ref.GetSlug())); err == nil {
		out.Exists, out.Yaml = true, string(contents)
	}
	return out, nil
}
