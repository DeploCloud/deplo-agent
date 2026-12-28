package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

func composeBaseArgs(project, stackFile, envFile, projectDir string) []string {
	args := []string{"compose", "-p", project, "-f", stackFile}
	if projectDir != "" {
		args = append(args, "--project-directory", projectDir)
	}
	if envFile != "" {
		args = append(args, "--env-file", envFile)
	}
	return args
}

func (s *Service) prepareStackImages(ctx context.Context, req *pb.DeployRequest, base []string, e *emitter) ([]string, bool) {
	env := dockerConfigEnv(req)
	steps := [][]string{
		stackPullArgs(base),
		append(append([]string{}, base...), "build",
			"--build-arg", "BUILDKIT_CACHE_MOUNT_NS="+s.cacheNamespace(req.GetSlug())),
	}
	if req.GetPullBaseImages() {
		steps[1] = append(steps[1], "--pull")
	}
	if req.GetBuildKind() != pb.BuildKind_BUILD_KIND_COMPOSE && !stackBuilds(req.GetComposeYaml()) {
		steps = steps[:1]
	} else if held := s.prebuiltImages(ctx, req); len(held) > 0 {
		e.log("info", "Using the images already on this server: "+strings.Join(held, ", "))
		steps = steps[:1]
	}
	for _, args := range steps {
		verb := args[len(base)]
		if verb == "build" && req.GetTeamQuota() != nil {
			if !s.runTeamBuild(ctx, req, args, env, "docker compose build", "", e) {
				return nil, false
			}
			continue
		}
		var limit int64
		timeout := 15 * time.Minute
		if verb == "build" {
			l, release := capBuildSteps()
			defer release()
			limit, timeout = l, buildTimeout
		}
		tail := &lineTail{max: 200}
		code, err := dockercli.StreamEnv(ctx, timeout, func(l string) { tail.add(l); e.log("info", l) }, env, args...)
		if err != nil {
			msg := "docker " + verb + ": " + err.Error()
			if verb == "build" {
				msg = buildRunError("docker compose build", err)
			}
			e.result(false, msg, "")
			return nil, false
		}
		if code != 0 {
			msg := fmt.Sprintf("docker compose %s failed (exit %d)", verb, code)
			if verb == "build" {
				msg = buildFailure("docker compose build", code, tail.lines, limit, req, "")
			}
			e.result(false, msg, "")
			return nil, false
		}
	}
	images, err := composeImages(ctx, env, base)
	if err != nil {
		e.result(false, err.Error(), "")
		return nil, false
	}
	return images, true
}

func stackPullArgs(base []string) []string {
	return append(append([]string{}, base...), "pull", "--ignore-buildable", "--quiet")
}

// prebuiltImages names the images every built service of the stack runs when this server already holds
// all of them (copied from the server that built them), so compose build is skipped. Nil means build.
func (s *Service) prebuiltImages(ctx context.Context, req *pb.DeployRequest) []string {
	if req.GetNoBuildCache() || req.GetPullBaseImages() {
		return nil
	}
	var doc struct {
		Services map[string]struct {
			Build any    `yaml:"build"`
			Image string `yaml:"image"`
		} `yaml:"services"`
	}
	if yaml.Unmarshal([]byte(req.GetComposeYaml()), &doc) != nil {
		return nil
	}
	var refs []string
	for _, svc := range doc.Services {
		if svc.Build == nil {
			continue
		}
		// Only Deplo's own per-release tags: an image it did not name may be stale.
		if validateImageRef(svc.Image) != nil {
			return nil
		}
		if ok, err := imageHeld(ctx, svc.Image); err != nil || !ok {
			return nil
		}
		refs = append(refs, svc.Image)
	}
	slices.Sort(refs)
	return refs
}

// stackBuilds: some service has a build section; a stack of ready-made images skips `compose build`.
// YAML it cannot read counts as building, so compose itself decides.
func stackBuilds(stack string) bool {
	var doc struct {
		Services map[string]struct {
			Build any `yaml:"build"`
		} `yaml:"services"`
	}
	if yaml.Unmarshal([]byte(stack), &doc) != nil {
		return true
	}
	for _, svc := range doc.Services {
		if svc.Build != nil {
			return true
		}
	}
	return false
}

// unreadableStack is why Docker refused a compose file, without the file's path on this server.
func unreadableStack(stackFile, stderr string) string {
	return "Docker can't read this Compose file: " + strings.TrimPrefix(strings.TrimSpace(stderr), "validating "+stackFile+": ")
}

func composeImages(ctx context.Context, env, base []string) ([]string, error) {
	res, err := dockercli.RunEnv(ctx, 2*time.Minute, env, append(append([]string{}, base...), "config", "--images")...)
	if err != nil || res.Code != 0 {
		return nil, errors.New(unreadableStack(base[4], res.Stderr))
	}
	return splitLines(res.Stdout), nil
}

// admitStackImages is Deploy's image admission for a stack already on disk: present images cost
// one inspect each, and only a missing one is pulled, as `up` itself would have. pull fetches every one first.
func admitStackImages(ctx context.Context, base []string, pull bool) error {
	images, err := composeImages(ctx, nil, base)
	if err != nil {
		return err
	}
	if pull {
		res, err := dockercli.Run(ctx, 10*time.Minute, append(append([]string{}, base...), "pull", "--ignore-buildable", "--quiet")...)
		if err == nil && res.Code != 0 {
			err = fmt.Errorf("docker compose pull: %s", strings.TrimSpace(res.Stderr))
		}
		if err != nil {
			return err
		}
	}
	return admitImages(ctx, images, func() error {
		res, err := dockercli.Run(ctx, 2*time.Minute,
			append(append([]string{}, base...), "pull", "--ignore-buildable", "--policy", "missing", "--quiet")...)
		if err == nil && res.Code != 0 {
			err = fmt.Errorf("docker compose pull: %s", strings.TrimSpace(res.Stderr))
		}
		return err
	})
}

// admitImages refuses an image that brings traefik.* labels. One that cannot be inspected is
// pulled once when pull is set, then refused if it still cannot: an unchecked image never starts.
func admitImages(ctx context.Context, images []string, pull func() error) error {
	missing, err := traefikImageCheck(ctx, images)
	if err != nil || len(missing) == 0 {
		return err
	}
	if pull != nil {
		if err := pull(); err != nil {
			return err
		}
		if missing, err = traefikImageCheck(ctx, missing); err != nil {
			return err
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("the image %s could not be inspected on this server, so it was not started", strings.Join(missing, ", "))
	}
	return nil
}

func traefikImageCheck(ctx context.Context, images []string) (missing []string, err error) {
	for _, img := range images {
		res, rerr := dockercli.Run(ctx, 30*time.Second, "image", "inspect", "--format", "{{json .Config.Labels}}", img)
		if rerr != nil || res.Code != 0 {
			missing = append(missing, img)
			continue
		}
		keys, err := traefikLabelKeys(res.Stdout)
		if err != nil {
			return nil, fmt.Errorf("the image %s returned unreadable labels, so it was not started", img)
		}
		if len(keys) > 0 {
			return nil, fmt.Errorf(
				"the image %s carries Traefik labels (%s); put proxy labels in Compose or the app label editor instead of the image",
				img, strings.Join(keys, ", "))
		}
	}
	return missing, nil
}

func traefikLabelKeys(labelsJSON string) ([]string, error) {
	var labels map[string]string
	if err := json.Unmarshal([]byte(strings.TrimSpace(labelsJSON)), &labels); err != nil {
		return nil, err
	}
	var keys []string
	for k := range labels {
		if strings.HasPrefix(strings.ToLower(k), "traefik.") {
			keys = append(keys, k)
		}
	}
	sortStrings(keys)
	return keys, nil
}

func sortStrings(a []string) {
	for i := 1; i < len(a); i++ {
		for j := i; j > 0 && a[j] < a[j-1]; j-- {
			a[j], a[j-1] = a[j-1], a[j]
		}
	}
}

// imageHeld says whether this host has an image; tests replace it.
var imageHeld = func(ctx context.Context, ref string) (bool, error) {
	res, err := dockercli.Run(ctx, 30*time.Second, "image", "inspect", "--format", "{{.Id}}", ref)
	if err != nil {
		return false, err
	}
	return res.Code == 0, nil
}
