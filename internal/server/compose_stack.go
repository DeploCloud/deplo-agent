package server

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// startStack writes the admitted stack and brings it up under the stack lock, so a Reroute, Stop
// or Destroy of the same app cannot interleave with it. Builds stay outside the lock.
func (s *Service) startStack(ctx context.Context, req *pb.DeployRequest, standIn bool, e *emitter) bool {
	defer s.lockStack(req.GetSlug())()
	return s.upLocked(ctx, req, standIn, e)
}

// upLocked writes the stack and runs compose up; the caller holds the stack's lock. standIn: a copy of the
// new version serves meanwhile, so what compose replaces gives its visitors up first.
func (s *Service) upLocked(ctx context.Context, req *pb.DeployRequest, standIn bool, e *emitter) bool {
	envFile, projectDir, ok := s.writeStackFiles(req, e)
	if !ok {
		return false
	}
	if req.GetBuildKind() == pb.BuildKind_BUILD_KIND_COMPOSE && !s.stripWorkingCopyLinks(req.GetSlug(), e) {
		return false
	}
	if !s.adoptVolumes(ctx, req, e) {
		return false
	}
	// Again, after the pulls and builds: the release still running could have swapped a link in since.
	if err := s.checkStackBinds(req.GetSlug(), req.GetComposeYaml(), req.GetFilesBindSources()); err != nil {
		e.result(false, err.Error(), "")
		return false
	}
	composeArgs := composeUpArgs("deplo-"+req.GetSlug(), s.stackPath(req.GetSlug()), envFile, projectDir,
		req.GetForceRecreate(), req.GetComposeUpArgs())
	if late := lateServices(req.GetComposeYaml(), req.GetStartAfterReady()); len(late) > 0 {
		composeArgs = withoutLate(composeArgs, heldBack(ctx, "deplo-"+req.GetSlug(), late))
		e.lateArgs = lateUp(composeBaseArgs("deplo-"+req.GetSlug(), s.stackPath(req.GetSlug()), envFile, projectDir), late)
	}
	if standIn {
		defer s.drain(aboutToStop(ctx, dockerConfigEnv(req), composeArgs), e)()
	}
	upLog := "docker compose up -d"
	if req.GetForceRecreate() {
		upLog += " --force-recreate"
	}
	if extra := sanitizeComposeArgs(req.GetComposeUpArgs()); len(extra) > 0 {
		upLog += " " + strings.Join(extra, " ")
	}
	e.log("command", upLog)
	tail := &lineTail{max: 50}
	forks := teamForks(req)
	code, err := dockercli.StreamEnv(ctx, 15*time.Minute, func(l string) { tail.add(l); e.log("info", l) },
		dockerConfigEnv(req), composeArgs...)
	if err != nil {
		e.result(false, "compose up: "+err.Error(), "")
		return false
	}
	if code != 0 {
		msg := fmt.Sprintf("docker compose up failed (exit %d)", code)
		if processLimitHit(req, forks) {
			e.quotaFailure = pb.QuotaFailure_QUOTA_FAILURE_PROCESSES
			msg += ". " + processesMessage
		} else if hint := startHint(0, tail.lines); hint != "" {
			msg += ". " + hint
		}
		e.result(false, msg, "")
		return false
	}
	return true
}

func (s *Service) writeStackFiles(req *pb.DeployRequest, e *emitter) (envFile, projectDir string, ok bool) {
	stackFile := s.stackPath(req.GetSlug())
	if err := writeFileAtomic(stackFile, []byte(req.GetComposeYaml()), 0o600); err != nil {
		e.result(false, "write stack file: "+err.Error(), "")
		return "", "", false
	}
	if !isStack(req) {
		return "", "", true
	}
	envFile, projectDir, err := s.writeComposeEnv(req.GetSlug(), req.GetEnv())
	if err != nil {
		e.result(false, "write env file: "+err.Error(), "")
		return "", "", false
	}
	if req.GetBuildKind() == pb.BuildKind_BUILD_KIND_COMPOSE {
		projectDir, _ = s.sourceProjectDir(req)
	}
	return envFile, projectDir, true
}

// writeReadableStack is writeStackFiles for a stack Docker can read. One it cannot never stays on disk: the release
// still running would neither stop nor start, and a delete would leave its data behind.
func (s *Service) writeReadableStack(ctx context.Context, req *pb.DeployRequest, e *emitter) (envFile, projectDir string, ok bool) {
	stackFile := s.stackPath(req.GetSlug())
	was, readErr := os.ReadFile(stackFile)
	envFile, projectDir, ok = s.writeStackFiles(req, e)
	if !ok {
		return "", "", false
	}
	res, err := dockercli.RunEnv(ctx, 2*time.Minute, dockerConfigEnv(req),
		append(composeBaseArgs("deplo-"+req.GetSlug(), stackFile, envFile, projectDir), "config", "--quiet")...)
	if err == nil && res.Code == 0 {
		return envFile, projectDir, true
	}
	switch {
	case readErr == nil:
		err = errors.Join(err, writeFileAtomic(stackFile, was, 0o600))
	case errors.Is(readErr, os.ErrNotExist):
		err = errors.Join(err, os.Remove(stackFile))
	}
	if ctx.Err() != nil {
		e.result(false, deployCanceled, "")
		return "", "", false
	}
	msg := unreadableStack(stackFile, res.Stderr)
	if err != nil {
		msg += " " + err.Error()
	}
	e.result(false, msg, "")
	return "", "", false
}

func renderComposeEnvFile(env map[string]string) string {
	return sortedEnvLines(env, func(v string) string {
		return `"` + dotenvEscape.Replace(v) + `"`
	})
}

var dotenvEscape = strings.NewReplacer(
	`\`, `\\`,
	`"`, `\"`,
	`$`, `\$`,
	"\n", `\n`,
	"\r", `\r`,
)

func sortedEnvLines(env map[string]string, encode func(string) string) string {
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(encode(env[k]))
		b.WriteByte('\n')
	}
	return b.String()
}

func (s *Service) writeMountFiles(slug string, mounts []*pb.MountFile, e *emitter) error {
	if len(mounts) == 0 {
		return nil
	}
	for _, m := range mounts {
		if _, err := s.writeBytes(slug, m.GetPath(), []byte(m.GetContent())); err != nil {
			if status.Code(err) == codes.InvalidArgument {
				e.log("warn", "Skipping unsafe mount path: "+m.GetPath()+" ("+status.Convert(err).Message()+")")
				continue
			}
			return err
		}
	}
	return nil
}

func (s *Service) writeComposeEnv(slug string, env map[string]string) (string, string, error) {
	projectDir := filepath.Join(s.stackDir, "files", slug)
	if err := os.MkdirAll(projectDir, 0o700); err != nil {
		return "", "", err
	}
	envFile := filepath.Join(projectDir, ".env")
	// The app's containers can write this folder: a rename replaces whatever link, FIFO or device
	// node they left at .env without ever opening it.
	if err := writeFileAtomic(envFile, []byte(renderComposeEnvFile(env)), 0o600); err != nil {
		return "", "", err
	}
	_ = os.Remove(s.legacyEnvPath(slug))
	return envFile, projectDir, nil
}

func composeUpArgs(project, stackFile, envFile, projectDir string, forceRecreate bool, extra []string) []string {
	args := []string{"compose", "-p", project, "-f", stackFile}
	if projectDir != "" {
		args = append(args, "--project-directory", projectDir)
	}
	if envFile != "" {
		args = append(args, "--env-file", envFile)
	}
	args = append(args, "up", "-d", "--remove-orphans")
	if forceRecreate {
		args = append(args, "--force-recreate")
	}
	return append(args, sanitizeComposeArgs(extra)...)
}

const composeArgAlphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._:/=,+@-"

// composeUpFlags is compose up's own flags, the panel's list (lib/deploy/compose-args.ts): a glued
// -pNAME or -df/path is none of them.
var composeUpFlags = map[string]bool{
	"--abort-on-container-exit": true, "--abort-on-container-failure": true, "--always-recreate-deps": true,
	"--attach": true, "--attach-dependencies": true, "--build": true, "-d": true, "--detach": true,
	"--dry-run": true, "--exit-code-from": true, "--force-recreate": true, "--menu": true, "--no-attach": true,
	"--no-build": true, "--no-color": true, "--no-deps": true, "--no-log-prefix": true, "--no-recreate": true,
	"--no-start": true, "--profile": true, "--pull": true, "--quiet-build": true, "--quiet-pull": true,
	"--remove-orphans": true, "-V": true, "--renew-anon-volumes": true, "--scale": true, "-t": true,
	"--timeout": true, "--timestamps": true, "--wait": true, "--wait-timeout": true, "-w": true,
	"--watch": true, "-y": true, "--yes": true,
}

func sanitizeComposeArgs(extra []string) []string {
	const maxArgs, maxLen = 24, 128
	if len(extra) == 0 || len(extra) > maxArgs || !strings.HasPrefix(extra[0], "-") {
		return nil
	}
	for _, a := range extra {
		if a == "" || len(a) > maxLen {
			return nil
		}
		for _, r := range a {
			if !strings.ContainsRune(composeArgAlphabet, r) {
				return nil
			}
		}
		name, _, _ := strings.Cut(a, "=")
		if strings.HasPrefix(a, "-") && !composeUpFlags[name] {
			return nil
		}
	}
	return extra
}
