package server

import (
	"context"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// Developer mode: Deplo built from one commit of its own repository, then installed like a release.
const (
	controlPlaneRepo     = "https://github.com/DeploCloud/deplo"
	controlPlaneDevImage = "deplo-dev"
	// The most one step of the build may use, and the least this host needs free to start it:
	// Deplo's `next build` was measured to need more than 4 GB.
	devBuildMemory int64 = 5 << 30
)

var devBuildRunning sync.Mutex

func (s *Service) updateControlPlaneFromCommit(ctx context.Context, hint, version, commit string) (*pb.UpdateControlPlaneResponse, error) {
	if !fullCommitSha.MatchString(commit) {
		return nil, status.Errorf(codes.InvalidArgument, "%q is not a full commit SHA", commit)
	}
	if version == "" {
		return nil, status.Error(codes.InvalidArgument, "a commit is installed as the version its package.json names")
	}
	dir, failure := controlPlaneInstall(ctx, hint)
	if failure != "" {
		return &pb.UpdateControlPlaneResponse{Ok: false, Error: failure}, nil
	}
	if free, ok := memFree(); ok && free < uint64(devBuildMemory) {
		return &pb.UpdateControlPlaneResponse{Ok: false, Error: fmt.Sprintf(
			"Building Deplo needs %s of free memory, and this server has %s currently.", gib(uint64(devBuildMemory)), gib(free))}, nil
	}
	if !devBuildRunning.TryLock() {
		return &pb.UpdateControlPlaneResponse{Ok: false, Error: "Deplo is already being built on this server."}, nil
	}
	log, err := os.OpenFile(controlPlaneUpdateLog, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		devBuildRunning.Unlock()
		return &pb.UpdateControlPlaneResponse{Ok: false, Error: fmt.Sprintf("could not open %s: %v", controlPlaneUpdateLog, err)}, nil
	}
	go func() {
		defer devBuildRunning.Unlock()
		defer log.Close()
		if err := s.buildAndInstall(context.Background(), dir, version, commit, log); err != nil {
			fmt.Fprintf(log, "[deplo] %v\n", err)
		}
	}()
	return &pb.UpdateControlPlaneResponse{Ok: true, LogPath: controlPlaneUpdateLog}, nil
}

func (s *Service) buildAndInstall(ctx context.Context, dir, version, commit string, log io.Writer) error {
	short := commit[:7]
	fmt.Fprintf(log, "[deplo] building Deplo from commit %s\n", short)
	src, err := os.MkdirTemp(s.buildTmpDir, "deplo-self-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(src)
	e := &emitter{send: func(ev *pb.DeployEvent) error {
		if l := ev.GetLog(); l != nil {
			fmt.Fprintln(log, l.GetText())
		}
		return nil
	}}
	if err := fetchCommit(ctx, e, src, controlPlaneRepo, controlPlaneRepo, "", commit); err != nil {
		return fmt.Errorf("could not fetch commit %s: %v", short, err)
	}
	removeOldDevImages(ctx)

	image := controlPlaneDevImage + ":" + commit[:12]
	args := []string{"build", "-t", image, "--build-arg", "DEPLO_COMMIT=" + commit, "--build-arg", "DEPLO_DEV_BUILD=1", src}
	limit, release := capBuildStepsAt(devBuildMemory)
	tail := &lineTail{max: 200}
	code, err := dockercli.StreamEnv(ctx, buildTimeout, func(l string) { tail.add(l); fmt.Fprintln(log, l) },
		[]string{"DOCKER_BUILDKIT=1"}, args...)
	release()
	if err != nil {
		return fmt.Errorf("%s", buildRunError("docker build", err))
	}
	if code != 0 {
		msg := fmt.Sprintf("the build of %s failed (exit %d)", short, code)
		if hint := memoryKilled(tail.lines, limit); hint != "" {
			msg += ". " + hint
		}
		return fmt.Errorf("%s", msg)
	}
	script, err := installerScript(ctx, dir, installerAt(commit))
	if err != nil {
		return err
	}
	return startInstaller(script, dir, version, image)
}

// removeOldDevImages keeps the one Deplo runs on: with the build that follows, a rollback still has its image.
func removeOldDevImages(ctx context.Context) {
	res, err := dockercli.Run(ctx, 20*time.Second, "image", "ls", "--format", "{{.Repository}}:{{.Tag}}", controlPlaneDevImage)
	if err != nil || res.Code != 0 {
		return
	}
	for _, ref := range strings.Fields(res.Stdout) {
		if strings.HasPrefix(ref, controlPlaneDevImage+":") {
			_, _ = dockercli.Run(ctx, 30*time.Second, "image", "rm", ref)
		}
	}
}

// memFree is the memory a build can take on this host, swap included.
func memFree() (uint64, bool) {
	b, err := os.ReadFile(procMeminfo)
	if err != nil {
		return 0, false
	}
	var avail, swap uint64
	var found bool
	for _, l := range strings.Split(string(b), "\n") {
		f := strings.Fields(l)
		if len(f) < 2 {
			continue
		}
		kb, err := strconv.ParseUint(f[1], 10, 64)
		if err != nil {
			continue
		}
		switch f[0] {
		case "MemAvailable:":
			avail, found = kb<<10, true
		case "SwapFree:":
			swap = kb << 10
		}
	}
	return avail + swap, found
}

func gib(b uint64) string {
	return fmt.Sprintf("%.1f GB", float64(b)/(1<<30))
}
