package server

import (
	"context"
	"fmt"
	"io"
	stdlog "log"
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
	// What the build may use, RAM and swap together: Deplo's `next build` was measured to need more than 4 GB.
	devBuildMemory int64 = 5 << 30
	// Below this much RAM the build would spend its time in swap.
	devBuildMinRAM int64 = 2 << 30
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
	if !devBuildRunning.TryLock() {
		return &pb.UpdateControlPlaneResponse{Ok: false, Error: "Deplo is already being built on this server."}, nil
	}
	ram, swap, swapFile, failure := s.devBuildMemory()
	if failure != "" {
		devBuildRunning.Unlock()
		return &pb.UpdateControlPlaneResponse{Ok: false, Error: failure}, nil
	}
	log, err := os.OpenFile(controlPlaneUpdateLog, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		removeBuildSwap(swapFile)
		devBuildRunning.Unlock()
		return &pb.UpdateControlPlaneResponse{Ok: false, Error: fmt.Sprintf("could not open %s: %v", controlPlaneUpdateLog, err)}, nil
	}
	go func() {
		defer devBuildRunning.Unlock()
		defer removeBuildSwap(swapFile)
		defer log.Close()
		if err := s.buildAndInstall(context.Background(), dir, version, commit, ram, swap, log); err != nil {
			fmt.Fprintf(log, "[deplo] %v\n", err)
		}
	}()
	return &pb.UpdateControlPlaneResponse{Ok: true, LogPath: controlPlaneUpdateLog}, nil
}

// devBuildMemory is the RAM and swap the build may use, adding a swap file for what the host lacks,
// or why it cannot run; on a host it cannot read, the 5 GB cap alone, as before.
func (s *Service) devBuildMemory() (ram, swap int64, swapFile, failure string) {
	avail, swapFree, ok := memAndSwapFree()
	if !ok {
		return devBuildMemory, -1, "", ""
	}
	ram, swap, add, failure := devBuildBudget(hostMemTotal(), avail, swapFree, buildCapLayout(buildStepCgroupDir) == "")
	if failure != "" || add == 0 {
		return ram, swap, "", failure
	}
	swapFile, err := addBuildSwap(s.dataBase, add)
	if err != nil {
		return 0, 0, "", fmt.Sprintf("This server has %s of free memory, so building Deplo needs %s of temporary swap, which could not be added: %v.",
			gib(avail), gib(add), err)
	}
	stdlog.Printf("deplo-agent: building Deplo with %s of memory and %s of swap (%s added)", gib(ram), gib(swap), gib(add))
	return ram, swap, swapFile, ""
}

// devBuildBudget splits the build's memory between the RAM above the host's reserve and swap, and
// names the swap still to add; capped is false where no cgroup would hold the build to its share.
func devBuildBudget(total, avail, swapFree int64, capped bool) (ram, swap, add int64, failure string) {
	reserve := buildReserve(total)
	least := devBuildMinRAM
	if !capped {
		least = devBuildMemory
	}
	ram = min(avail-reserve, devBuildMemory)
	if ram < least {
		return 0, 0, 0, fmt.Sprintf("Building Deplo needs %s of free memory, %s of it left to the apps, and this server has %s free right now.",
			gib(least+reserve), gib(reserve), gib(avail))
	}
	swap = devBuildMemory - ram
	return ram, swap, max(swap-swapFree, 0), ""
}

func (s *Service) buildAndInstall(ctx context.Context, dir, version, commit string, ram, swap int64, log io.Writer) error {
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
	limit, release := capBuildStepsAt(ram, swap)
	if limit > 0 {
		limit += max(swap, 0)
	}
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

// memAndSwapFree is the memory free for a build on this host right now, and the swap free beside it.
func memAndSwapFree() (avail, swap int64, ok bool) {
	b, err := os.ReadFile(procMeminfo)
	if err != nil {
		return 0, 0, false
	}
	for _, l := range strings.Split(string(b), "\n") {
		f := strings.Fields(l)
		if len(f) < 2 {
			continue
		}
		kb, err := strconv.ParseInt(f[1], 10, 64)
		if err != nil {
			continue
		}
		switch f[0] {
		case "MemAvailable:":
			avail, ok = kb<<10, true
		case "SwapFree:":
			swap = kb << 10
		}
	}
	return avail, swap, ok
}

func gib(b int64) string {
	return fmt.Sprintf("%.1f GB", float64(b)/(1<<30))
}
