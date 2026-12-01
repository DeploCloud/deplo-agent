package server

import (
	"context"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// A commit reaches git and the build as an argument: anything but a full SHA is refused before either runs.
func TestUpdateControlPlane_commitMustBeAFullShaWithItsVersion(t *testing.T) {
	sha := strings.Repeat("a", 40)
	for _, req := range []*pb.UpdateControlPlaneRequest{
		{Version: "0.8.4", Commit: "abc1234"},
		{Version: "0.8.4", Commit: "main"},
		{Version: "0.8.4", Commit: sha[:39] + "; rm -rf /"},
		{Commit: sha},
	} {
		_, err := (&Service{}).UpdateControlPlane(context.Background(), req)
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%+v: err = %v, want InvalidArgument", req, err)
		}
	}
}

func TestInstallerAt_aCommitNamesItsOwnInstaller(t *testing.T) {
	sha := strings.Repeat("b", 40)
	if got, want := installerAt(sha), installerBase+sha+"/install.sh"; got != want {
		t.Fatalf("installerAt = %q, want %q", got, want)
	}
	if got := installerURL("0.8.4"); got != installerBase+"v0.8.4/install.sh" {
		t.Fatalf("installerURL = %q", got)
	}
}

func TestMemFree_countsSwap(t *testing.T) {
	mi := filepath.Join(t.TempDir(), "meminfo")
	mustWrite(t, mi, "MemTotal:       8000000 kB\nMemAvailable:   1048576 kB\nSwapFree:       1048576 kB\n")
	orig := procMeminfo
	procMeminfo = mi
	t.Cleanup(func() { procMeminfo = orig })
	free, ok := memFree()
	if !ok || free != 2<<30 {
		t.Fatalf("memFree = %d, %v, want 2 GiB", free, ok)
	}
}

// A developer-mode build caps its steps lower than 75% of RAM, and the cap goes back up once it ends.
func TestCapBuildStepsAt_appliesTheTighterCapWhileItRuns(t *testing.T) {
	dir := fakeCgroupTree(t, "cpu io memory pids\n")
	_, plain := capBuildSteps()
	limit, release := capBuildStepsAt(devBuildMemory)
	if limit != devBuildMemory {
		t.Fatalf("limit = %d, want %d", limit, devBuildMemory)
	}
	step := fakeStepCgroup(t, dir, buildStepCgroupPrefix+"dev")
	waitForFile(t, filepath.Join(step, "memory.max"), strconv.FormatInt(devBuildMemory, 10))
	release()
	after := fakeStepCgroup(t, dir, buildStepCgroupPrefix+"after")
	waitForFile(t, filepath.Join(after, "memory.max"), "6442450944")
	plain()
}

func waitForFile(t *testing.T, path, want string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for readTrim(t, path) != want {
		if time.Now().After(deadline) {
			t.Fatalf("%s = %q, want %q", path, readTrim(t, path), want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestCapabilities_advertisesCommitUpdate(t *testing.T) {
	if !containsString(Capabilities, "control-plane.update.commit") {
		t.Error(`Capabilities must advertise "control-plane.update.commit"`)
	}
}
