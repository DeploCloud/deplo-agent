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

func TestMemAndSwapFree_keepsSwapApart(t *testing.T) {
	mi := filepath.Join(t.TempDir(), "meminfo")
	mustWrite(t, mi, "MemTotal:       8000000 kB\nMemAvailable:   1048576 kB\nSwapFree:       2097152 kB\n")
	orig := procMeminfo
	procMeminfo = mi
	t.Cleanup(func() { procMeminfo = orig })
	avail, swap, ok := memAndSwapFree()
	if !ok || avail != 1<<30 || swap != 2<<30 {
		t.Fatalf("memAndSwapFree = %d, %d, %v, want 1 GiB and 2 GiB", avail, swap, ok)
	}
}

// The build takes the RAM above the host's reserve, swap for the rest, and is refused below 2 GB of RAM.
func TestDevBuildBudget(t *testing.T) {
	const gb = int64(1 << 30)
	for _, c := range []struct {
		name                   string
		total, avail, swapFree int64
		capped                 bool
		ram, swap, add         int64
		refused                string
	}{
		{name: "a large host builds in RAM", total: 32 * gb, avail: 20 * gb, capped: true, ram: 5 * gb, swap: 0},
		{name: "8 GB: the rest in swap, added when the host has none", total: 8 * gb, avail: 5 * gb, capped: true, ram: 4 * gb, swap: gb, add: gb},
		{name: "the host's own swap is used first", total: 8 * gb, avail: 4 * gb, swapFree: 4 * gb, capped: true, ram: 3 * gb, swap: 2 * gb},
		{name: "below 2 GB of RAM it is refused", total: 8 * gb, avail: 2 * gb, capped: true, refused: "needs 3.0 GB of free memory, 1.0 GB of it left to the apps, and this server has 2.0 GB"},
		{name: "the reserve grows with the host", total: 40 * gb, avail: 5 * gb, capped: true, refused: "needs 6.0 GB of free memory, 4.0 GB of it left"},
		{name: "nothing holds the build to its share: all in RAM", total: 8 * gb, avail: 5 * gb, refused: "needs 6.0 GB of free memory"},
	} {
		ram, swap, add, refused := devBuildBudget(c.total, c.avail, c.swapFree, c.capped)
		if c.refused != "" {
			if !strings.Contains(refused, c.refused) {
				t.Errorf("%s: refused %q, want %q", c.name, refused, c.refused)
			}
			continue
		}
		if refused != "" || ram != c.ram || swap != c.swap || add != c.add {
			t.Errorf("%s: ram %d swap %d add %d refused %q, want %d %d %d", c.name, ram, swap, add, refused, c.ram, c.swap, c.add)
		}
	}
}

// A developer-mode build caps its steps lower than 75% of RAM with the swap it may use, and both go back once it ends.
func TestCapBuildStepsAt_appliesTheTighterCapWhileItRuns(t *testing.T) {
	dir := fakeCgroupTree(t, "cpu io memory pids\n")
	_, plain := capBuildSteps()
	limit, release := capBuildStepsAt(3<<30, 2<<30)
	if limit != 3<<30 {
		t.Fatalf("limit = %d, want 3 GiB", limit)
	}
	step := fakeStepCgroup(t, dir, buildStepCgroupPrefix+"dev")
	waitForFile(t, filepath.Join(step, "memory.max"), strconv.FormatInt(3<<30, 10))
	waitForFile(t, filepath.Join(step, "memory.swap.max"), strconv.FormatInt(2<<30, 10))
	release()
	after := fakeStepCgroup(t, dir, buildStepCgroupPrefix+"after")
	waitForFile(t, filepath.Join(after, "memory.max"), "6442450944")
	time.Sleep(300 * time.Millisecond)
	if got := readTrim(t, filepath.Join(after, "memory.swap.max")); got != "max" {
		t.Fatalf("an app build's memory.swap.max = %q, want it left alone", got)
	}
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
