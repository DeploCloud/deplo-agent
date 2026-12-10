package server

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

const remappedInfo = `echo '["name=seccomp,profile=builtin","name=userns"]|/var/lib/docker/100000.100000'`

func TestParseUsernsInfo(t *testing.T) {
	for _, c := range []struct {
		out      string
		uid, gid int
		remapped bool
	}{
		{`["name=seccomp,profile=builtin","name=userns"]|/var/lib/docker/100000.100000` + "\n", 100000, 100000, true},
		{`["name=seccomp,profile=builtin","name=cgroupns"]|/var/lib/docker`, 0, 0, false},
		{`["name=userns"]|/var/lib/docker`, 0, 0, false},
		{``, 0, 0, false},
	} {
		uid, gid, on := parseUsernsInfo(c.out)
		if uid != c.uid || gid != c.gid || on != c.remapped {
			t.Errorf("%q: got %d %d %v", c.out, uid, gid, on)
		}
	}
}

// Under userns-remap only the privileged team builder and the host path helpers leave the remap: every other
// container the agent starts keeps the owners an App sees. Without it no container is told anything.
func TestHostUserns_onlyWhereTheHostsRootIsNeeded(t *testing.T) {
	wasNft, wasCT := runNft, conntrackOpens
	t.Cleanup(func() { runNft, conntrackOpens = wasNft, wasCT; hostProbe.at = time.Time{} })
	runNft = func(context.Context, string, ...string) (string, error) { return "", errors.New("no nft") }
	conntrackOpens = func() bool { return false }

	for _, remapped := range []bool{true, false} {
		info := "exit 0"
		if remapped {
			info = remappedInfo
		}
		argv := dockerOnPath(t, `case "$1" in info) `+info+`;; *) cat >/dev/null;; esac`)
		ctx := t.Context()

		hostProbe.at = time.Time{}
		if got := slices.Contains((&Service{}).hostCapabilities(ctx, "29.0.0"), "host.userns-remap"); got != remapped {
			t.Fatalf("remapped %v: Hello says host.userns-remap %v", remapped, got)
		}
		if got := usernsRemapped(ctx); got != remapped {
			t.Fatalf("remapped %v: the containers' read says %v", remapped, got)
		}

		svc := New(t.TempDir(), t.TempDir(), "/", "")
		root := svc.filesRoot("web")
		mustWrite(t, filepath.Join(root, "a.txt"), "x")
		if err := svc.ExportHostPath(&pb.ExportHostPathRequest{Path: root}, &fakeExportStream{}); err != nil {
			t.Fatalf("export: %v", err)
		}
		im := &fakeHostPathImportStream{in: []*pb.HostPathChunk{
			{Frame: &pb.HostPathChunk_Header_{Header: &pb.HostPathChunk_Header{Path: filepath.Join(root, "up")}}},
			{Frame: &pb.HostPathChunk_Data{Data: gzTar(t, "./f.txt", "hi")}},
		}}
		if err := svc.ImportHostPath(im); err != nil || !im.result.GetOk() {
			t.Fatalf("import: %v %+v", err, im.result)
		}
		_ = wipeVolume(ctx, "data")
		startCopier(ctx, []string{"data"}, "")

		runs := 0
		for _, l := range argv() {
			if !strings.HasPrefix(l, "run ") {
				continue
			}
			runs++
			if want := remapped && strings.Contains(l, root+":/v"); strings.Contains(l, "--userns=host") != want {
				t.Errorf("remapped %v: --userns=host should be %v in\n%s", remapped, want, l)
			}
		}
		if runs != 4 {
			t.Fatalf("want 4 helpers run, got %d: %q", runs, argv())
		}

		builder := strings.Join(teamBuilderRunArgs(testTeam, "s.slice", remapped), " ")
		if !strings.Contains(builder, "--privileged") || strings.Contains(builder, "--userns=host") != remapped {
			t.Errorf("remapped %v: team builder %s", remapped, builder)
		}
		if !strings.Contains(builder, "--security-opt no-new-privileges=false") {
			t.Errorf("a Dockerfile's sudo fails in the team builder: %s", builder)
		}
		if c := strings.Join(captureRunArgs("/usr/local/bin/deplo-agent", "/x/egress.sock"), " "); strings.Contains(c, "--userns") {
			t.Errorf("the screenshot browser leaves the remap: %s", c)
		}
	}
}

// The copier stays remapped, so the stage it writes into is its root's.
func TestNewStage_belongsToTheRemappedRoot(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("chown needs root")
	}
	dockerOnPath(t, `case "$1" in info) `+remappedInfo+`;; esac`)
	dir := (&Service{dataBase: t.TempDir()}).newStage(t.Context())
	st, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if sys := st.Sys().(*syscall.Stat_t); sys.Uid != 100000 || sys.Gid != 100000 || st.Mode().Perm() != 0o700 {
		t.Fatalf("stage %s is %d:%d %v", dir, sys.Uid, sys.Gid, st.Mode())
	}
}
