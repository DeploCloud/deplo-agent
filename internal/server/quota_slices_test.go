package server

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

const (
	testTeam = "team_0123456789abcdef"
	testApp  = "prj_1111111111111111"
	testDB   = "db_2222222222222222"
)

// quotaHost points the unit files and the cgroup tree at temp dirs and records every systemctl call.
func quotaHost(t *testing.T) *[]string {
	t.Helper()
	was, wasDir, wasRoot := systemctl, unitDir, cgroupRoot
	unitDir, cgroupRoot = t.TempDir(), t.TempDir()
	calls := &[]string{}
	systemctl = func(_ context.Context, args ...string) error {
		*calls = append(*calls, strings.Join(args, " "))
		return nil
	}
	t.Cleanup(func() { systemctl, unitDir, cgroupRoot = was, wasDir, wasRoot })
	return calls
}

func readUnit(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(unitDir, name))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// DEP-274: a file and a reload leave a running cgroup as it was; the same values set live make it so.
func TestApplyTeamQuota_writesTheSlicesAndSetsThemLive(t *testing.T) {
	calls := quotaHost(t)
	s := New(t.TempDir(), t.TempDir(), "/", "")
	res, err := s.ApplyTeamQuota(t.Context(), &pb.ApplyTeamQuotaRequest{
		TeamId: testTeam, CpuMilli: 500, MemoryMb: 512, Pids: 128,
		Workloads: []*pb.WorkloadSlice{
			{Id: testApp, Priority: pb.WorkloadPriority_WORKLOAD_PRIORITY_HIGH, MemoryMaxMb: 256, MemoryLowMb: 64},
			{Id: testDB, Priority: pb.WorkloadPriority_WORKLOAD_PRIORITY_LOW},
			{Id: "prj_3333333333333333", Priority: pb.WorkloadPriority_WORKLOAD_PRIORITY_NORMAL},
		},
	})
	if err != nil || !res.GetChanged() {
		t.Fatalf("apply: %v %v", res, err)
	}
	team := readUnit(t, "deplo-t-"+testTeam+".slice")
	for _, want := range []string{"[Slice]", "CPUQuota=50%", "MemoryMax=512M", "MemorySwapMax=0", "TasksMax=128"} {
		if !strings.Contains(team, want) {
			t.Fatalf("team slice lacks %q:\n%s", want, team)
		}
	}
	if app := readUnit(t, "deplo-t-"+testTeam+"-"+testApp+".slice"); !strings.Contains(app, "CPUWeight=400") ||
		!strings.Contains(app, "MemoryMax=256M") || !strings.Contains(app, "MemoryLow=64M") {
		t.Fatalf("app slice:\n%s", app)
	}
	if db := readUnit(t, "deplo-t-"+testTeam+"-"+testDB+".slice"); !strings.Contains(db, "CPUWeight=50") || strings.Contains(db, "MemoryMax") {
		t.Fatalf("database slice:\n%s", db)
	}
	if _, err := os.Stat(filepath.Join(unitDir, "deplo-t-"+testTeam+"-prj_3333333333333333.slice")); !os.IsNotExist(err) {
		t.Fatal("a Normal App got a file: its slice is made from its name")
	}
	want := []string{
		"daemon-reload",
		"set-property --runtime deplo-t-" + testTeam + ".slice CPUQuota=50% MemoryMax=512M MemorySwapMax=0 TasksMax=128",
	}
	if !slices.Equal((*calls)[:2], want) {
		t.Fatalf("systemctl calls %q", *calls)
	}
	if !slices.Contains(*calls, "set-property --runtime deplo-t-"+testTeam+"-"+testApp+".slice CPUWeight=400 MemoryMax=256M MemoryLow=64M") {
		t.Fatalf("the App was not set live: %q", *calls)
	}

	// The same request again changes no file and reloads nothing, but sets the values live again.
	*calls = nil
	res, err = s.ApplyTeamQuota(t.Context(), &pb.ApplyTeamQuotaRequest{
		TeamId: testTeam, CpuMilli: 500, MemoryMb: 512, Pids: 128,
		Workloads: []*pb.WorkloadSlice{
			{Id: testApp, Priority: pb.WorkloadPriority_WORKLOAD_PRIORITY_HIGH, MemoryMaxMb: 256, MemoryLowMb: 64},
			{Id: testDB, Priority: pb.WorkloadPriority_WORKLOAD_PRIORITY_LOW},
		},
	})
	if err != nil || res.GetChanged() || slices.Contains(*calls, "daemon-reload") || len(*calls) != 3 {
		t.Fatalf("second apply: %v %v %q", res, err, *calls)
	}
}

func TestApplyTeamQuota_aWorkloadBackToNormalLosesItsFileAndItsValues(t *testing.T) {
	calls := quotaHost(t)
	s := New(t.TempDir(), t.TempDir(), "/", "")
	high := &pb.ApplyTeamQuotaRequest{TeamId: testTeam, MemoryMb: 1024,
		Workloads: []*pb.WorkloadSlice{{Id: testApp, Priority: pb.WorkloadPriority_WORKLOAD_PRIORITY_HIGH}}}
	if _, err := s.ApplyTeamQuota(t.Context(), high); err != nil {
		t.Fatal(err)
	}
	*calls = nil
	if _, err := s.ApplyTeamQuota(t.Context(), &pb.ApplyTeamQuotaRequest{TeamId: testTeam, MemoryMb: 1024}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(unitDir, "deplo-t-"+testTeam+"-"+testApp+".slice")); !os.IsNotExist(err) {
		t.Fatal("the App's file is still there")
	}
	want := "set-property --runtime deplo-t-" + testTeam + "-" + testApp + ".slice CPUWeight=100 MemoryMax=infinity MemoryLow=0"
	if (*calls)[0] != "daemon-reload" || !slices.Contains(*calls, want) {
		t.Fatalf("systemctl calls %q", *calls)
	}
	// No CPU limit and no process limit: lifted live, absent from the file.
	if team := readUnit(t, "deplo-t-"+testTeam+".slice"); strings.Contains(team, "CPUQuota") || strings.Contains(team, "TasksMax") {
		t.Fatalf("team slice:\n%s", team)
	}
	if !slices.Contains(*calls, "set-property --runtime deplo-t-"+testTeam+".slice CPUQuota= MemoryMax=1024M MemorySwapMax=0 TasksMax=infinity") {
		t.Fatalf("systemctl calls %q", *calls)
	}
}

// A dash would add a level to the slice tree, a slash would leave the unit directory.
func TestApplyTeamQuota_refusesAnIDThatIsNotDeplos(t *testing.T) {
	calls := quotaHost(t)
	s := New(t.TempDir(), t.TempDir(), "/", "")
	for _, req := range []*pb.ApplyTeamQuotaRequest{
		{TeamId: "team_0123456789abcdef-evil"},
		{TeamId: "../team_0123456789abcdef"},
		{TeamId: "team_0123456789ABCDEF"},
		{TeamId: testTeam, Workloads: []*pb.WorkloadSlice{{Id: "prj_1-2"}}},
		{TeamId: testTeam, MemoryMb: 100, Workloads: []*pb.WorkloadSlice{{Id: testApp, MemoryLowMb: 60}, {Id: testDB, MemoryLowMb: 60}}},
		{TeamId: testTeam, CpuMilli: -1},
	} {
		if _, err := s.ApplyTeamQuota(t.Context(), req); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("%v: %v", req, err)
		}
	}
	if entries, _ := os.ReadDir(unitDir); len(entries) != 0 || len(*calls) != 0 {
		t.Fatalf("a refused request wrote %v and ran %q", entries, *calls)
	}
}

func TestRemoveTeamQuota_liftsTheLimitsLiveAndRemovesTheFiles(t *testing.T) {
	calls := quotaHost(t)
	docker := dockerOnPath(t, "exit 0")
	s := New(t.TempDir(), t.TempDir(), "/", "")
	if _, err := s.ApplyTeamQuota(t.Context(), &pb.ApplyTeamQuotaRequest{TeamId: testTeam, CpuMilli: 1000,
		Workloads: []*pb.WorkloadSlice{{Id: testApp, Priority: pb.WorkloadPriority_WORKLOAD_PRIORITY_LOW}}}); err != nil {
		t.Fatal(err)
	}
	other := "deplo-t-team_ffffffffffffffff.slice"
	mustWrite(t, filepath.Join(unitDir, other), "[Slice]\n")
	*calls = nil
	if _, err := s.RemoveTeamQuota(t.Context(), &pb.RemoveTeamQuotaRequest{TeamId: testTeam}); err != nil {
		t.Fatal(err)
	}
	if entries, _ := os.ReadDir(unitDir); len(entries) != 1 || entries[0].Name() != other {
		t.Fatalf("left %v", entries)
	}
	for _, want := range []string{
		"set-property --runtime deplo-t-" + testTeam + ".slice CPUQuota= MemoryMax=infinity MemorySwapMax=0 TasksMax=infinity",
		"set-property --runtime deplo-t-" + testTeam + "-" + testApp + ".slice CPUWeight=100 MemoryMax=infinity MemoryLow=0",
	} {
		if !slices.Contains(*calls, want) {
			t.Fatalf("systemctl calls %q", *calls)
		}
	}
	if slices.ContainsFunc(*calls, func(c string) bool { return strings.HasPrefix(c, "stop") }) {
		t.Fatal("stopping the slice would kill the team's running Apps")
	}
	if got := strings.Join(docker(), "\n"); !strings.Contains(got, "rm -f deplo-builder-"+testTeam) ||
		!strings.Contains(got, "volume rm -f deplo-builder-"+testTeam) {
		t.Fatalf("the team's builder stays: %s", got)
	}
}

func TestSliceDir_followsTheDashes(t *testing.T) {
	quotaHost(t)
	got := sliceDir(childSlice(testTeam, "build"))
	want := filepath.Join(cgroupRoot, "deplo.slice", "deplo-t.slice", "deplo-t-"+testTeam+".slice", "deplo-t-"+testTeam+"-build.slice")
	if got != want {
		t.Fatalf("%s, want %s", got, want)
	}
}

func TestTeamUsage_readsTheTeamAndItsChildren(t *testing.T) {
	quotaHost(t)
	dir := sliceDir(teamSlice(testTeam))
	mustWrite(t, filepath.Join(dir, "cpu.stat"), "usage_usec 9000\nuser_usec 1\n")
	mustWrite(t, filepath.Join(dir, "memory.current"), "805306368\n")
	mustWrite(t, filepath.Join(dir, "memory.stat"), "anon 400000000\nfile 400000000\ninactive_file 268435456\n")
	mustWrite(t, filepath.Join(dir, "pids.current"), "128\n")
	mustWrite(t, filepath.Join(dir, "memory.events"), "low 0\nhigh 0\nmax 40\noom 3\noom_kill 65\n")
	mustWrite(t, filepath.Join(dir, "pids.events"), "max 58\n")
	app := filepath.Join(dir, "deplo-t-"+testTeam+"-"+testApp+".slice")
	mustWrite(t, filepath.Join(app, "memory.events"), "oom 0\noom_kill 65\n")
	mustWrite(t, filepath.Join(app, "memory.current"), "300\n")
	mustWrite(t, filepath.Join(app, "memory.stat"), "inactive_file 400\n")
	mustWrite(t, filepath.Join(unitDir, teamSlice(testTeam)), "[Slice]\n")
	mustWrite(t, filepath.Join(unitDir, childSlice(testTeam, testApp)), "[Slice]\n")

	s := New(t.TempDir(), t.TempDir(), "/", "")
	res, err := s.TeamUsage(context.Background(), &pb.TeamUsageRequest{})
	if err != nil || len(res.GetTeams()) != 1 {
		t.Fatalf("%v %v", res, err)
	}
	u := res.GetTeams()[0]
	if !u.GetActive() || u.GetCpuUsageUsec() != 9000 || u.GetMemoryBytes() != 536870912 || u.GetPids() != 128 ||
		u.GetOom() != 3 || u.GetOomKill() != 65 || u.GetPidsMaxHits() != 58 || u.GetTraffic() != nil {
		t.Fatalf("usage %v", u)
	}
	// The page cache the kernel would drop is not in use: 768 MiB less 256 MiB, and never below zero.
	if w := u.GetWorkloads(); len(w) != 1 || w[0].GetId() != testApp || w[0].GetOomKill() != 65 || w[0].GetMemoryBytes() != 0 {
		t.Fatalf("workloads %v", u.GetWorkloads())
	}
	res, _ = s.TeamUsage(context.Background(), &pb.TeamUsageRequest{TeamIds: []string{"team_ffffffffffffffff"}})
	if res.GetTeams()[0].GetActive() {
		t.Fatal("a team with no slice reads as active")
	}
}

func TestHello_saysTheDiskIsMeasured(t *testing.T) {
	s := New(t.TempDir(), t.TempDir(), "/", "")
	t.Cleanup(func() {
		quotaProbe.slice, quotaProbe.bandwidth, quotaProbe.workloads, quotaProbe.at = false, false, false, time.Time{}
	})
	// The probe's answer is set here: a CI runner has slices for teams, a run without a daemon has none.
	for _, has := range []bool{false, true} {
		quotaProbe.slice, quotaProbe.bandwidth, quotaProbe.workloads, quotaProbe.at = has, has, has, time.Now()
		res, err := s.Hello(context.Background(), &pb.HelloRequest{})
		if err != nil || res.GetDiskQuota() != "measured" || res.GetDiskQuotaReason() != "docker" {
			t.Fatalf("%v %v", res, err)
		}
		for _, c := range []string{"quota.team-slice", "quota.bandwidth", "quota.bandwidth.workloads"} {
			if slices.Contains(res.GetCapabilities(), c) != has {
				t.Fatalf("%s advertised against the probe (%v): %q", c, has, res.GetCapabilities())
			}
		}
	}
}

// The files change first: a call cut short after them left the old limits live, and the next one saw nothing to do.
func TestApplyTeamQuota_finishesAfterThePanelIsGone(t *testing.T) {
	quotaHost(t)
	ctx, gone := context.WithCancel(t.Context())
	var live int
	systemctl = func(ctx context.Context, args ...string) error {
		gone()
		if ctx.Err() == nil && args[0] == "set-property" {
			live++
		}
		return ctx.Err()
	}
	s := New(t.TempDir(), t.TempDir(), "/", "")
	if _, err := s.ApplyTeamQuota(ctx, &pb.ApplyTeamQuotaRequest{TeamId: testTeam, MemoryMb: 512}); err != nil || live != 1 {
		t.Fatalf("%d slices set live, %v", live, err)
	}
}
