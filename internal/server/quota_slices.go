package server

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// A team's quota is a slice tree (deplo ADR-0057): deplo.slice > deplo-t.slice > deplo-t-<team>.slice > one per App.
var (
	cgroupRoot = "/sys/fs/cgroup"
	quotaMu    sync.Mutex
)

// quotaID is a Deplo id, prefix_16hex: no dash, so it can never add a level to a slice name.
var quotaID = regexp.MustCompile(`^[a-z]+_[0-9a-f]{16}$`)

func validQuotaID(kind, id string) error {
	if !quotaID.MatchString(id) {
		return status.Errorf(codes.InvalidArgument, "invalid %s id %q", kind, id)
	}
	return nil
}

func teamSlice(team string) string { return "deplo-t-" + team + ".slice" }

func childSlice(team, child string) string { return "deplo-t-" + team + "-" + child + ".slice" }

// sliceDir is where systemd keeps a slice's cgroup: every dash is one level down.
func sliceDir(name string) string {
	parts := strings.Split(strings.TrimSuffix(name, ".slice"), "-")
	dir := cgroupRoot
	for i := range parts {
		dir = filepath.Join(dir, strings.Join(parts[:i+1], "-")+".slice")
	}
	return dir
}

type sliceProps [][2]string

func (p sliceProps) unitFile(description string) string {
	var b strings.Builder
	b.WriteString("[Unit]\nDescription=" + description + "\n\n[Slice]\n")
	for _, kv := range p {
		// The file holds only what is limited; set-property also lifts what is not.
		if kv[1] != "" && kv[1] != "infinity" {
			b.WriteString(kv[0] + "=" + kv[1] + "\n")
		}
	}
	return b.String()
}

func (p sliceProps) assignments() []string {
	out := make([]string, len(p))
	for i, kv := range p {
		out[i] = kv[0] + "=" + kv[1]
	}
	return out
}

func teamProps(cpuMilli int32, memoryMB int64, pids int32) sliceProps {
	cpu, mem, tasks := "", "infinity", "infinity"
	if cpuMilli > 0 {
		cpu = fmt.Sprintf("%d%%", max(cpuMilli/10, 1))
	}
	if memoryMB > 0 {
		mem = fmt.Sprintf("%dM", memoryMB)
	}
	if pids > 0 {
		tasks = strconv.Itoa(int(pids))
	}
	return sliceProps{{"CPUQuota", cpu}, {"MemoryMax", mem}, {"MemorySwapMax", "0"}, {"TasksMax", tasks}}
}

var priorityWeight = map[pb.WorkloadPriority]string{
	pb.WorkloadPriority_WORKLOAD_PRIORITY_LOW:  "50",
	pb.WorkloadPriority_WORKLOAD_PRIORITY_HIGH: "400",
}

func workloadProps(w *pb.WorkloadSlice) sliceProps {
	weight, mem, low := "100", "infinity", "0"
	if v, ok := priorityWeight[w.GetPriority()]; ok {
		weight = v
	}
	if w.GetMemoryMaxMb() > 0 {
		mem = fmt.Sprintf("%dM", w.GetMemoryMaxMb())
	}
	if w.GetMemoryLowMb() > 0 {
		low = fmt.Sprintf("%dM", w.GetMemoryLowMb())
	}
	return sliceProps{{"CPUWeight", weight}, {"MemoryMax", mem}, {"MemoryLow", low}}
}

// defaultWorkload lifts what a workload slice had once its file is gone.
var defaultWorkload = workloadProps(&pb.WorkloadSlice{})

func (p sliceProps) isDefault() bool { return slices.Equal(p, defaultWorkload) }

// ApplyTeamQuota writes the team's slice files, reloads, then sets the same values live: a reload alone leaves a
// running cgroup as it was (DEP-274).
func (s *Service) ApplyTeamQuota(ctx context.Context, req *pb.ApplyTeamQuotaRequest) (*pb.ApplyTeamQuotaResponse, error) {
	team := req.GetTeamId()
	if err := validQuotaID("team", team); err != nil {
		return nil, err
	}
	if req.GetCpuMilli() < 0 || req.GetMemoryMb() < 0 || req.GetPids() < 0 {
		return nil, status.Error(codes.InvalidArgument, "a limit cannot be negative")
	}
	want := map[string]sliceProps{teamSlice(team): teamProps(req.GetCpuMilli(), req.GetMemoryMb(), req.GetPids())}
	var reserved int64
	for _, w := range req.GetWorkloads() {
		if err := validQuotaID("workload", w.GetId()); err != nil {
			return nil, err
		}
		if w.GetMemoryMaxMb() < 0 || w.GetMemoryLowMb() < 0 {
			return nil, status.Error(codes.InvalidArgument, "a limit cannot be negative")
		}
		reserved += w.GetMemoryLowMb()
		if p := workloadProps(w); !p.isDefault() {
			want[childSlice(team, w.GetId())] = p
		}
	}
	if m := req.GetMemoryMb(); m > 0 && reserved > m {
		return nil, status.Errorf(codes.InvalidArgument, "the Apps reserve %d MB, more than the team's %d MB", reserved, m)
	}

	quotaMu.Lock()
	defer quotaMu.Unlock()
	changed := false
	for _, name := range teamUnitFiles(team) {
		if _, keep := want[name]; !keep {
			if err := os.Remove(filepath.Join(unitDir, name)); err != nil && !os.IsNotExist(err) {
				return nil, status.Errorf(codes.Internal, "remove %s: %v", name, err)
			}
			changed = true
			want[name] = nil
		}
	}
	for name, p := range want {
		if p == nil {
			continue
		}
		body := p.unitFile("Deplo " + strings.TrimSuffix(strings.TrimPrefix(name, "deplo-t-"), ".slice"))
		path := filepath.Join(unitDir, name)
		if old, err := os.ReadFile(path); err == nil && string(old) == body {
			continue
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			return nil, status.Errorf(codes.Internal, "write %s: %v", name, err)
		}
		changed = true
	}
	if err := setSlices(ctx, changed, want); err != nil {
		return nil, err
	}
	return &pb.ApplyTeamQuotaResponse{Changed: changed}, nil
}

// setSlices reloads when a file moved, then sets each slice live; a nil entry is a removed workload slice.
func setSlices(ctx context.Context, reload bool, props map[string]sliceProps) error {
	// Not cut short with the panel's call: a retry finds the files in place, and never lifts what is left live.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	if reload {
		if err := systemctl(ctx, "daemon-reload"); err != nil {
			return status.Errorf(codes.Internal, "systemctl daemon-reload: %v", err)
		}
	}
	names := make([]string, 0, len(props))
	for n := range props {
		names = append(names, n)
	}
	// The team before its children, so a child is never set under a parent that is not.
	slices.SortFunc(names, func(a, b string) int { return len(a) - len(b) })
	for _, n := range names {
		p := props[n]
		if p == nil {
			p = defaultWorkload
		}
		if err := systemctl(ctx, append([]string{"set-property", "--runtime", n}, p.assignments()...)...); err != nil {
			return status.Errorf(codes.Internal, "systemctl set-property %s: %v", n, err)
		}
	}
	return nil
}

// teamUnitFiles is every slice file of the team in unitDir: its own and its children's.
func teamUnitFiles(team string) []string {
	entries, _ := os.ReadDir(unitDir)
	var out []string
	for _, e := range entries {
		n := e.Name()
		if n == teamSlice(team) || strings.HasPrefix(n, "deplo-t-"+team+"-") && strings.HasSuffix(n, ".slice") {
			out = append(out, n)
		}
	}
	return out
}

// RemoveTeamQuota lifts the team's limits live, so its running containers keep running, and removes its files and
// builder. The slices themselves go once nothing runs in them.
func (s *Service) RemoveTeamQuota(ctx context.Context, req *pb.RemoveTeamQuotaRequest) (*pb.RemoveTeamQuotaResponse, error) {
	team := req.GetTeamId()
	if err := validQuotaID("team", team); err != nil {
		return nil, err
	}
	s.removeTeamBuilder(ctx, team)
	quotaMu.Lock()
	defer quotaMu.Unlock()
	files := teamUnitFiles(team)
	lift := map[string]sliceProps{teamSlice(team): teamProps(0, 0, 0)}
	for _, n := range files {
		if err := os.Remove(filepath.Join(unitDir, n)); err != nil && !os.IsNotExist(err) {
			return nil, status.Errorf(codes.Internal, "remove %s: %v", n, err)
		}
		if n != teamSlice(team) {
			lift[n] = nil
		}
	}
	if err := setSlices(ctx, len(files) > 0, lift); err != nil {
		return nil, err
	}
	return &pb.RemoveTeamQuotaResponse{}, nil
}

// TeamUsage reads each team's slice and its children, and its traffic counters when it has a bandwidth rule.
func (s *Service) TeamUsage(ctx context.Context, req *pb.TeamUsageRequest) (*pb.TeamUsageResponse, error) {
	teams := req.GetTeamIds()
	for _, t := range teams {
		if err := validQuotaID("team", t); err != nil {
			return nil, err
		}
	}
	bw := s.bandwidth()
	if len(teams) == 0 {
		teams = quotaTeams(bw.teams())
	}
	traffic := bw.traffic(ctx)
	out := &pb.TeamUsageResponse{}
	for _, t := range teams {
		u := teamUsage(t)
		u.Traffic = traffic[t]
		for _, id := range bw.workloads(t) {
			if c := traffic[id]; c != nil {
				u.WorkloadTraffic = append(u.WorkloadTraffic, &pb.WorkloadTraffic{Id: id, Traffic: c})
			}
		}
		out.Teams = append(out.Teams, u)
	}
	return out, nil
}

// quotaTeams is every team with a slice file here, plus those named, once each and sorted.
func quotaTeams(also []string) []string {
	entries, _ := os.ReadDir(unitDir)
	out := slices.Clone(also)
	for _, e := range entries {
		if t, ok := strings.CutPrefix(strings.TrimSuffix(e.Name(), ".slice"), "deplo-t-"); ok && quotaID.MatchString(t) {
			out = append(out, t)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func teamUsage(team string) *pb.TeamUsage {
	dir := sliceDir(teamSlice(team))
	u := &pb.TeamUsage{TeamId: team, SampledAtUnixMs: time.Now().UnixMilli()}
	if _, err := os.Stat(dir); err != nil {
		return u
	}
	u.Active = true
	u.CpuUsageUsec = cgroupKey(dir, "cpu.stat", "usage_usec")
	u.MemoryBytes = memoryInUse(dir)
	u.Pids = cgroupInt(dir, "pids.current")
	u.Oom = cgroupKey(dir, "memory.events", "oom")
	u.OomKill = cgroupKey(dir, "memory.events", "oom_kill")
	u.PidsMaxHits = cgroupKey(dir, "pids.events", "max")
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		id, ok := strings.CutPrefix(strings.TrimSuffix(e.Name(), ".slice"), "deplo-t-"+team+"-")
		if !ok || !e.IsDir() || !strings.HasSuffix(e.Name(), ".slice") {
			continue
		}
		d := filepath.Join(dir, e.Name())
		u.Workloads = append(u.Workloads, &pb.WorkloadUsage{
			Id:           id,
			CpuUsageUsec: cgroupKey(d, "cpu.stat", "usage_usec"),
			MemoryBytes:  memoryInUse(d),
			OomKill:      cgroupKey(d, "memory.events", "oom_kill"),
		})
	}
	return u
}

// memoryInUse leaves out the page cache the kernel drops before MemoryMax bites, as a container's stats do: a large
// write would otherwise read as a full plan with nothing running.
func memoryInUse(dir string) int64 {
	return max(cgroupInt(dir, "memory.current")-cgroupKey(dir, "memory.stat", "inactive_file"), 0)
}

func cgroupInt(dir, file string) int64 {
	raw, _ := readFileTrimmed(filepath.Join(dir, file))
	n, _ := strconv.ParseInt(raw, 10, 64)
	return n
}

// cgroupKey reads one "key value" line of a flat-keyed cgroup file; 0 when it is not there.
func cgroupKey(dir, file, key string) int64 {
	raw, _ := readFileTrimmed(filepath.Join(dir, file))
	for _, line := range strings.Split(raw, "\n") {
		if k, v, ok := strings.Cut(line, " "); ok && k == key {
			n, _ := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			return n
		}
	}
	return 0
}
