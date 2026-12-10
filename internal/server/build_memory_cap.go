package server

import (
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Where dockerd's BuildKit puts each RUN step's cgroup on cgroup v2 with the systemd driver
// (Docker 29): <dir>/system.slice:docker:<id>. Empty turns the cap off.
var buildStepCgroupDir = "/sys/fs/cgroup/system.slice"

const buildStepCgroupPrefix = "system.slice:docker:"

var hostMemTotal = func() int64 {
	var si syscall.Sysinfo_t
	if syscall.Sysinfo(&si) != nil {
		return 0
	}
	return int64(si.Totalram) * int64(si.Unit)
}

var hostCPUs = runtime.NumCPU

// buildStepCPUWeight is below an app container's default 100, so apps win a contended CPU.
const buildStepCPUWeight = "20"

// buildStepCPUMax leaves one core to the apps, or half of a lone one.
func buildStepCPUMax() string {
	return fmt.Sprintf("%d 100000", max((hostCPUs()-1)*100000, 50000))
}

var buildMemCap struct {
	sync.Mutex
	builds int
	// Tighter caps builds asked for; the watcher applies the lowest while any runs.
	tighter []int64
	limit   atomic.Int64
	// The swap a developer-mode build may use; -1 leaves a step's own.
	swap atomic.Int64
	stop chan struct{}
	done chan struct{}
}

var memCapUnavailable sync.Once

// capBuildSteps caps every BuildKit step cgroup that appears from now on at 75% of the host's
// memory and all its cores but one, until release; builds running at once share one watcher.
// limit is 0 on a host whose layout it does not know (cgroup v1, another driver), which it logs once.
func capBuildSteps() (limit int64, release func()) {
	return capBuildStepsAt(0, -1)
}

// capBuildStepsAt is capBuildSteps with a tighter cap when max is below 75% of the host's memory,
// and steps held to swap bytes of swap unless it is negative (one developer-mode build at a time).
// ponytail: steps cannot be told apart, so another build running meanwhile gets the tighter cap too.
func capBuildStepsAt(max, swap int64) (limit int64, release func()) {
	c := &buildMemCap
	c.Lock()
	defer c.Unlock()
	if c.builds == 0 {
		dir := buildStepCgroupDir
		limit, why := hostMemTotal()*3/4, buildCapLayout(dir)
		if why == "" && limit <= 0 {
			why = "its memory size is unknown"
		}
		if why != "" {
			if dir != "" {
				memCapUnavailable.Do(func() { log.Printf("deplo-agent: no build memory cap on this host (%s)", why) })
			}
			return 0, func() {}
		}
		c.limit.Store(limit)
		c.swap.Store(-1)
		c.stop, c.done = make(chan struct{}), make(chan struct{})
		go watchBuildSteps(dir, &c.limit, &c.swap, stepCgroups(dir), c.stop, c.done)
	}
	c.builds++
	if swap >= 0 {
		c.swap.Store(swap)
	}
	if max > 0 {
		c.tighter = append(c.tighter, max)
		relimitBuildSteps()
	}
	return c.limit.Load(), func() {
		c.Lock()
		defer c.Unlock()
		if swap >= 0 {
			c.swap.Store(-1)
		}
		if max > 0 {
			i := slices.Index(c.tighter, max)
			c.tighter = slices.Delete(c.tighter, i, i+1)
			relimitBuildSteps()
		}
		if c.builds--; c.builds == 0 {
			close(c.stop)
			<-c.done
		}
	}
}

// relimitBuildSteps applies the lowest cap a running build asked for, else 75% of RAM; c is held.
func relimitBuildSteps() {
	c := &buildMemCap
	limit := hostMemTotal() * 3 / 4
	if len(c.tighter) > 0 {
		limit = min(limit, slices.Min(c.tighter))
	}
	c.limit.Store(limit)
}

func buildCapLayout(dir string) string {
	if dir == "" {
		return "turned off"
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(dir), "cgroup.controllers")); err != nil {
		return "not cgroup v2"
	}
	ctl, err := os.ReadFile(filepath.Join(dir, "cgroup.subtree_control"))
	if err != nil || !slices.Contains(strings.Fields(string(ctl)), "memory") {
		return "no memory controller under " + dir
	}
	// A cap it cannot write must not be named when a build runs out of memory on its own.
	if syscall.Access(filepath.Join(dir, "cgroup.subtree_control"), 2 /* W_OK */) != nil {
		return "no write access to " + dir
	}
	return ""
}

// watchBuildSteps caps each step cgroup missing from seen, the ones already there being no build of this agent's.
func watchBuildSteps(dir string, limit, swap *atomic.Int64, seen map[string]bool, stop <-chan struct{}, done chan<- struct{}) {
	defer close(done)
	shielded := make(chan struct{})
	go shieldHost(dir, limit, maps.Clone(seen), stop, shielded)
	defer func() { <-shielded }()
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-stop:
			return
		case <-tick.C:
		}
		now := stepCgroups(dir)
		for name := range now {
			if !seen[name] {
				path := filepath.Join(dir, name)
				_ = writeCgroupFile(filepath.Join(path, "memory.max"), strconv.FormatInt(limit.Load(), 10))
				if s := swap.Load(); s >= 0 {
					_ = writeCgroupFile(filepath.Join(path, "memory.swap.max"), strconv.FormatInt(s, 10))
				}
				_ = writeCgroupFile(filepath.Join(path, "memory.oom.group"), "1")
				// Missing without the cpu controller: the memory cap still holds.
				_ = writeCgroupFile(filepath.Join(path, "cpu.max"), buildStepCPUMax())
				_ = writeCgroupFile(filepath.Join(path, "cpu.weight"), buildStepCPUWeight)
			}
		}
		seen = now
	}
}

// shieldHost runs beside the watcher: each second the kernel is told to kill a step before anything
// else, and a step past its share of the memory above the host's reserve yields it, to swap or by waiting.
func shieldHost(dir string, limit *atomic.Int64, foreign map[string]bool, stop <-chan struct{}, done chan<- struct{}) {
	defer close(done)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	marked := map[int]bool{}
	for {
		select {
		case <-stop:
			return
		case <-tick.C:
		}
		var steps []string
		for name := range stepCgroups(dir) {
			if !foreign[name] {
				steps = append(steps, filepath.Join(dir, name))
			}
		}
		avail, known := memAvailable()
		next := map[int]bool{}
		for _, path := range steps {
			for _, pid := range cgroupPids(path) {
				if !marked[pid] {
					_ = writeCgroupFile(filepath.Join(procRoot, strconv.Itoa(pid), "oom_score_adj"), "1000")
				}
				next[pid] = true
			}
			if cur, err := readCgroupInt(filepath.Join(path, "memory.current")); err == nil && known {
				headroom := int64(avail) - buildReserve(hostMemTotal())
				_ = writeCgroupFile(filepath.Join(path, "memory.high"), stepHigh(cur, headroom, len(steps), limit.Load()))
			}
		}
		marked = next
	}
}

// The least a throttled step keeps: below it the build only waits.
const minStepHigh int64 = 256 << 20

// buildReserve is the memory a build leaves to everything else on the host.
func buildReserve(total int64) int64 {
	return max(total/10, 1<<30)
}

// stepHigh is a step's memory.high: what it holds now plus its share of the headroom above the reserve.
func stepHigh(current, headroom int64, steps int, limit int64) string {
	high := current + headroom/int64(max(steps, 1))
	if high >= limit {
		return "max"
	}
	return strconv.FormatInt(max(high, minStepHigh), 10)
}

func cgroupPids(path string) []int {
	b, _ := os.ReadFile(filepath.Join(path, "cgroup.procs"))
	var out []int
	for _, f := range strings.Fields(string(b)) {
		if pid, err := strconv.Atoi(f); err == nil {
			out = append(out, pid)
		}
	}
	return out
}

func readCgroupInt(path string) (int64, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
}

func stepCgroups(dir string) map[string]bool {
	entries, _ := os.ReadDir(dir)
	out := map[string]bool{}
	for _, e := range entries {
		if e.IsDir() && strings.HasPrefix(e.Name(), buildStepCgroupPrefix) {
			out[e.Name()] = true
		}
	}
	return out
}

func writeCgroupFile(path, value string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		return err
	}
	_, err = f.WriteString(value)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// memoryKilled names a build step the memory cap stopped; limit 0 means no cap was set.
func memoryKilled(lines []string, limit int64) string {
	if !strings.Contains(strings.Join(lines, "\n"), "exit code: 137") {
		return ""
	}
	if limit <= 0 {
		return "The build ran out of memory (exit code 137)."
	}
	return fmt.Sprintf("The build needed more than %.1f GB of memory, the most a build may use on this server.",
		float64(limit)/(1<<30))
}
