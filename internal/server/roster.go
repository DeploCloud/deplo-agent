package server

import (
	"bufio"
	"context"
	"log"
	"sync"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

const (
	rosterDebounce       = 500 * time.Millisecond
	rosterBackstop       = 60 * time.Second
	rosterManagedFilter  = "label=deplo.managed=true"
	rosterCgroupRoot     = "/sys/fs/cgroup"
	rosterInitialRebuild = 10 * time.Second
)

type rosterEntry struct {
	ID           string
	Name         string
	ProjectID    string
	State        string
	Health       string
	RestartCount int32
	PID          int
	CgroupPath   string
	OomKills     int32
}

type roster struct {
	mu      sync.RWMutex
	entries []rosterEntry
	ids     map[string]struct{}
	cgroups map[string]string
	// Docker clears State.OOMKilled on the next start, so the `oom` event is the only reliable record.
	ooms map[string]int32

	dirty chan struct{}

	debounce time.Duration
	backstop time.Duration

	procRoot   string
	cgroupRoot string

	listFn      func(context.Context) ([]rosterPsRow, error)
	inspectFn   func(context.Context, []string) (map[string]rosterDetail, error)
	hostCountFn func(context.Context) (int, bool)
	rebuildFn   func(context.Context)
	watchFn     func(context.Context)

	hostRunning int

	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once
}

func newRoster(ctx context.Context) *roster {
	r := newRosterDefaults()
	r.start(ctx)
	return r
}

func newRosterDefaults() *roster {
	r := &roster{
		ids:        map[string]struct{}{},
		cgroups:    map[string]string{},
		ooms:       map[string]int32{},
		dirty:      make(chan struct{}, 1),
		debounce:   rosterDebounce,
		backstop:   rosterBackstop,
		procRoot:   "/proc",
		cgroupRoot: rosterCgroupRoot,
	}
	r.listFn = listManagedContainers
	r.inspectFn = inspectRosterContainers
	r.hostCountFn = dockercli.CountRunning
	r.rebuildFn = r.rebuild
	r.watchFn = r.watchEvents
	return r
}

func (r *roster) start(ctx context.Context) {
	cctx, cancel := context.WithCancel(ctx)
	r.cancel = cancel

	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		r.watchFn(cctx)
	}()

	ictx, icancel := context.WithTimeout(cctx, rosterInitialRebuild)
	r.rebuildFn(ictx)
	icancel()

	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		r.rebuildLoop(cctx)
	}()
}

// copyEntries needs r.mu held.
func (r *roster) copyEntries() []rosterEntry {
	out := make([]rosterEntry, 0, len(r.entries))
	for _, e := range r.entries {
		if standInLeaves(e.Name) {
			continue
		}
		e.OomKills = r.ooms[e.ID]
		out = append(out, e)
	}
	return out
}

// Snapshot returns the entries AND the running count read under a single lock.
func (r *roster) Snapshot() ([]rosterEntry, int) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.copyEntries(), countRunning(r.entries)
}

// HostRunningCount reports EVERY running container on the host, matching what the unary Metrics RPC puts in the same field.
func (r *roster) HostRunningCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.hostRunning
}

func countRunning(entries []rosterEntry) int {
	n := 0
	for _, e := range entries {
		if e.State == "running" {
			n++
		}
	}
	return n
}

// Close stops the events child and both goroutines.
func (r *roster) Close() {
	r.closeOnce.Do(func() {
		r.cancel()
		r.wg.Wait()
	})
}

func (r *roster) watchEvents(ctx context.Context) {
	backoff := time.Second
	for ctx.Err() == nil {
		started := time.Now()
		err := r.streamEvents(ctx)
		if ctx.Err() != nil {
			return
		}
		if time.Since(started) > time.Minute {
			backoff = time.Second
		}
		if err != nil {
			log.Printf("deplo-agent: roster events watcher stopped (%v); retrying in %s", err, backoff)
		}
		r.markDirty()
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}

func (r *roster) streamEvents(ctx context.Context) error {
	cmd := dockercli.Command(ctx, "docker", "events",
		"--filter", "type=container",
		"--filter", "event=start",
		"--filter", "event=die",
		"--filter", "event=destroy",
		"--filter", "event=oom",
		"--format", "{{json .}}")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}

	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		ev, ok := parseEventLine(sc.Text())
		if !ok {
			continue
		}
		if !r.relevant(ev) {
			continue
		}
		if ev.Action == "oom" {
			r.recordOom(ev.ID)
			continue
		}
		r.markDirty()
	}

	serr := sc.Err()
	if serr != nil && cmd.Process != nil {
		_ = cmd.Process.Kill()
	}
	werr := cmd.Wait()
	if ctx.Err() != nil {
		return nil
	}
	if serr != nil {
		return serr
	}
	return werr
}

func (r *roster) relevant(ev dockerEvent) bool {
	if ev.Managed {
		return true
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.ids[ev.ID]
	return ok
}

func (r *roster) recordOom(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ooms[id]++
}

func (r *roster) markDirty() {
	select {
	case r.dirty <- struct{}{}:
	default:
	}
}

func (r *roster) rebuildLoop(ctx context.Context) {
	backstop := time.NewTicker(r.backstop)
	defer backstop.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-r.dirty:
			select {
			case <-ctx.Done():
				return
			case <-time.After(r.debounce):
			}
			select {
			case <-r.dirty:
			default:
			}
			r.rebuildFn(ctx)
			backstop.Reset(r.backstop)
		case <-backstop.C:
			r.rebuildFn(ctx)
		}
	}
}

func (r *roster) rebuild(ctx context.Context) {
	rows, err := r.listFn(ctx)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("deplo-agent: roster rebuild failed (%v); serving the last known roster", err)
		}
		return
	}

	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.ID)
	}
	details, err := r.inspectFn(ctx, ids)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("deplo-agent: roster inspect failed (%v); serving the last known roster", err)
		}
		return
	}

	r.mu.RLock()
	known := make(map[string]string, len(r.cgroups))
	for k, v := range r.cgroups {
		known[k] = v
	}
	r.mu.RUnlock()

	cgroups := make(map[string]string, len(rows))
	for _, row := range rows {
		if p, ok := known[row.ID]; ok && p != "" {
			cgroups[row.ID] = p
			continue
		}
		d := details[row.ID]
		if d.State != "running" {
			continue
		}
		if p := cgroupPathForPID(r.procRoot, r.cgroupRoot, d.PID); p != "" {
			cgroups[row.ID] = p
		}
	}

	entries := buildRosterEntries(rows, details, cgroups)
	ids2 := make(map[string]struct{}, len(entries))
	for _, e := range entries {
		ids2[e.ID] = struct{}{}
	}
	hostRunning, ok := r.hostCountFn(ctx)

	r.mu.Lock()
	r.entries = entries
	r.ids = ids2
	r.cgroups = cgroups
	for id := range r.ooms {
		if _, ok := ids2[id]; !ok {
			delete(r.ooms, id)
		}
	}
	if ok {
		r.hostRunning = hostRunning
	}
	r.mu.Unlock()
}
