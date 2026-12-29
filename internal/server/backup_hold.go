package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// A volume copy pauses the containers that mount the volume, so the archive never sees a file mid-write.
// The ids go to a journal first, so a restart of this agent can still unpause them.
const holdStepTimeout = 30 * time.Second

type volumeHold struct {
	s   *Service
	ids []string
	// dirs are the cgroups it froze, read before the pause: the thaw then asks Docker nothing.
	dirs    map[string]string
	journal string
	start   time.Time
	once    sync.Once
	held    time.Duration
	// healthy are the containers whose health check passed before the pause: a deploy waits for them to pass again.
	healthy []string
	// leave lets a deploy of the App start again.
	leave func()
	// err is why the release left a container paused; it keeps trying every holdRetry.
	err error
}

// holdRetry is how long a release that left a container paused waits before it tries again.
var holdRetry = 15 * time.Second

// holdRecoverWait bounds how long a hold waits, after the pause, for a health check a paused container failed.
var holdRecoverWait = 2 * time.Minute

func (s *Service) holdJournalDir() string { return filepath.Join(s.dataBase, "backup-holds") }

// holdVolumes pauses every running container of slug that mounts one of vols, once no deploy of slug is under way.
// It returns nil, nil when none runs.
// skip is the backup's own copier, which mounts them too.
func (s *Service) holdVolumes(ctx context.Context, slug string, vols []string, logf func(string), skip string) (*volumeHold, error) {
	ids, err := runningOn(ctx, vols, skip)
	if err != nil || len(ids) == 0 {
		return nil, err
	}
	// Only when something runs: a caller that stopped the stack under its lock never waits on a deploy that wants it.
	leave, waited, err := s.gate.enter(ctx, slug, true, appGateWait, func() {
		logf(fmt.Sprintf("A deploy of this app is under way, so the backup waits for it to finish before pausing the app (%s at most).", spoken(appGateWait)))
	})
	if errors.Is(err, errGateWait) {
		return nil, &holdError{msg: fmt.Sprintf("a deploy of this app was still under way after %s. The next backup tries again", spoken(appGateWait))}
	}
	if err != nil {
		return nil, err
	}
	if waited > 0 {
		logf(fmt.Sprintf("Waited %s for the deploy to finish.", spoken(waited)))
	}
	// Read again: the deploy may have replaced every container.
	if ids, err = runningOn(ctx, vols, skip); err != nil || len(ids) == 0 {
		leave()
		return nil, err
	}
	h := &volumeHold{s: s, ids: ids, dirs: map[string]string{}, leave: leave, healthy: withHealth(ctx, ids, "healthy")}
	if h.journal, err = s.journalPaused(ids); err != nil {
		leave()
		return nil, err
	}
	dirs := map[string]string{}
	for _, id := range ids {
		if dir, err := containerCgroup(ctx, id); err == nil {
			dirs[id] = dir
		}
	}
	h.start = time.Now()
	for _, id := range ids {
		if dir := dirs[id]; dir != "" && freezeDir(dir, true) == nil {
			h.dirs[id] = dir
			s.markHeld(id, true)
			continue
		}
		res, err := dockercli.Run(ctx, holdStepTimeout, "pause", id)
		if err == nil && res.Code == 0 {
			s.markHeld(id, true)
			continue
		}
		msg := res.Stderr
		if err != nil {
			msg = err.Error()
		}
		if strings.Contains(msg, "is not running") || strings.Contains(msg, "No such container") {
			continue
		}
		h.release()
		return nil, &holdError{msg: strings.TrimSpace(msg)}
	}
	return h, nil
}

// journalPaused records ids before they are paused, for a restart of this agent to unpause.
func (s *Service) journalPaused(ids []string) (string, error) {
	if err := os.MkdirAll(s.holdJournalDir(), 0o700); err != nil {
		return "", err
	}
	path := filepath.Join(s.holdJournalDir(), time.Now().UTC().Format("20060102T150405.000000000")+".json")
	b, _ := json.Marshal(ids)
	return path, os.WriteFile(path, b, 0o600)
}

// runningOn lists the running containers that mount one of vols, but skip.
func runningOn(ctx context.Context, vols []string, skip string) ([]string, error) {
	seen := map[string]bool{}
	var ids []string
	for _, v := range vols {
		if v == "" {
			continue
		}
		res, err := dockercli.Run(ctx, holdStepTimeout, "ps", "-q", "--no-trunc", "--filter", "status=running", "--filter", "volume="+v)
		if err == nil && res.Code != 0 {
			err = fmt.Errorf("docker ps exited %d: %s", res.Code, strings.TrimSpace(res.Stderr))
		}
		if err != nil {
			return nil, fmt.Errorf("could not see whether the app runs, so its data was not copied: %w", err)
		}
		for _, id := range strings.Fields(res.Stdout) {
			if skip != "" && strings.HasPrefix(id, skip) {
				continue
			}
			if !seen[id] {
				seen[id] = true
				ids = append(ids, id)
			}
		}
	}
	return ids, nil
}

type holdError struct{ msg string }

func (e *holdError) Error() string {
	return "could not pause the app to copy its data consistently: " + e.msg
}

// release unpauses what the hold paused, retrying, and is safe to call twice. It returns how long the hold lasted,
// from the first freeze to the thaw.
func (h *volumeHold) release() time.Duration {
	if h == nil {
		return 0
	}
	h.once.Do(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(context.Background()), 2*time.Minute)
		defer cancel()
		var rest []string
		for _, id := range h.ids {
			if dir := h.dirs[id]; dir == "" || freezeDir(dir, false) != nil {
				rest = append(rest, id)
			}
		}
		h.err = unpauseAll(ctx, rest)
		h.held = time.Since(h.start)
		if h.err != nil {
			h.done()
			go h.retryRelease(rest)
			return
		}
		_ = os.Remove(h.journal)
		if len(h.healthy) == 0 {
			h.ended()
			return
		}
		// A paused container fails its health check: until it passes again, a deploy that depends on it would fail.
		go func() {
			deadline := time.Now().Add(holdRecoverWait)
			for time.Now().Before(deadline) && len(withHealth(context.Background(), h.healthy, "unhealthy", "starting")) > 0 {
				time.Sleep(500 * time.Millisecond)
			}
			h.ended()
		}()
	})
	return h.held
}

// retryRelease unpauses until it works: a paused App serves nothing, and only an agent restart would try again.
func (h *volumeHold) retryRelease(ids []string) {
	for {
		time.Sleep(holdRetry)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		err := unpauseAll(ctx, ids)
		cancel()
		if err == nil {
			break
		}
	}
	_ = os.Remove(h.journal)
	for _, id := range h.ids {
		h.s.markHeld(id, false)
	}
}

// ended counts nothing as held any more and lets a deploy in.
func (h *volumeHold) ended() {
	for _, id := range h.ids {
		h.s.markHeld(id, false)
	}
	h.done()
}

func (h *volumeHold) done() {
	if h.leave != nil {
		h.leave()
	}
}

// withHealth is the containers whose health check reads one of states.
func withHealth(ctx context.Context, ids []string, states ...string) []string {
	if len(ids) == 0 {
		return nil
	}
	res, err := dockercli.Run(ctx, holdStepTimeout, append([]string{"inspect", "-f", "{{.Id}} {{if .State.Health}}{{.State.Health.Status}}{{end}}"}, ids...)...)
	if err != nil {
		return nil
	}
	var out []string
	for _, line := range strings.Split(res.Stdout, "\n") {
		if f := strings.Fields(line); len(f) == 2 && slices.Contains(states, f[1]) {
			out = append(out, f[0])
		}
	}
	return out
}

// A hold freezes an App's processes where the proxy cannot see it: a paused container loses its routes at the
// proxy's next read, which any other container's start, stop or health change makes (memos, 24 Nov 2026), and
// the proxy then waits 2 s before it reads again. Docker's pause is the way back where freezing is not there.
func freezeContainer(ctx context.Context, id string, on bool) error {
	dir, err := containerCgroup(ctx, id)
	if err != nil {
		return err
	}
	return freezeDir(dir, on)
}

// freezeDir freezes or thaws one cgroup folder; a freeze returns once every process in it stopped.
func freezeDir(dir string, on bool) error {
	v := "0"
	if on {
		v = "1"
	}
	if err := os.WriteFile(filepath.Join(dir, "cgroup.freeze"), []byte(v), 0o644); err != nil || !on {
		return err
	}
	for end := time.Now().Add(holdStepTimeout); ; time.Sleep(2 * time.Millisecond) {
		if b, err := os.ReadFile(filepath.Join(dir, "cgroup.events")); err == nil && strings.Contains(string(b), "frozen 1") {
			return nil
		}
		if time.Now().After(end) {
			_ = os.WriteFile(filepath.Join(dir, "cgroup.freeze"), []byte("0"), 0o644)
			return errors.New("the app's processes did not stop")
		}
	}
}

// containerCgroup is the cgroup v2 folder a running container's processes live in; a var so tests point elsewhere.
var containerCgroup = func(ctx context.Context, id string) (string, error) {
	res, err := dockercli.Run(ctx, holdStepTimeout, "inspect", "-f", "{{.State.Pid}} {{.State.Paused}}", id)
	if err != nil || res.Code != 0 {
		return "", fmt.Errorf("inspect %s: %s", id, combineErr(err, res.Stderr))
	}
	// Docker's own pause freezes the same folder: only Docker undoes it.
	pid, paused, _ := strings.Cut(strings.TrimSpace(res.Stdout), " ")
	if paused != "false" {
		return "", fmt.Errorf("%s is paused by Docker", id)
	}
	raw, err := os.ReadFile("/proc/" + pid + "/cgroup")
	if err != nil || pid == "0" {
		return "", fmt.Errorf("no process for %s", id)
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if rel, ok := strings.CutPrefix(line, "0::"); ok {
			dir := filepath.Join("/sys/fs/cgroup", rel)
			if _, err := os.Stat(filepath.Join(dir, "cgroup.freeze")); err != nil {
				return "", err
			}
			return dir, nil
		}
	}
	return "", errors.New("no cgroup v2 for " + id)
}

// unpauseAll says why a container is not running again, nil when every one is (one that is gone counts):
// thawed when it was frozen, unpaused when Docker paused it.
func unpauseAll(ctx context.Context, ids []string) error {
	var failed []string
	for _, id := range ids {
		var why string
		for try := 0; try < 3; try++ {
			if frozen(ctx, id) {
				err := freezeContainer(ctx, id, false)
				if why = errText(err); err == nil {
					break
				}
				continue
			}
			res, err := dockercli.Run(ctx, holdStepTimeout, "unpause", id)
			if err == nil && res.Code == 0 ||
				strings.Contains(res.Stderr, "is not paused") || strings.Contains(res.Stderr, "No such container") {
				why = ""
				break
			}
			why = combineErr(err, res.Stderr)
			time.Sleep(time.Duration(try+1) * 500 * time.Millisecond)
		}
		if why != "" {
			failed = append(failed, id[:min(12, len(id))]+": "+why)
		}
	}
	if len(failed) > 0 {
		return errors.New(strings.Join(failed, "; "))
	}
	return nil
}

// frozen says whether a hold froze the container: Docker does not know, and still calls it running and unpaused.
func frozen(ctx context.Context, id string) bool {
	dir, err := containerCgroup(ctx, id)
	if err != nil {
		return false
	}
	b, err := os.ReadFile(filepath.Join(dir, "cgroup.freeze"))
	return err == nil && strings.TrimSpace(string(b)) == "1"
}

// holdSweepWait is how long a start waits for the sweep below: an update that answers late is undone (AGT-08).
var holdSweepWait = 5 * time.Second

// sweepBackupHolds unpauses what an earlier run of this agent paused for a copy and never released, and says
// whether there was anything. What takes longer than holdSweepWait goes on behind the start, until it works.
func sweepBackupHolds(dir string) bool {
	files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	if len(files) == 0 {
		return false
	}
	var left sync.WaitGroup
	for _, f := range files {
		left.Go(func() {
			var ids []string
			if b, err := os.ReadFile(f); err == nil {
				_ = json.Unmarshal(b, &ids)
			}
			for ; ; time.Sleep(holdRetry) {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				err := unpauseAll(ctx, ids)
				cancel()
				if err == nil {
					break
				}
				log.Printf("deplo-agent: an app a backup paused is not running again yet: %v", err)
			}
			_ = os.Remove(f)
		})
	}
	done := make(chan struct{})
	go func() { left.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(holdSweepWait):
	}
	return true
}

func (s *Service) markHeld(id string, on bool) {
	s.heldMu.Lock()
	defer s.heldMu.Unlock()
	if s.held == nil {
		s.held = map[string]bool{}
	}
	if on {
		s.held[id] = true
	} else {
		delete(s.held, id)
	}
}

// HeldForBackup reports whether the container is paused for a volume copy, so a health check does not count it as down.
func (s *Service) HeldForBackup(id string) bool {
	if id == "" {
		return false
	}
	s.heldMu.Lock()
	defer s.heldMu.Unlock()
	for h := range s.held {
		if strings.HasPrefix(h, id) {
			return true
		}
	}
	return false
}
