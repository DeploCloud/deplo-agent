package server

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// drainSettle is the proxy's 2 s between two reads of Docker, and time for the requests already inside to finish.
var drainSettle = 5 * time.Second

// drain takes containers about to stop out of the proxy's rotation, so stopping them cuts no request off. Docker calls
// a container it resumes unhealthy until its next check, and the proxy sends nobody there. Call release once they stopped.
func (s *Service) drain(containers []string, e *emitter) (release func()) {
	ctx := context.Background()
	ids, every := inRotation(ctx, containers)
	if len(ids) == 0 {
		return func() {}
	}
	journal, err := s.journalPaused(ids)
	if err != nil {
		log.Printf("deplo-agent: stopping without moving visitors first: %v", err)
		return func() {}
	}
	e.log("info", "Moving visitors off the containers about to stop, so their open requests can finish.")
	began := time.Now()
	blink := func() {
		for _, id := range startedBefore(ctx, ids, began) {
			_, _ = dockercli.Run(ctx, holdStepTimeout, "pause", id)
			_ = unpauseAll(ctx, []string{id})
		}
	}
	blink()
	quit := make(chan struct{})
	var keeper sync.WaitGroup
	keeper.Add(1)
	go func() {
		defer keeper.Done()
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-quit:
				return
			case <-t.C:
				blink()
			}
		}
	}()
	proxyResync(ctx)
	time.Sleep(drainSettle)
	return func() {
		close(quit)
		keeper.Wait()
		_ = os.Remove(journal)
		// One that was not stopped after all serves again from its next check on.
		for end := time.Now().Add(holdRecoverWait); time.Now().Before(end) && len(withHealth(ctx, ids, "unhealthy")) > 0; {
			time.Sleep(500 * time.Millisecond)
		}
	}
}

// inRotation is which containers the proxy sends visitors to and a health check can take out, and how often to
// repeat that so no check passes in between.
func inRotation(ctx context.Context, containers []string) (ids []string, every time.Duration) {
	every = 15 * time.Second // half of Docker's own default
	if len(containers) == 0 {
		return nil, every
	}
	res, err := dockercli.Run(ctx, holdStepTimeout, append([]string{"inspect", "-f", `{"id":{{json .Id}},"labels":{{json .Config.Labels}},` +
		`"check":{{json .Config.Healthcheck}},"health":{{if .State.Health}}{{json .State.Health.Status}}{{else}}""{{end}}}`}, containers...)...)
	if err != nil {
		return nil, every
	}
	for _, line := range splitLines(res.Stdout) {
		var c struct {
			ID, Health string
			Labels     map[string]string
			Check      struct{ Interval time.Duration }
		}
		if json.Unmarshal([]byte(line), &c) != nil || c.Health != "healthy" || c.Labels["traefik.enable"] != "true" {
			continue
		}
		ids = append(ids, c.ID)
		if c.Check.Interval > 0 {
			every = min(every, c.Check.Interval/2)
		}
	}
	return ids, every
}

// startedBefore leaves out what compose started again since: a service that restarts with one it depends on.
func startedBefore(ctx context.Context, ids []string, t time.Time) []string {
	res, err := dockercli.Run(ctx, holdStepTimeout, append([]string{"inspect", "-f", "{{.Id}} {{json .State.StartedAt}}"}, ids...)...)
	if err != nil {
		return nil
	}
	var out []string
	for _, line := range splitLines(res.Stdout) {
		id, at, _ := strings.Cut(line, " ")
		if started, err := time.Parse(time.RFC3339, strings.Trim(at, `"`)); err == nil && started.Before(t) {
			out = append(out, id)
		}
	}
	return out
}

// aboutToStop asks compose which containers an `up` stops: one it keeps must stay healthy, or what depends on it fails.
func aboutToStop(ctx context.Context, env, up []string) []string {
	args := slices.Insert(slices.Clone(up), 1, "--dry-run")
	res, _ := dockercli.RunEnv(ctx, time.Minute, env, args...)
	var out []string
	for _, line := range splitLines(res.Stdout + "\n" + res.Stderr) {
		f := strings.Fields(line)
		i := slices.Index(f, "Container")
		if i >= 0 && len(f) > i+2 && (f[i+2] == "Recreate" || f[i+2] == "Stopping") && !slices.Contains(out, f[i+1]) {
			out = append(out, f[i+1])
		}
	}
	return out
}
