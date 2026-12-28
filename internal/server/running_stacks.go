package server

import (
	"context"
	"errors"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

var (
	dockerPidFile     = "/run/docker.pid"
	runningStacksTick = time.Minute
)

// runningStacks remembers which stacks run: when Docker or the server restarts, Docker starts again only what has a
// restart policy, and a Compose file written without one left its App off.
type runningStacks struct {
	reapplier
	path string
}

type runningSnapshot struct {
	// Docker names the daemon that was up, by when it started.
	Docker string              `json:"docker"`
	Stacks map[string][]string `json:"stacks"` // container ids by slug
}

// StartRunningStacks starts what a restart left off, then keeps the list up to date.
func (s *Service) StartRunningStacks(ctx context.Context) {
	if err := s.applyRunningStacks(ctx); err != nil {
		log.Printf("deplo-agent: running stacks: %v", err)
	}
	s.running.keep(ctx, runningStacksTick, "running stacks", s.applyRunningStacks)
}

func (s *Service) applyRunningStacks(ctx context.Context) error {
	var saved runningSnapshot
	loadJSON(s.running.path, &saved)
	docker := dockerStartedAt()
	stacks, err := listRunningStacks(ctx)
	if err != nil {
		return err
	}
	if saved.Docker != "" && saved.Docker != docker {
		s.startAgain(ctx, saved.Stacks, stacks)
		if stacks, err = listRunningStacks(ctx); err != nil {
			return err
		}
	}
	if saved.Docker == docker && reflect.DeepEqual(saved.Stacks, stacks) {
		return nil
	}
	return saveJSON(s.running.path, runningSnapshot{Docker: docker, Stacks: stacks})
}

// dockerStartedAt tells one run of dockerd from the next: its pid file is written at each start. Without one, a boot.
func dockerStartedAt() string {
	if st, err := os.Stat(dockerPidFile); err == nil {
		return st.ModTime().UTC().Format(time.RFC3339Nano)
	}
	boot, _ := readFileTrimmed(bootIDFile)
	return boot
}

func listRunningStacks(ctx context.Context) (map[string][]string, error) {
	res, err := dockercli.Run(ctx, 30*time.Second, "ps", "--no-trunc", "--filter", "label=deplo.managed=true",
		"--format", `{{.ID}} {{.Label "com.docker.compose.project"}}`)
	if err != nil {
		return nil, err
	}
	if res.Code != 0 {
		return nil, errors.New(dockerErr("ps", res))
	}
	stacks := map[string][]string{}
	for line := range strings.Lines(res.Stdout) {
		id, project, _ := strings.Cut(strings.TrimSpace(line), " ")
		if slug, ok := strings.CutPrefix(project, "deplo-"); ok && validateSlug(slug) == nil {
			stacks[slug] = append(stacks[slug], id)
		}
	}
	for _, ids := range stacks {
		slices.Sort(ids)
	}
	return stacks, nil
}

// startAgain starts each stack that has a container down now and up before, a few at a time.
func (s *Service) startAgain(ctx context.Context, before, now map[string][]string) {
	var wg sync.WaitGroup
	slots := make(chan struct{}, 4)
	for slug, ids := range before {
		down := slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return slices.Contains(now[slug], id) })
		if len(down) == 0 || validateSlug(slug) != nil {
			continue
		}
		wg.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			defer s.lockStack(slug)()
			// Replaced, removed or started since: not ours to start.
			res, err := dockercli.Run(ctx, 30*time.Second, "ps", "-aq", "--no-trunc", "--filter", "status=exited",
				"--filter", "label=com.docker.compose.project=deplo-"+slug)
			if err != nil || !slices.ContainsFunc(strings.Fields(res.Stdout), func(id string) bool { return slices.Contains(down, id) }) {
				return
			}
			out, err := s.startLocked(ctx, slug)
			if err != nil || !out.GetOk() {
				log.Printf("deplo-agent: %s ran before Docker restarted and did not start again: %v %s", slug, err, out.GetError())
				return
			}
			log.Printf("deplo-agent: started %s again: it ran before Docker restarted", slug)
		})
	}
	wg.Wait()
}

func newRunningStacks(dataBase string) runningStacks {
	return runningStacks{reapplier: newReapplier(), path: filepath.Join(dataBase, "running-stacks.json")}
}
