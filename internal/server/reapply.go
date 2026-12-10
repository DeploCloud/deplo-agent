package server

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/atomicfile"
)

// reapplier runs an apply every period and on a kick, from keep on: it follows a new network, and a reboot that
// empties the kernel's tables.
type reapplier struct {
	kicks chan struct{}
	once  sync.Once
}

func newReapplier() reapplier { return reapplier{kicks: make(chan struct{}, 1)} }

// kick applies again soon: a deploy may have just made a network.
func (r *reapplier) kick() {
	select {
	case r.kicks <- struct{}{}:
	default:
	}
}

func (r *reapplier) keep(ctx context.Context, every time.Duration, what string, apply func(context.Context) error) {
	r.once.Do(func() {
		go func() {
			tick := time.NewTicker(every)
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
				case <-r.kicks:
				}
				if err := apply(ctx); err != nil {
					log.Printf("deplo-agent: %s: %v", what, err)
				}
			}
		}()
	})
}

// loadJSON and saveJSON keep the host state each reapplier puts back after a restart.
func loadJSON(path string, v any) {
	if raw, err := os.ReadFile(path); err == nil {
		_ = json.Unmarshal(raw, v)
	}
}

func saveJSON(path string, v any) error {
	raw, _ := json.Marshal(v)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	return atomicfile.Write(path, raw, 0o600)
}
