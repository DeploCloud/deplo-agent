package server

import (
	"context"
	"log"
	"sync"
	"time"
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
