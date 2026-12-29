package server

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// A restore runs as long as its backup keeps arriving: the tail (index builds) reads nothing and may take hours.
var (
	restoreStall   = 10 * time.Minute
	restoreCeiling = 12 * time.Hour
)

// stallReader records since when a Read has waited on its source; a busy consumer that is not reading is no stall.
type stallReader struct {
	r       io.Reader
	waiting atomic.Int64
}

func (s *stallReader) Read(p []byte) (int, error) {
	s.waiting.Store(time.Now().UnixNano())
	defer s.waiting.Store(0)
	return s.r.Read(p)
}

// restorePipe is PipeIn for a restore: it gives up when the backup stops arriving, not at a fixed time.
func restorePipe(ctx context.Context, src io.Reader, env []string, argv ...string) (code int, err error) {
	err = unlessStalled(ctx, src, func(ctx context.Context, r io.Reader) (rerr error) {
		code, rerr = dockercli.PipeIn(ctx, restoreCeiling, r, env, argv...)
		return rerr
	})
	return code, err
}

// readStart reads up to n bytes of a backup: io.EOF says that was all of it.
func readStart(ctx context.Context, src io.Reader, n int64) ([]byte, error) {
	var head bytes.Buffer
	err := unlessStalled(ctx, src, func(ctx context.Context, r io.Reader) error {
		done := make(chan error, 1)
		go func() {
			_, err := io.CopyN(&head, r, n)
			done <- err
		}()
		select {
		case err := <-done:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err != nil && err != io.EOF {
		return nil, err
	}
	return head.Bytes(), err
}

func unlessStalled(ctx context.Context, src io.Reader, read func(context.Context, io.Reader) error) error {
	cctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	sr := &stallReader{r: src}
	go func() {
		t := time.NewTicker(restoreStall / 20)
		defer t.Stop()
		for {
			select {
			case <-cctx.Done():
				return
			case <-t.C:
				if w := sr.waiting.Load(); w != 0 && time.Since(time.Unix(0, w)) > restoreStall {
					cancel(fmt.Errorf("the backup stopped arriving for %s", spoken(restoreStall)))
					if c, ok := src.(io.Closer); ok {
						_ = c.Close()
					}
					return
				}
			}
		}
	}()
	err := read(cctx, sr)
	if cause := context.Cause(cctx); err != nil && cause != nil && cause != context.Canceled {
		return cause
	}
	return err
}
