package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// journal keeps rows as JSON lines, one file per UTC day, dropped by age and by a ceiling on their size. A cursor
// is "<day>:<offset>", the byte after the last row read.
type journal struct {
	mu       sync.Mutex
	dir      string
	keepDays int
	maxBytes int64
	day      string
	f        *os.File
	w        *bufio.Writer
	size     int64
	// dropped: rows refused because today alone was over the ceiling.
	dropped int64
	// inOrder: rows are filed in time order, so a read stops at the first one past until.
	inOrder bool
}

const journalExt = ".jsonl"

func newJournal(dir string) *journal { return &journal{dir: dir, keepDays: 7, maxBytes: 1 << 30} }

func (j *journal) setLimits(keepDays, maxMB int32) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.keepDays, j.maxBytes = 7, 1<<30
	if keepDays > 0 {
		j.keepDays = int(keepDays)
	}
	if maxMB > 0 {
		j.maxBytes = int64(maxMB) << 20
	}
}

func (j *journal) add(at time.Time, row any) error {
	raw, err := json.Marshal(row)
	if err != nil {
		return err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	day := at.UTC().Format("20060102")
	if day != j.day || j.f == nil {
		if err := j.openLocked(day); err != nil {
			return err
		}
	}
	if j.size+int64(len(raw))+1 > j.maxBytes {
		j.dropped++
		return nil
	}
	j.w.Write(raw)
	j.w.WriteByte('\n')
	j.size += int64(len(raw)) + 1
	return nil
}

func (j *journal) openLocked(day string) error {
	j.closeLocked()
	if err := os.MkdirAll(j.dir, 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(j.dir, day+journalExt), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	st, _ := f.Stat()
	j.day, j.f, j.w, j.size = day, f, bufio.NewWriterSize(f, 64<<10), st.Size()
	j.pruneLocked(time.Now())
	return nil
}

func (j *journal) closeLocked() {
	if j.f != nil {
		_ = j.w.Flush()
		_ = j.f.Close()
		j.f, j.w = nil, nil
	}
}

func (j *journal) flush() {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.w != nil {
		_ = j.w.Flush()
	}
}

func (j *journal) days() []string {
	entries, _ := os.ReadDir(j.dir)
	var out []string
	for _, e := range entries {
		if d, ok := strings.CutSuffix(e.Name(), journalExt); ok && len(d) == 8 {
			out = append(out, d)
		}
	}
	slices.Sort(out)
	return out
}

// prune drops the days past keepDays, then the oldest until the rest fits under the ceiling; today stays.
func (j *journal) prune(now time.Time) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.pruneLocked(now)
}

func (j *journal) pruneLocked(now time.Time) {
	oldest := now.UTC().AddDate(0, 0, -j.keepDays+1).Format("20060102")
	today := now.UTC().Format("20060102")
	var total int64
	sizes := map[string]int64{}
	days := j.days()
	for _, d := range days {
		if st, err := os.Stat(filepath.Join(j.dir, d+journalExt)); err == nil {
			sizes[d] = st.Size()
			total += st.Size()
		}
	}
	for _, d := range days {
		if d == today || d == j.day || (d >= oldest && total <= j.maxBytes) {
			continue
		}
		if os.Remove(filepath.Join(j.dir, d+journalExt)) == nil {
			total -= sizes[d]
		}
	}
}

// read sends rows from the cursor, or from since, to each until limit; at is a row's time. gap: rows the cursor
// pointed at are gone, or since is before the oldest day or there is none. end: every row up to until was read,
// never without it. budget stops after that many rows scanned; 0 means none.
func (j *journal) read(ctx context.Context, cursor string, since, until int64, budget, limit int, at func([]byte) (int64, bool), each func([]byte)) (next string, gap, end bool, err error) {
	j.flush()
	days := j.days()
	if len(days) == 0 {
		return cursor, cursor != "" || since > 0, until != 0, nil
	}
	start, off := "", int64(0)
	if d, o, ok := strings.Cut(cursor, ":"); ok && len(d) == 8 {
		i, found := slices.BinarySearch(days, d)
		switch {
		case found:
			start, off = d, parseOffset(o)
		case i < len(days):
			// The cursor's day is gone: on from the next one kept.
			start, gap = days[i], true
		default:
			return cursor, false, until != 0, nil
		}
	} else if since > 0 {
		start = time.UnixMilli(since).UTC().Format("20060102")
		gap = start < days[0]
	}
	last := ""
	if until != 0 {
		last = time.UnixMilli(until).UTC().Format("20060102")
	}
	if budget <= 0 {
		budget = math.MaxInt
	}
	next = cursor
	sent := 0
	done := false
	for _, d := range days {
		if d < start {
			continue
		}
		if last != "" && d > last {
			break
		}
		if d != start {
			off = 0
		}
		var pos int64
		var past bool
		pos, done, past = j.readDay(ctx, d, off, since, until, &budget, limit-sent, at, func(row []byte) { each(row); sent++ })
		next = d + ":" + strconv.FormatInt(pos, 10)
		if past {
			return next, gap, true, ctx.Err()
		}
		if done {
			break
		}
	}
	return next, gap, until != 0 && !done, ctx.Err()
}

// readDay reads the whole rows of one day from off; done once limit rows went out, or budget or ctx ran out, or at
// past: a row after until in an inOrder journal, left unread. Elsewhere such a row is skipped.
func (j *journal) readDay(ctx context.Context, day string, off, since, until int64, budget *int, limit int, at func([]byte) (int64, bool), each func([]byte)) (pos int64, done, past bool) {
	f, err := os.Open(filepath.Join(j.dir, day+journalExt))
	if err != nil {
		return off, false, false
	}
	defer f.Close()
	if _, err := f.Seek(off, io.SeekStart); err != nil {
		return off, false, false
	}
	r := bufio.NewReaderSize(f, 64<<10)
	n := 0
	for n < limit {
		if *budget == 0 || ctx.Err() != nil {
			return off, true, false
		}
		line, err := r.ReadBytes('\n')
		if err != nil {
			// A row still being written is read next time, whole.
			return off, false, false
		}
		row := bytes.TrimSpace(line)
		t, ok := at(row)
		if until != 0 && t > until {
			if j.inOrder {
				return off, true, true
			}
			ok = false
		}
		off += int64(len(line))
		*budget--
		if !ok || t < since {
			continue
		}
		each(row)
		n++
	}
	return off, true, false
}

func parseOffset(s string) int64 {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return 0
	}
	return n
}
