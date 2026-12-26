package server

import (
	"path/filepath"
	"slices"
	"time"
)

// keptFile says when the log was being kept, rows or not, and what each day lost: a restart forgets neither.
const keptFile = "kept"

const (
	keptEvery = time.Minute
	// keptSlack is how long after its last mark a log still counts as kept.
	keptSlack = 2 * time.Minute
	lostEvery = 5 * time.Second
)

type keptLog struct {
	// Spans are from and to, in unix milliseconds.
	Spans [][2]int64 `json:"spans,omitempty"`
	// Lost is rows by UTC day.
	Lost map[string]int64 `json:"lost,omitempty"`
	// Mixed is the days whose rows are out of order, the clock having jumped: read whole.
	Mixed []string `json:"mixed,omitempty"`
}

const dayLayout = "20060102"

func (j *journal) keptLocked() *keptLog {
	if j.kept == nil {
		j.kept = &keptLog{}
		loadJSON(filepath.Join(j.dir, keptFile), j.kept)
		if j.kept.Lost == nil {
			j.kept.Lost = map[string]int64{}
		}
	}
	return j.kept
}

// foldLocked gives the rows dropped since the last call to the day they were for.
func (j *journal) foldLocked() {
	j.loseLocked(j.day, j.dropped)
	j.dropped = 0
}

func (j *journal) loseLocked(day string, n int64) {
	if n > 0 {
		j.keptLocked().Lost[day] += n
		j.unsaved = true
	}
}

func (j *journal) mixLocked(day string) {
	if k := j.keptLocked(); !slices.Contains(k.Mixed, day) {
		k.Mixed = append(k.Mixed, day)
		j.unsaved = true
	}
}

func (j *journal) mixed(day string) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return slices.Contains(j.keptLocked().Mixed, day)
}

// lose counts n rows of at's day that never reached the log.
func (j *journal) lose(at time.Time, n int64) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.loseLocked(at.UTC().Format(dayLayout), n)
}

// mark notes that the log is being kept now, on disk once a minute, and what it lost within lostEvery.
func (j *journal) mark(now time.Time) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.foldLocked()
	// After a failed write it is not kept now; the next mark tries the disk itself, for a log with no row to try it.
	due := !j.failed && now.Sub(j.marked).Abs() >= keptEvery
	j.failed = false
	if !due && (!j.unsaved || now.Sub(j.saved).Abs() < lostEvery) {
		return
	}
	k := j.keptLocked()
	if due {
		k.hold(now.UnixMilli())
	}
	j.saved = now
	switch err := saveJSON(filepath.Join(j.dir, keptFile), k); {
	case err == nil:
		j.unsaved = false
		if due {
			j.marked = now
		}
	case due:
		j.marked = now.Add(lostEvery - keptEvery)
	}
}

func (k *keptLog) hold(now int64) {
	if n := len(k.Spans); n > 0 {
		if s := &k.Spans[n-1]; now >= s[0] && now <= s[1]+keptSlack.Milliseconds() {
			s[1] = max(s[1], now)
			return
		}
	}
	k.Spans = append(k.Spans, [2]int64{now, now})
}

// forget drops what was noted of the time before from.
func (k *keptLog) forget(from time.Time) {
	ms := from.UnixMilli()
	k.Spans = slices.DeleteFunc(k.Spans, func(s [2]int64) bool { return s[1] < ms })
	for i := range k.Spans {
		k.Spans[i][0] = max(k.Spans[i][0], ms)
	}
	k.Mixed = slices.DeleteFunc(k.Mixed, func(d string) bool { return d < from.UTC().Format(dayLayout) })
	for d := range k.Lost {
		if d < from.UTC().Format(dayLayout) {
			delete(k.Lost, d)
		}
	}
}

// lastKept is the end of the last span, or the newest day's last row with none noted; zero with neither.
func (j *journal) lastKept() time.Time {
	var last int64
	for _, s := range j.spans() {
		last = max(last, s[1])
	}
	if last > 0 {
		return time.UnixMilli(last)
	}
	return j.lastRow()
}

func (j *journal) spans() [][2]int64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	s := slices.Clone(j.keptLocked().Spans)
	slices.SortFunc(s, func(a, b [2]int64) int { return int(a[0] - b[0]) })
	return s
}

// unkept: the log was not being kept for a part of since to until, so rows of then may never have been written.
func (j *journal) unkept(since, until int64) bool {
	if until == 0 {
		return false
	}
	end := min(until, time.Now().UnixMilli())
	spans := j.spans()
	if len(spans) == 0 {
		last := j.lastRow()
		return !last.IsZero() && end-last.UnixMilli() > keptSlack.Milliseconds()
	}
	at := since
	if since == 0 {
		at = spans[0][0]
	}
	for _, s := range spans {
		if at >= end || s[0] > at {
			break
		}
		at = max(at, s[1]+keptSlack.Milliseconds())
	}
	return at < end
}

// lost is the rows of the days since to until that never reached the log; a zero end is open.
func (j *journal) lost(since, until int64) int64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.foldLocked()
	var n int64
	for d, rows := range j.keptLocked().Lost {
		if (since == 0 || d >= time.UnixMilli(since).UTC().Format(dayLayout)) &&
			(until == 0 || d <= time.UnixMilli(until).UTC().Format(dayLayout)) {
			n += rows
		}
	}
	return n
}

func (j *journal) refused() int64 { return j.lost(0, 0) }
