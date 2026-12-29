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

	"github.com/DeploCloud/deplo-agent/internal/room"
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
	// buf is rows not written yet, which size counts.
	buf  []byte
	size int64
	// dropped: rows refused because today alone was over the ceiling, or the disk was down to a tenth free.
	dropped int64
	// noRoom is what the disk said when last looked at.
	noRoom bool
	looked time.Time
	marked time.Time
	// inOrder: rows are filed in time order, so a read stops at the first one past until.
	inOrder bool
	// filed is when a row was written, which only grows along a day's file, within seekSlack, unless the clock jumped:
	// such a day is noted in kept.Mixed. high is the newest in the open file.
	filed func([]byte) (int64, bool)
	high  int64
	// failed: the last write did not reach the disk.
	failed bool
	// kept is keptFile's, read on first use; unsaved: what it says beyond Spans changed since saved.
	kept    *keptLog
	unsaved bool
	saved   time.Time
}

const journalExt = ".jsonl"

const roomEvery = 5 * time.Second

// trimmedFile holds the newest day the ceiling removed before its keep time.
const trimmedFile = "trimmed"

func newJournal(dir string) *journal {
	return &journal{dir: dir, keepDays: 7, maxBytes: 1 << 30, filed: rowTime}
}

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
	day := at.UTC().Format(dayLayout)
	if day != j.day || j.f == nil {
		if err := j.openLocked(day); err != nil {
			j.loseLocked(day, 1)
			j.failed = true
			return err
		}
	}
	if now := time.Now(); now.Sub(j.looked) >= roomEvery {
		j.looked, j.noRoom = now, room.CheckDir(j.dir) != nil
	}
	if j.noRoom || j.size+int64(len(raw))+1 > j.maxBytes {
		j.dropped++
		return nil
	}
	if filed, ok := j.filed(raw); ok {
		if filed < j.high-seekSlack {
			j.mixLocked(day)
		}
		j.high = max(j.high, filed)
	}
	j.buf = append(append(j.buf, raw...), '\n')
	j.size += int64(len(raw)) + 1
	if len(j.buf) >= 64<<10 {
		return j.writeLocked()
	}
	return nil
}

// writeLocked writes the rows not written yet. Those the disk refuses are counted, and the next row opens the file
// again.
func (j *journal) writeLocked() error {
	if len(j.buf) == 0 {
		return nil
	}
	n, err := j.f.Write(j.buf)
	if err != nil {
		if !j.failed {
			logf("write %s: %v", j.f.Name(), err)
		}
		whole := bytes.LastIndexByte(j.buf[:n], '\n') + 1
		j.dropped += int64(bytes.Count(j.buf[whole:], []byte{'\n'}))
		if st, serr := j.f.Stat(); serr == nil && n > whole {
			_ = j.f.Truncate(st.Size() - int64(n-whole))
		}
		_ = j.f.Close()
		j.f = nil
	}
	j.buf, j.failed = j.buf[:0], err != nil
	return err
}

// lastRow is when the newest day was last written; zero with no day.
func (j *journal) lastRow() time.Time {
	days := j.days()
	if len(days) == 0 {
		return time.Time{}
	}
	st, err := os.Stat(filepath.Join(j.dir, days[len(days)-1]+journalExt))
	if err != nil {
		return time.Time{}
	}
	return st.ModTime()
}

func (j *journal) openLocked(day string) error {
	j.closeLocked()
	j.foldLocked()
	if err := os.MkdirAll(j.dir, 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(j.dir, day+journalExt), os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	size, err := endLastRow(f)
	if err != nil {
		_ = f.Close()
		return err
	}
	j.day, j.f, j.size, j.high = day, f, size, j.lastFiled(f, size)
	j.pruneLocked(time.Now())
	return nil
}

// endLastRow ends the half row a power cut left, or the next one would be lost with it; it returns f's size.
func endLastRow(f *os.File) (int64, error) {
	st, err := f.Stat()
	if err != nil || st.Size() == 0 {
		return 0, err
	}
	last := make([]byte, 1)
	if _, err := f.ReadAt(last, st.Size()-1); err != nil || last[0] == '\n' {
		return st.Size(), err
	}
	_, err = f.Write([]byte{'\n'})
	return st.Size() + 1, err
}

// lastFiled is when the last row of f was filed; 0 with none that can be read.
func (j *journal) lastFiled(f *os.File, size int64) int64 {
	tail := make([]byte, min(size, 64<<10))
	if _, err := f.ReadAt(tail, size-int64(len(tail))); err != nil {
		return 0
	}
	tail = bytes.TrimSpace(tail)
	filed, _ := j.filed(tail[bytes.LastIndexByte(tail, '\n')+1:])
	return filed
}

func (j *journal) closeLocked() {
	_ = j.writeLocked()
	if j.f != nil {
		_ = j.f.Close()
		j.f = nil
	}
}

func (j *journal) flush() {
	j.mu.Lock()
	defer j.mu.Unlock()
	_ = j.writeLocked()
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

func (j *journal) oldestKept(now time.Time) string {
	return now.UTC().AddDate(0, 0, -j.keepDays+1).Format(dayLayout)
}

// trimmed: a day that would still be kept went for the ceiling.
func (j *journal) trimmed() bool {
	raw, err := os.ReadFile(filepath.Join(j.dir, trimmedFile))
	j.mu.Lock()
	defer j.mu.Unlock()
	return err == nil && string(raw) >= j.oldestKept(time.Now())
}

func (j *journal) pruneLocked(now time.Time) {
	oldest := j.oldestKept(now)
	if from, err := time.Parse(dayLayout, oldest); err == nil {
		j.keptLocked().forget(from)
	}
	today := now.UTC().Format(dayLayout)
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
			if d >= oldest {
				_ = os.WriteFile(filepath.Join(j.dir, trimmedFile), []byte(d), 0o600)
				if day, err := time.Parse(dayLayout, d); err == nil {
					j.keptLocked().forget(day.AddDate(0, 0, 1))
					j.unsaved = true
				}
			}
		}
	}
}

// read sends rows from the cursor, or from since, to each until limit; at is a row's time. gap: rows the cursor
// pointed at are gone or, in a log that never noted when it was kept, since is before the oldest day. end: every row up to until was read,
// never without it. budget stops after that many rows scanned; 0 means none.
func (j *journal) read(ctx context.Context, cursor string, since, until int64, budget, limit int, at func([]byte) (int64, bool), each func([]byte)) (next string, gap, end bool, err error) {
	j.flush()
	days := j.days()
	unnoted := len(j.spans()) == 0
	if len(days) == 0 {
		return cursor, cursor != "" || (since > 0 && unnoted), until != 0, nil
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
		start = time.UnixMilli(since).UTC().Format(dayLayout)
		gap = unnoted && start < days[0]
		if !j.mixed(start) {
			off = j.seek(start, since-seekSlack)
		}
	}
	last := ""
	if until != 0 {
		last = time.UnixMilli(until).UTC().Format(dayLayout)
	}
	if budget <= 0 {
		budget = math.MaxInt
	}
	next = cursor
	sent, size := 0, 0
	more := func() bool { return sent < limit && size < pageBytes }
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
		pos, done, past = j.readDay(ctx, d, off, since, until, &budget, more, at, func(row []byte) {
			each(row)
			sent++
			size += len(row)
		})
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

// seekSlack is how far out of order rows can be, in milliseconds.
const seekSlack = 10_000

// seekStep is how near a seek gets, in bytes; a var so tests can lower it.
var seekStep = int64(1 << 20)

// seek is where a read of day can start and miss no row filed at t or later.
func (j *journal) seek(day string, t int64) int64 {
	f, err := os.Open(filepath.Join(j.dir, day+journalExt))
	if err != nil {
		return 0
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return 0
	}
	lo, hi := int64(0), st.Size()
	for hi-lo > seekStep {
		mid := lo + (hi-lo)/2
		if at, filed, ok := j.rowAfter(f, mid); ok && filed < t && at < hi {
			lo = at
		} else {
			hi = mid
		}
	}
	return lo
}

// rowAfter is the first whole row past off: where it starts and when it was filed.
func (j *journal) rowAfter(f *os.File, off int64) (at, filed int64, ok bool) {
	if _, err := f.Seek(off, io.SeekStart); err != nil {
		return 0, 0, false
	}
	r := bufio.NewReader(f)
	_, cut, err := readRow(r)
	if err != nil {
		return 0, 0, false
	}
	line, _, err := readRow(r)
	if err != nil {
		return 0, 0, false
	}
	filed, ok = j.filed(bytes.TrimSpace(line))
	return off + cut, filed, ok
}

// readDay reads the whole rows of one day from off; done once there is no more to send, or budget or ctx ran out, or at
// past: the rows after until in an inOrder journal, left unread. Elsewhere, or once the clock jumped, they are skipped.
func (j *journal) readDay(ctx context.Context, day string, off, since, until int64, budget *int, more func() bool, at func([]byte) (int64, bool), each func([]byte)) (pos int64, done, past bool) {
	f, err := os.Open(filepath.Join(j.dir, day+journalExt))
	if err != nil {
		return off, false, false
	}
	defer f.Close()
	if _, err := f.Seek(off, io.SeekStart); err != nil {
		return off, false, false
	}
	r := bufio.NewReaderSize(f, 64<<10)
	inOrder, after := j.inOrder && !j.mixed(day), int64(-1)
	for more() {
		if *budget == 0 || ctx.Err() != nil {
			return off, true, false
		}
		line, n, err := readRow(r)
		if err != nil {
			if after >= 0 {
				return after, true, true
			}
			// A row still being written is read next time, whole.
			return off, false, false
		}
		row := bytes.TrimSpace(line)
		t, ok := at(row)
		if until != 0 && t > until {
			if inOrder && after < 0 {
				after = off
			}
			if inOrder && t > until+seekSlack {
				return after, true, true
			}
			ok = false
		}
		off += n
		*budget--
		if !ok || t < since {
			continue
		}
		each(row)
	}
	return off, true, false
}

// pageBytes ends a page of long rows before its limit of them.
const pageBytes = 4 << 20

// maxRow is more than the longest request the proxy takes and logs; past it there is no row, only a broken file.
var maxRow = int64(16 << 20)

// readRow reads up to the next end of line, n bytes on. row is good until the next read, and nil when longer than
// maxRow: it is not kept in memory.
func readRow(r *bufio.Reader) (row []byte, n int64, err error) {
	for {
		part, err := r.ReadSlice('\n')
		n += int64(len(part))
		switch {
		case err == nil && n == int64(len(part)):
			return part, n, nil
		case n <= maxRow:
			row = append(row, part...)
		default:
			row = nil
		}
		if err != bufio.ErrBufferFull {
			return row, n, err
		}
	}
}

func parseOffset(s string) int64 {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return 0
	}
	return n
}
