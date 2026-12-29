package server

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/room"
)

type testRow struct {
	T int64  `json:"t"`
	V string `json:"v"`
}

func readAll(j *journal, cursor string, since int64, limit int) (vals []string, next string, gap bool) {
	next, gap, _, _ = j.read(context.Background(), cursor, since, 0, 0, limit, rowTime, func(raw []byte) { vals = append(vals, string(raw)) })
	return vals, next, gap
}

func TestJournal_readsOnFromItsCursorAcrossDays(t *testing.T) {
	j := newJournal(t.TempDir())
	// Near today: add prunes by the real clock.
	d1 := time.Now().UTC().Truncate(24 * time.Hour).Add(-25 * time.Hour)
	d2 := d1.Add(2 * time.Hour)
	for i, at := range []time.Time{d1, d1.Add(time.Minute), d2} {
		if err := j.add(at, testRow{T: at.UnixMilli(), V: string(rune('a' + i))}); err != nil {
			t.Fatal(err)
		}
	}
	got, next, gap := readAll(j, "", 0, 2)
	if len(got) != 2 || gap || !strings.HasPrefix(next, d1.Format("20060102:")) {
		t.Fatalf("first read %q %q %v", got, next, gap)
	}
	got, next, _ = readAll(j, next, 0, 10)
	if len(got) != 1 || !strings.Contains(got[0], `"v":"c"`) || !strings.HasPrefix(next, d2.Format("20060102:")) {
		t.Fatalf("second read %q %q", got, next)
	}
	if got, again, _ := readAll(j, next, 0, 10); len(got) != 0 || again != next {
		t.Fatalf("nothing new still moved: %q %q", got, again)
	}
	// since skips what is older, even on the same day.
	if got, _, _ := readAll(j, "", d1.Add(time.Minute).UnixMilli(), 10); len(got) != 2 {
		t.Fatalf("since read %q", got)
	}
}

func TestJournal_saysWhenItsCursorsDayIsGoneAndKeepsUnderItsCeiling(t *testing.T) {
	dir := t.TempDir()
	j := newJournal(dir)
	j.setLimits(2, 0)
	now := time.Now().UTC()
	old := now.AddDate(0, 0, -5)
	_ = j.add(old, testRow{T: old.UnixMilli(), V: "old"})
	_, cursor, _ := readAll(j, "", 0, 10)
	_ = j.add(now, testRow{T: now.UnixMilli(), V: "new"})
	j.prune(now)
	if _, err := os.Stat(filepath.Join(dir, old.Format("20060102")+journalExt)); !os.IsNotExist(err) {
		t.Fatalf("a day past keep_days stayed: %v", err)
	}
	got, _, gap := readAll(j, cursor, 0, 10)
	if !gap || len(got) != 1 || !strings.Contains(got[0], "new") {
		t.Fatalf("after the prune: %q gap=%v", got, gap)
	}
	j.maxBytes = 40
	for range 5 {
		_ = j.add(now, testRow{T: now.UnixMilli(), V: "more"})
	}
	if j.dropped == 0 {
		t.Fatal("today over the ceiling still grew")
	}
}

func TestJournal_stopsAtATenthOfTheDiskAndCountsWhatItLost(t *testing.T) {
	real := room.Stat
	t.Cleanup(func() { room.Stat = real })
	free := int64(99)
	room.Stat = func(string) (int64, int64, bool) { return free, 1000, true }
	j := newJournal(t.TempDir())
	now := time.Now().UTC()
	add := func(v string) { _ = j.add(now, testRow{T: now.UnixMilli(), V: v}) }
	add("full")
	add("still full")
	if got, _, _ := readAll(j, "", 0, 10); len(got) != 0 || j.refused() != 2 {
		t.Fatalf("on a full disk: %q, %d refused", got, j.refused())
	}
	free = 100
	j.looked = time.Time{}
	add("room again")
	if got, _, _ := readAll(j, "", 0, 10); len(got) != 1 || j.refused() != 2 {
		t.Fatalf("with room again: %q, %d refused", got, j.refused())
	}
}

func TestJournal_goesOnAfterAWriteTheDiskRefused(t *testing.T) {
	j := newJournal(t.TempDir())
	now := time.Now().UTC()
	add := func(v string) { _ = j.add(now, testRow{T: now.UnixMilli(), V: v}) }
	add("before")
	j.flush()
	// A file open for reading refuses every write, as a full disk does.
	ro, err := os.Open(filepath.Join(j.dir, now.Format("20060102")+journalExt))
	if err != nil {
		t.Fatal(err)
	}
	_ = j.f.Close()
	j.f = ro
	add("lost")
	add("lost too")
	j.flush()
	j.mark(now)
	if j.refused() != 2 || len(j.spans()) != 0 {
		t.Fatalf("%d refused, want 2; marked %v, want never", j.refused(), j.spans())
	}
	add("after")
	j.flush()
	if got, _, _ := readAll(j, "", 0, 10); len(got) != 2 || !strings.Contains(got[1], "after") {
		t.Fatalf("rows %q", got)
	}
	j.mark(now)
	if len(j.spans()) == 0 {
		t.Fatal("not marked once it writes again")
	}
}

func TestJournal_endsTheHalfRowAPowerCutLeft(t *testing.T) {
	j := newJournal(t.TempDir())
	now := time.Now().UTC()
	mustWrite(t, filepath.Join(j.dir, now.Format("20060102")+journalExt), `{"t":17967`)
	_ = j.add(now, testRow{T: now.UnixMilli(), V: "after"})
	if got, _, _ := readAll(j, "", 0, 10); len(got) != 1 || !strings.Contains(got[0], "after") {
		t.Fatalf("rows %q", got)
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

func (j *journal) refused() int64 { return j.lost(0, 0) }
