package server

import (
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

func TestServerLogReadsSayWhereTheLogHasAHole(t *testing.T) {
	now := time.Now()
	noon := now.UTC().Truncate(24 * time.Hour).Add(-12 * time.Hour)
	at := func(min int) time.Time { return noon.Add(time.Duration(min) * time.Minute) }
	s := &Service{dataBase: t.TempDir()}
	keep := func(from, to int) {
		// Each stretch is another run of the agent.
		s = &Service{dataBase: s.dataBase}
		for _, j := range []*journal{s.serverLogs().conns, s.serverLogs().access} {
			for m := from; m <= to; m++ {
				j.mark(at(m))
			}
			_ = j.add(at(from), connRow{T: at(from).UnixMilli()})
			j.flush()
		}
	}
	keep(0, 20)
	keep(21, 30) // an update of the agent
	keep(90, 100)
	for name, c := range map[string]struct {
		from, to int
		gap      bool
	}{
		"kept all along":             {5, 25, false},
		"over an update":             {15, 28, false},
		"before it was turned on":    {-60, -30, true},
		"from before to after":       {-10, 10, true},
		"inside the hole":            {50, 51, true},
		"over the hole":              {25, 95, true},
		"after the hole":             {91, 99, false},
		"no start, over the hole":    {-1 << 20, 95, true},
		"no start, before the hole":  {-1 << 20, 25, false},
		"past the end of what it is": {95, 200, true},
	} {
		req := &pb.ReadServerLogRequest{UntilUnixMs: at(c.to).UnixMilli()}
		if c.from > -1<<20 {
			req.SinceUnixMs = at(c.from).UnixMilli()
		}
		conns, err := s.ReadConnectionLog(t.Context(), req)
		if err != nil || conns.Gap != c.gap {
			t.Errorf("connections, %s: gap %v, err %v; want %v", name, conns.GetGap(), err, c.gap)
		}
		access, err := s.ReadAccessLog(t.Context(), req)
		if err != nil || access.Gap != c.gap {
			t.Errorf("access, %s: gap %v, err %v; want %v", name, access.GetGap(), err, c.gap)
		}
	}
}

func TestServerLogReadsRememberWhatEachDayLost(t *testing.T) {
	now := time.Now().UTC()
	yesterday := now.AddDate(0, 0, -1)
	s := &Service{dataBase: t.TempDir()}
	l := s.serverLogs()
	for _, j := range []*journal{l.conns, l.access} {
		j.mark(yesterday)
		j.maxBytes = 1
		for range 46 {
			_ = j.add(yesterday, connRow{T: yesterday.UnixMilli()})
		}
		_ = j.add(now, connRow{T: now.UnixMilli()})
	}
	l.lost.Add(3) // The kernel's events came too fast.
	lost := func(from, to time.Time) [2]int64 {
		req := &pb.ReadServerLogRequest{SinceUnixMs: from.UnixMilli(), UntilUnixMs: to.UnixMilli()}
		c, err := s.ReadConnectionLog(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		a, err := s.ReadAccessLog(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		return [2]int64{c.Lost, a.Lost}
	}
	for _, when := range []string{"at once", "after a restart"} {
		if got := lost(yesterday, yesterday); got != [2]int64{46, 46} {
			t.Errorf("%s, yesterday: lost %v", when, got)
		}
		if got := lost(now, now); got != [2]int64{4, 1} {
			t.Errorf("%s, today: lost %v", when, got)
		}
		if got := lost(yesterday, now); got != [2]int64{50, 47} {
			t.Errorf("%s, both days: lost %v", when, got)
		}
		if got := lost(yesterday.AddDate(0, 0, -1), yesterday.AddDate(0, 0, -1)); got != [2]int64{} {
			t.Errorf("%s, the day before: lost %v", when, got)
		}
		for _, j := range []*journal{l.conns, l.access} {
			j.mark(now.Add(10 * time.Second))
		}
		s = &Service{dataBase: s.dataBase}
	}
}

func TestServerLogQuietButKeptIsNoGap(t *testing.T) {
	now := time.Now()
	s := &Service{dataBase: t.TempDir()}
	since := now.Add(-50 * time.Hour)
	for _, j := range []*journal{s.serverLogs().conns, s.serverLogs().access} {
		j.keptLocked().Spans = [][2]int64{{since.UnixMilli(), now.UnixMilli()}}
	}
	req := &pb.ReadServerLogRequest{SinceUnixMs: since.UnixMilli(), UntilUnixMs: now.UnixMilli()}
	for _, when := range []string{"no row ever", "the first row days later"} {
		conns, err := s.ReadConnectionLog(t.Context(), req)
		if err != nil || conns.Gap || !conns.WindowEnd {
			t.Errorf("connections, %s: gap %v, err %v", when, conns.GetGap(), err)
		}
		access, err := s.ReadAccessLog(t.Context(), req)
		if err != nil || access.Gap || !access.WindowEnd {
			t.Errorf("access, %s: gap %v, err %v", when, access.GetGap(), err)
		}
		for _, j := range []*journal{s.serverLogs().conns, s.serverLogs().access} {
			_ = j.add(now, connRow{T: now.UnixMilli()})
		}
	}
	// A day the ceiling took is no longer kept.
	j := s.serverLogs().conns
	_ = j.add(since.Add(time.Hour), connRow{T: since.UnixMilli()})
	_ = j.add(now, connRow{T: now.UnixMilli()})
	j.maxBytes = 1
	j.prune(now)
	if res, err := s.ReadConnectionLog(t.Context(), req); err != nil || !res.Gap || !res.Trimmed {
		t.Errorf("after the ceiling: gap %v, trimmed %v, err %v", res.GetGap(), res.GetTrimmed(), err)
	}
}

// A clock that goes an hour ahead and back leaves rows out of order: none of them may hide another.
func TestServerLogReadsPastAClockThatJumped(t *testing.T) {
	old := seekStep
	seekStep = 256
	t.Cleanup(func() { seekStep = old })
	noon := time.Now().UTC().Truncate(24 * time.Hour).Add(-12 * time.Hour)
	at := func(min int) time.Time { return noon.Add(time.Duration(min) * time.Minute) }
	for name, restart := range map[string]bool{"one run": false, "the agent restarts after the jump": true} {
		s := &Service{dataBase: t.TempDir()}
		add := func(ts ...time.Time) {
			for _, ts := range ts {
				_ = s.serverLogs().conns.add(ts, connRow{T: ts.UnixMilli()})
				_ = s.serverLogs().access.add(ts, accessRow{T: ts.UnixMilli()})
			}
		}
		again := func() {
			for _, j := range []*journal{s.serverLogs().conns, s.serverLogs().access} {
				j.mark(time.Now())
				j.flush()
			}
			s = &Service{dataBase: s.dataBase}
		}
		for m := range 20 {
			add(at(m))
		}
		add(at(80), at(80).Add(time.Second))
		if restart {
			again()
		}
		for m := 20; m < 120; m++ {
			add(at(m))
		}
		again()
		for _, w := range [][3]int{{15, 25, 11}, {30, 40, 11}, {79, 81, 5}, {110, 119, 10}} {
			req := &pb.ReadServerLogRequest{SinceUnixMs: at(w[0]).UnixMilli(), UntilUnixMs: at(w[1]).UnixMilli()}
			conns, err := s.ReadConnectionLog(t.Context(), req)
			if err != nil || len(conns.Rows) != w[2] || !conns.WindowEnd {
				t.Errorf("connections, %s, %v: %d rows, end %v, err %v", name, w, len(conns.GetRows()), conns.GetWindowEnd(), err)
			}
			access, err := s.ReadAccessLog(t.Context(), req)
			if err != nil || len(access.Rows) != w[2] || !access.WindowEnd {
				t.Errorf("access, %s, %v: %d rows, end %v, err %v", name, w, len(access.GetRows()), access.GetWindowEnd(), err)
			}
		}
	}
}

// A clock set back by less than seekSlack is no jump, and hides nothing either.
func TestServerLogReadsPastAClockSetBackALittle(t *testing.T) {
	s := &Service{dataBase: t.TempDir()}
	j := s.serverLogs().conns
	noon := time.Now().UTC().Truncate(24 * time.Hour).Add(-12 * time.Hour)
	for _, sec := range []int{0, 7, 3, 9, 60, 61} {
		_ = j.add(noon.Add(time.Duration(sec)*time.Second), connRow{T: noon.UnixMilli() + int64(sec)*1000})
	}
	res, err := s.ReadConnectionLog(t.Context(), &pb.ReadServerLogRequest{SinceUnixMs: noon.UnixMilli(), UntilUnixMs: noon.UnixMilli() + 5000})
	if err != nil || len(res.Rows) != 2 || !res.WindowEnd {
		t.Fatalf("rows %v, end %v, err %v", res.GetRows(), res.GetWindowEnd(), err)
	}
	// What came after until is still there for a read that goes on.
	res, err = s.ReadConnectionLog(t.Context(), &pb.ReadServerLogRequest{Cursor: res.NextCursor})
	if err != nil || len(res.Rows) != 5 || res.Rows[0].UnixMs != noon.UnixMilli()+7000 {
		t.Fatalf("going on: rows %v, err %v", res.GetRows(), err)
	}
}
