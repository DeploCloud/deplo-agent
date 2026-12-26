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
