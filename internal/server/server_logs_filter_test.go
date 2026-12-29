package server

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

const filterT0 = int64(1796896800000) // 2026-12-10T10:00:00Z

func writeDay[T any](t *testing.T, s *Service, log string, rows ...T) {
	t.Helper()
	writeDayFile(t, s, log, "20261210", rows...)
}

func writeDayFile[T any](t *testing.T, s *Service, log, day string, rows ...T) {
	t.Helper()
	var b strings.Builder
	for _, r := range rows {
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		b.Write(raw)
		b.WriteByte('\n')
	}
	dir := filepath.Join(s.dataBase, "logs", log)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(dir, day+".jsonl"), b.String())
}

func connTimes(t *testing.T, s *Service, req *pb.ReadServerLogRequest) []int64 {
	t.Helper()
	res, err := s.ReadConnectionLog(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	var out []int64
	for _, r := range res.Rows {
		out = append(out, r.UnixMs-filterT0)
	}
	return out
}

func TestConnectionLogNoFiltersUnchanged(t *testing.T) {
	s := &Service{dataBase: t.TempDir()}
	writeDay(t, s, "connections",
		connRow{T: filterT0, Src: "172.18.0.2", DPort: 25},
		connRow{T: filterT0 + 1, Src: "172.18.0.3", DPort: 443, Egress: "10.77.0.12"},
		connRow{T: filterT0 + 2})
	for name, c := range map[string]struct {
		req  *pb.ReadServerLogRequest
		want []int64
	}{
		"nothing": {&pb.ReadServerLogRequest{}, []int64{0, 1, 2}},
		"since":   {&pb.ReadServerLogRequest{SinceUnixMs: filterT0 + 1}, []int64{1, 2}},
		"limit":   {&pb.ReadServerLogRequest{Limit: 2}, []int64{0, 1}},
		"zeroes":  {&pb.ReadServerLogRequest{UntilUnixMs: 0, MatchIp: "", MatchHost: "", MatchPort: 0}, []int64{0, 1, 2}},
	} {
		if got := connTimes(t, s, c.req); !slices.Equal(got, c.want) {
			t.Errorf("%s: rows %v, want %v", name, got, c.want)
		}
	}
}

func TestConnectionLogMatchIPAndPort(t *testing.T) {
	s := &Service{dataBase: t.TempDir()}
	writeDay(t, s, "connections",
		connRow{T: filterT0, Src: "172.18.0.2", DPort: 443, Egress: "10.77.0.12"},
		connRow{T: filterT0 + 1, Src: "172.18.0.2", DPort: 25, Egress: "10.77.0.12"},
		connRow{T: filterT0 + 2, Src: "172.18.0.3", DPort: 25, Egress: "10.77.0.13"})
	for name, c := range map[string]struct {
		req  *pb.ReadServerLogRequest
		want []int64
	}{
		"egress and port": {&pb.ReadServerLogRequest{MatchIp: "10.77.0.12", MatchPort: 25}, []int64{1}},
		"source":          {&pb.ReadServerLogRequest{MatchIp: "172.18.0.3"}, []int64{2}},
		"port":            {&pb.ReadServerLogRequest{MatchPort: 25}, []int64{1, 2}},
		"until inclusive": {&pb.ReadServerLogRequest{UntilUnixMs: filterT0 + 1}, []int64{0, 1}},
		"limit is rows":   {&pb.ReadServerLogRequest{MatchPort: 25, Limit: 1}, []int64{1}},
	} {
		if got := connTimes(t, s, c.req); !slices.Equal(got, c.want) {
			t.Errorf("%s: rows %v, want %v", name, got, c.want)
		}
	}
}

func TestConnectionLogFilterPagesForward(t *testing.T) {
	s := &Service{dataBase: t.TempDir()}
	rows := make([]connRow, 5000, 5002)
	for i := range rows {
		rows[i] = connRow{T: filterT0 + int64(i), DPort: 443}
	}
	rows = append(rows, connRow{T: filterT0 + 5000, DPort: 25}, connRow{T: filterT0 + 5001, DPort: 443})
	writeDay(t, s, "connections", rows...)
	cursor, found := "", 0
	for range 10 {
		res, err := s.ReadConnectionLog(t.Context(), &pb.ReadServerLogRequest{Cursor: cursor, MatchPort: 25, Limit: 1})
		if err != nil {
			t.Fatal(err)
		}
		found += len(res.Rows)
		if res.NextCursor == cursor {
			break
		}
		if cursor != "" && parseOffset(strings.TrimPrefix(res.NextCursor, "20261210:")) <= parseOffset(strings.TrimPrefix(cursor, "20261210:")) {
			t.Fatalf("cursor went from %s to %s", cursor, res.NextCursor)
		}
		cursor = res.NextCursor
	}
	size := int64(0)
	for _, r := range rows {
		raw, _ := json.Marshal(r)
		size += int64(len(raw)) + 1
	}
	if found != 1 || cursor != "20261210:"+strconv.FormatInt(size, 10) {
		t.Fatalf("found %d, cursor %s, want 1 row and the end %d", found, cursor, size)
	}
}

func TestAccessLogMatchHost(t *testing.T) {
	s := &Service{dataBase: t.TempDir()}
	writeDay(t, s, "access",
		accessRow{T: filterT0, Host: "example.com", Client: "198.51.100.7"},
		accessRow{T: filterT0 + 1, Host: "www.example.com", Client: "198.51.100.7"},
		accessRow{T: filterT0 + 2, Host: "example.com", Client: "198.51.100.8"})
	for name, c := range map[string]struct {
		req  *pb.ReadServerLogRequest
		want []int64
	}{
		"host":            {&pb.ReadServerLogRequest{MatchHost: "Example.COM"}, []int64{0, 2}},
		"host and client": {&pb.ReadServerLogRequest{MatchHost: "Example.COM", MatchIp: "198.51.100.8"}, []int64{2}},
		"port is ignored": {&pb.ReadServerLogRequest{MatchPort: 25, UntilUnixMs: filterT0}, []int64{0}},
	} {
		res, err := s.ReadAccessLog(t.Context(), c.req)
		if err != nil {
			t.Fatal(err)
		}
		var got []int64
		for _, r := range res.Rows {
			got = append(got, r.UnixMs-filterT0)
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("%s: rows %v, want %v", name, got, c.want)
		}
	}
}

func TestAccessLogFilterEmptyWindow(t *testing.T) {
	s := &Service{dataBase: t.TempDir()}
	writeDay(t, s, "access", accessRow{T: filterT0, Host: "example.com"}, accessRow{T: filterT0 + 2, Host: "example.com"})
	res, err := s.ReadAccessLog(t.Context(), &pb.ReadServerLogRequest{SinceUnixMs: filterT0 + 2, UntilUnixMs: filterT0 + 1})
	if err != nil || len(res.Rows) != 0 {
		t.Fatalf("rows %v, err %v", res.GetRows(), err)
	}
}

func lowerScanBudget(t *testing.T, n int) {
	was := filteredScanBudget
	filteredScanBudget = n
	t.Cleanup(func() { filteredScanBudget = was })
}

func TestConnectionLogUntilStopsAtItsDay(t *testing.T) {
	s := &Service{dataBase: t.TempDir()}
	writeDay(t, s, "connections", connRow{T: filterT0})
	// A row no writer files here: read only if the day after until's is opened.
	mustWrite(t, filepath.Join(s.dataBase, "logs", "connections", "20261211.jsonl"), `{"t":1}`+"\n")
	res, err := s.ReadConnectionLog(t.Context(), &pb.ReadServerLogRequest{UntilUnixMs: filterT0})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || !strings.HasPrefix(res.NextCursor, "20261210:") {
		t.Fatalf("%d rows, cursor %s: want 1 row and a cursor on until's day", len(res.Rows), res.NextCursor)
	}
}

func TestConnectionLogScanBudgetPages(t *testing.T) {
	lowerScanBudget(t, 2)
	s := &Service{dataBase: t.TempDir()}
	writeDay(t, s, "connections", connRow{T: filterT0}, connRow{T: filterT0 + 1}, connRow{T: filterT0 + 2},
		connRow{T: filterT0 + 3}, connRow{T: filterT0 + 4, DPort: 25})
	cursor, last := "", int64(0)
	for _, want := range []int{0, 0, 1} {
		res, err := s.ReadConnectionLog(t.Context(), &pb.ReadServerLogRequest{Cursor: cursor, MatchPort: 25})
		if err != nil {
			t.Fatal(err)
		}
		off := parseOffset(strings.TrimPrefix(res.NextCursor, "20261210:"))
		if len(res.Rows) != want || off <= last {
			t.Fatalf("from %q: %d rows, cursor %s; want %d rows and a greater cursor", cursor, len(res.Rows), res.NextCursor, want)
		}
		cursor, last = res.NextCursor, off
	}
}

func TestConnectionLogNoFiltersIgnoresScanBudget(t *testing.T) {
	lowerScanBudget(t, 2)
	s := &Service{dataBase: t.TempDir()}
	writeDay(t, s, "connections", connRow{T: filterT0}, connRow{T: filterT0 + 1}, connRow{T: filterT0 + 2},
		connRow{T: filterT0 + 3}, connRow{T: filterT0 + 4})
	got := connTimes(t, s, &pb.ReadServerLogRequest{SinceUnixMs: filterT0 + 1, Limit: 3})
	if !slices.Equal(got, []int64{1, 2, 3}) {
		t.Fatalf("rows %v", got)
	}
}

func TestServerLogReadsStopOnCancel(t *testing.T) {
	s := &Service{dataBase: t.TempDir()}
	writeDay(t, s, "connections", connRow{T: filterT0}, connRow{T: filterT0 + 1})
	writeDay(t, s, "access", accessRow{T: filterT0})
	ctx, cancel := context.WithCancel(t.Context())
	sent := 0
	_, _, _, err := s.serverLogs().conns.read(ctx, "", 0, 0, 0, 10, rowTime, func([]byte) { sent++; cancel() })
	if !errors.Is(err, context.Canceled) || sent != 1 {
		t.Fatalf("scan: %d rows, err %v", sent, err)
	}
	if _, err := s.ReadConnectionLog(ctx, &pb.ReadServerLogRequest{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("connections: %v", err)
	}
	if _, err := s.ReadAccessLog(ctx, &pb.ReadServerLogRequest{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("access: %v", err)
	}
}

func TestServerLogMatchIPComparesAddresses(t *testing.T) {
	s := &Service{dataBase: t.TempDir()}
	writeDay(t, s, "connections",
		connRow{T: filterT0, Src: "172.18.0.2", Egress: "2001:db8::12"},
		connRow{T: filterT0 + 1, Src: "172.18.0.3", Egress: "10.77.0.12"})
	writeDay(t, s, "access", accessRow{T: filterT0, Client: "2001:db8::7"}, accessRow{T: filterT0 + 1, Client: "198.51.100.7"})
	if got := connTimes(t, s, &pb.ReadServerLogRequest{MatchIp: "2001:DB8:0:0::12"}); !slices.Equal(got, []int64{0}) {
		t.Errorf("long IPv6: rows %v", got)
	}
	if got := connTimes(t, s, &pb.ReadServerLogRequest{MatchIp: "::ffff:10.77.0.12"}); !slices.Equal(got, []int64{1}) {
		t.Errorf("mapped IPv4: rows %v", got)
	}
	res, err := s.ReadAccessLog(t.Context(), &pb.ReadServerLogRequest{MatchIp: "2001:0db8::0007"})
	if err != nil || len(res.Rows) != 1 || res.Rows[0].UnixMs != filterT0 {
		t.Errorf("access long IPv6: %v, %v", res.GetRows(), err)
	}
}

func TestServerLogMatchIPRefusesAMalformedAddress(t *testing.T) {
	s := &Service{dataBase: t.TempDir()}
	writeDay(t, s, "connections", connRow{T: filterT0, Src: "172.18.0.2"})
	writeDay(t, s, "access", accessRow{T: filterT0, Client: "198.51.100.7"})
	req := &pb.ReadServerLogRequest{MatchIp: "198.51.100"}
	if _, err := s.ReadConnectionLog(t.Context(), req); status.Code(err) != codes.InvalidArgument {
		t.Errorf("connections: %v", err)
	}
	if _, err := s.ReadAccessLog(t.Context(), req); status.Code(err) != codes.InvalidArgument {
		t.Errorf("access: %v", err)
	}
}

func TestConnectionLogSinceBeforeTheOldestDayIsAGap(t *testing.T) {
	s := &Service{dataBase: t.TempDir()}
	writeDay(t, s, "connections", connRow{T: filterT0})
	for name, c := range map[string]struct {
		since int64
		gap   bool
	}{
		"days before":  {filterT0 - 2*86_400_000, true},
		"the same day": {filterT0 - 3_600_000, false},
		"no since":     {0, false},
	} {
		res, err := s.ReadConnectionLog(t.Context(), &pb.ReadServerLogRequest{SinceUnixMs: c.since, UntilUnixMs: filterT0})
		if err != nil || res.Gap != c.gap || len(res.Rows) != 1 {
			t.Errorf("%s: gap %v, %d rows, err %v; want gap %v and the row", name, res.GetGap(), len(res.GetRows()), err, c.gap)
		}
	}
}

// pageToWindowEnd follows next_cursor until window_end, as the panel does, and fails past 5 calls.
func pageToWindowEnd(t *testing.T, s *Service, req *pb.ReadServerLogRequest) (rows []int64, calls int) {
	t.Helper()
	for calls < 5 {
		calls++
		res, err := s.ReadConnectionLog(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range res.Rows {
			rows = append(rows, r.UnixMs)
		}
		if res.WindowEnd {
			return rows, calls
		}
		req.Cursor = res.NextCursor
	}
	t.Fatalf("no window_end after %d calls, cursor %s", calls, req.Cursor)
	return nil, 0
}

func TestConnectionLogWindowEndsTodayAtARowAfterUntil(t *testing.T) {
	s := &Service{dataBase: t.TempDir()}
	today := time.Now().UTC().Truncate(24 * time.Hour)
	in, until, after := today.UnixMilli()+1, today.UnixMilli()+2, today.UnixMilli()+3
	writeDayFile(t, s, "connections", today.Format("20060102"), connRow{T: in, DPort: 25}, connRow{T: after, DPort: 25})
	rows, calls := pageToWindowEnd(t, s, &pb.ReadServerLogRequest{SinceUnixMs: in, UntilUnixMs: until, MatchPort: 25})
	if !slices.Equal(rows, []int64{in}) || calls != 1 {
		t.Fatalf("rows %v in %d calls; want the one row before until in 1", rows, calls)
	}
}

func TestConnectionLogWindowEndsTodayAtTheEndOfTheFile(t *testing.T) {
	s := &Service{dataBase: t.TempDir()}
	today := time.Now().UTC().Truncate(24 * time.Hour)
	in := today.UnixMilli() + 1
	writeDayFile(t, s, "connections", today.Format("20060102"), connRow{T: in, DPort: 25}, connRow{T: in, DPort: 443})
	rows, calls := pageToWindowEnd(t, s, &pb.ReadServerLogRequest{SinceUnixMs: in, UntilUnixMs: in + 1, MatchPort: 25})
	if !slices.Equal(rows, []int64{in}) || calls != 1 {
		t.Fatalf("rows %v in %d calls; want 1 row in 1", rows, calls)
	}
}

func TestConnectionLogWindowEndNotOnABudgetOrLimitStop(t *testing.T) {
	lowerScanBudget(t, 2)
	s := &Service{dataBase: t.TempDir()}
	writeDay(t, s, "connections", connRow{T: filterT0}, connRow{T: filterT0 + 1}, connRow{T: filterT0 + 2},
		connRow{T: filterT0 + 3, DPort: 25})
	for name, req := range map[string]*pb.ReadServerLogRequest{
		"budget": {UntilUnixMs: filterT0 + 3, MatchPort: 25},
		"limit":  {UntilUnixMs: filterT0 + 3, Limit: 1},
	} {
		res, err := s.ReadConnectionLog(t.Context(), req)
		if err != nil || res.WindowEnd {
			t.Errorf("%s: window_end %v, err %v; want false", name, res.GetWindowEnd(), err)
		}
	}
	rows, _ := pageToWindowEnd(t, s, &pb.ReadServerLogRequest{UntilUnixMs: filterT0 + 3, MatchPort: 25})
	if !slices.Equal(rows, []int64{filterT0 + 3}) {
		t.Fatalf("paged rows %v", rows)
	}
}

func TestServerLogWindowEndNeedsUntil(t *testing.T) {
	s := &Service{dataBase: t.TempDir()}
	writeDay(t, s, "connections", connRow{T: filterT0, DPort: 25})
	writeDay(t, s, "access", accessRow{T: filterT0, Host: "example.com"})
	for _, req := range []*pb.ReadServerLogRequest{{}, {MatchPort: 25}, {SinceUnixMs: filterT0, MatchIp: "::1"}} {
		if res, err := s.ReadConnectionLog(t.Context(), req); err != nil || res.WindowEnd {
			t.Errorf("connections %v: window_end %v, err %v", req, res.GetWindowEnd(), err)
		}
	}
	if res, err := s.ReadAccessLog(t.Context(), &pb.ReadServerLogRequest{MatchHost: "example.com"}); err != nil || res.WindowEnd {
		t.Errorf("access: window_end %v, err %v", res.GetWindowEnd(), err)
	}
	if res, err := s.ReadAccessLog(t.Context(), &pb.ReadServerLogRequest{UntilUnixMs: filterT0}); err != nil || !res.WindowEnd {
		t.Errorf("access with until: window_end %v, err %v", res.GetWindowEnd(), err)
	}
}

func TestAccessLogReadsPastALaterRowToTheEndOfUntilsDay(t *testing.T) {
	s := &Service{dataBase: t.TempDir()}
	// A long request that began before until is filed when it ends, after one that began later.
	writeDay(t, s, "access", accessRow{T: filterT0 + 5, Host: "example.com"}, accessRow{T: filterT0 + 1, Host: "example.com"})
	req := &pb.ReadServerLogRequest{UntilUnixMs: filterT0 + 2}
	res, err := s.ReadAccessLog(t.Context(), req)
	if err != nil || len(res.Rows) != 1 || res.Rows[0].UnixMs != filterT0+1 || !res.WindowEnd {
		t.Fatalf("rows %v, window_end %v, err %v; want the row at +1 and window_end", res.GetRows(), res.GetWindowEnd(), err)
	}
	lowerScanBudget(t, 1)
	if res, err := s.ReadAccessLog(t.Context(), req); err != nil || len(res.Rows) != 0 || res.WindowEnd {
		t.Fatalf("budget stop: rows %v, window_end %v, err %v", res.GetRows(), res.GetWindowEnd(), err)
	}
}

func TestServerLogWithNoDayFileIsAGapFromSince(t *testing.T) {
	s := &Service{dataBase: t.TempDir()}
	for name, c := range map[string]struct {
		req *pb.ReadServerLogRequest
		gap bool
	}{
		"since":    {&pb.ReadServerLogRequest{SinceUnixMs: filterT0, UntilUnixMs: filterT0 + 1}, true},
		"no since": {&pb.ReadServerLogRequest{UntilUnixMs: filterT0 + 1}, false},
	} {
		res, err := s.ReadConnectionLog(t.Context(), c.req)
		if err != nil || res.Gap != c.gap || !res.WindowEnd {
			t.Errorf("connections, %s: gap %v, window_end %v, err %v; want gap %v and window_end", name, res.GetGap(), res.GetWindowEnd(), err, c.gap)
		}
		acc, err := s.ReadAccessLog(t.Context(), c.req)
		if err != nil || acc.Gap != c.gap || !acc.WindowEnd {
			t.Errorf("access, %s: gap %v, window_end %v, err %v; want gap %v and window_end", name, acc.GetGap(), acc.GetWindowEnd(), err, c.gap)
		}
	}
}

// A log that stopped would answer "nothing" for the time after, like one with nothing in it.
func TestServerLogThatStoppedBeforeTheEndIsAGap(t *testing.T) {
	now := time.Now()
	for name, c := range map[string]struct {
		kept, row time.Duration // ago; 0 kept is a log from before the mark
		until     time.Duration
		gap       bool
	}{
		"stopped for days":                 {72 * time.Hour, 72 * time.Hour, 0, true},
		"stopped, asked up to that":        {72 * time.Hour, 72 * time.Hour, 72 * time.Hour, false},
		"quiet but kept":                   {30 * time.Second, 72 * time.Hour, 0, false},
		"quiet but kept, until the future": {30 * time.Second, 72 * time.Hour, -time.Hour, false},
		"no mark, old rows":                {0, 72 * time.Hour, 0, true},
		"no mark, fresh rows":              {0, time.Second, 0, false},
	} {
		s := &Service{dataBase: t.TempDir()}
		at := now.Add(-c.row)
		req := &pb.ReadServerLogRequest{SinceUnixMs: at.UnixMilli(), UntilUnixMs: now.Add(-c.until).UnixMilli()}
		for _, log := range []string{"connections", "access"} {
			day := at.UTC().Format("20060102")
			writeDayFile(t, s, log, day, connRow{T: at.UnixMilli()})
			dir := filepath.Join(s.dataBase, "logs", log)
			if err := os.Chtimes(filepath.Join(dir, day+journalExt), at, at); err != nil {
				t.Fatal(err)
			}
			if c.kept > 0 {
				kept := keptLog{Spans: [][2]int64{{at.UnixMilli(), now.Add(-c.kept).UnixMilli()}}}
				if err := saveJSON(filepath.Join(dir, keptFile), kept); err != nil {
					t.Fatal(err)
				}
			}
		}
		conns, err := s.ReadConnectionLog(t.Context(), req)
		if err != nil || conns.Gap != c.gap {
			t.Errorf("connections, %s: gap %v, err %v; want %v", name, conns.GetGap(), err, c.gap)
		}
		access, err := s.ReadAccessLog(t.Context(), req)
		if err != nil || access.Gap != c.gap {
			t.Errorf("access, %s: gap %v, err %v; want %v", name, access.GetGap(), err, c.gap)
		}
		// Following the log has no end to fall short of.
		if follow, err := s.ReadConnectionLog(t.Context(), &pb.ReadServerLogRequest{}); err != nil || follow.Gap {
			t.Errorf("following, %s: gap %v, err %v", name, follow.GetGap(), err)
		}
	}
}

func TestServerLogReadsSayWhatTheCeilingRefused(t *testing.T) {
	s := &Service{dataBase: t.TempDir()}
	l := s.serverLogs()
	now := time.Now()
	for _, j := range []*journal{l.conns, l.access} {
		j.maxBytes = 1
		if err := j.add(now, connRow{T: now.UnixMilli()}); err != nil {
			t.Fatal(err)
		}
	}
	req := &pb.ReadServerLogRequest{SinceUnixMs: now.UnixMilli(), UntilUnixMs: now.UnixMilli()}
	conns, err := s.ReadConnectionLog(t.Context(), req)
	if err != nil || conns.Lost != 1 {
		t.Errorf("connections: lost %d, err %v; want 1", conns.GetLost(), err)
	}
	access, err := s.ReadAccessLog(t.Context(), req)
	if err != nil || access.Lost != 1 {
		t.Errorf("access: lost %d, err %v; want 1", access.GetLost(), err)
	}
}

func TestIngestAccessLogMarksTheLogKeptOnlyWhileTheProxyWrites(t *testing.T) {
	s := &Service{dataBase: t.TempDir(), agentDir: t.TempDir()}
	j := s.serverLogs().access
	pos := accessPos{RotatedAt: time.Now()}
	s.ingestAccessLog(t.Context(), &pos)
	if !j.lastKept().IsZero() {
		t.Fatal("marked with no proxy log to read")
	}
	if err := os.MkdirAll(s.accessLogDir(), 0o700); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(s.accessLogDir(), accessLogFile), "")
	s.ingestAccessLog(t.Context(), &pos)
	if time.Since(j.lastKept()) > time.Minute {
		t.Fatalf("not marked: %v", j.lastKept())
	}
}

// A day of gigabytes is not read from its start: a read opens near since, and misses nothing for it.
func TestServerLogReadsOpenNearSince(t *testing.T) {
	old := seekStep
	seekStep = 256
	t.Cleanup(func() { seekStep = old })
	lowerScanBudget(t, 400)
	s := &Service{dataBase: t.TempDir()}
	const n, second = 5000, int64(1000)
	conns := make([]connRow, n)
	access := make([]accessRow, n)
	for i := range conns {
		at := filterT0 + int64(i)*second
		conns[i] = connRow{T: at, DPort: 25}
		access[i] = accessRow{T: at, Host: "a.example.com"}
	}
	// Filed when they end: the proxy restarts and a hundred sockets opened long before are written in one go.
	for i := 2500; i < 2600; i++ {
		access[i] = accessRow{T: filterT0, DurMs: int64(i) * second, Host: "a.example.com"}
	}
	writeDay(t, s, "connections", conns...)
	writeDay(t, s, "access", access...)
	for _, from := range []int64{0, 1, 2400, 2550, 4900, 4999} {
		since := filterT0 + from*second
		req := &pb.ReadServerLogRequest{SinceUnixMs: since, UntilUnixMs: since + 5*second, MatchPort: 25, Limit: 1}
		got := connTimes(t, s, req)
		if len(got) != 1 || got[0] != from*second {
			t.Errorf("connections from %d: first row %v in one page", from, got)
		}
		req = &pb.ReadServerLogRequest{SinceUnixMs: since, UntilUnixMs: since + 5*second, MatchHost: "a.example.com", Limit: 1}
		want := from
		if from == 2550 {
			continue // Only sockets there: nothing started at that second.
		}
		res, err := s.ReadAccessLog(t.Context(), req)
		if err != nil || len(res.Rows) != 1 || res.Rows[0].UnixMs != filterT0+want*second {
			t.Errorf("access from %d: %v, err %v", from, res.GetRows(), err)
		}
	}
}

func TestServerLogReadsSayTheCeilingRemovedDaysToKeep(t *testing.T) {
	s := &Service{dataBase: t.TempDir()}
	now := time.Now()
	day := func(ago int) string { return now.UTC().AddDate(0, 0, -ago).Format("20060102") }
	for _, log := range []string{"connections", "access"} {
		for _, ago := range []int{9, 2, 1} {
			writeDayFile(t, s, log, day(ago), connRow{T: now.UnixMilli()})
		}
	}
	l := s.serverLogs()
	trimmed := func() [2]bool {
		c, err := s.ReadConnectionLog(t.Context(), &pb.ReadServerLogRequest{UntilUnixMs: now.UnixMilli()})
		if err != nil {
			t.Fatal(err)
		}
		a, err := s.ReadAccessLog(t.Context(), &pb.ReadServerLogRequest{UntilUnixMs: now.UnixMilli()})
		if err != nil {
			t.Fatal(err)
		}
		return [2]bool{c.Trimmed, a.Trimmed}
	}
	l.conns.prune(now)
	l.access.prune(now)
	if got := trimmed(); got != [2]bool{} {
		t.Fatalf("only a day past its keep time went: trimmed %v", got)
	}
	l.conns.maxBytes = 1
	l.conns.prune(now)
	if got := trimmed(); got != [2]bool{true, false} {
		t.Fatalf("the ceiling took days to keep from the connections: trimmed %v", got)
	}
	// It outlives a restart, and ends once those days would be gone anyway.
	s = &Service{dataBase: s.dataBase}
	if got := trimmed(); !got[0] {
		t.Fatal("forgotten after a restart")
	}
	s.serverLogs().conns.keepDays = 2
	if got := trimmed(); !got[0] {
		t.Fatal("not said on the last day it would be kept")
	}
	s.serverLogs().conns.keepDays = 1
	if got := trimmed(); got[0] {
		t.Fatal("still said when the days are past their keep time")
	}
}

func TestRowTime(t *testing.T) {
	for raw, want := range map[string]int64{
		`{"t":1796896800000,"p":"tcp"}`: 1796896800000,
		`{"p":"tcp","t":7}`:             7,
		`{"t":7}`:                       7,
	} {
		if got, ok := rowTime([]byte(raw)); !ok || got != want {
			t.Errorf("%s: %d, %v", raw, got, ok)
		}
	}
	for _, raw := range []string{"", `{"t":17968{"t":7,"p":"tcp"}`, `{"t":"x","p":1}`, "half a row"} {
		if got, ok := rowTime([]byte(raw)); ok {
			t.Errorf("%q read as %d", raw, got)
		}
	}
}
