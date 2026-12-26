package server

import (
	"bufio"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// Rows from before what a visitor sends was cut: a page of them stops by bytes, and the next goes on.
func TestAccessLogPagesOfLongRowsStaySmall(t *testing.T) {
	s := &Service{dataBase: t.TempDir()}
	rows := make([]accessRow, 200)
	for i := range rows {
		rows[i] = accessRow{T: filterT0 + int64(i), Host: "example.com", Path: "/" + strings.Repeat("a", 50_000)}
	}
	writeDay(t, s, "access", rows...)
	req := &pb.ReadServerLogRequest{SinceUnixMs: filterT0, UntilUnixMs: filterT0 + 1000, MatchHost: "example.com", Limit: 5000}
	pages, next := 0, filterT0
	for {
		res, err := s.ReadAccessLog(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		pages++
		if len(res.Rows) > 100 {
			t.Fatalf("page %d holds %d rows of 50 KB", pages, len(res.Rows))
		}
		for _, r := range res.Rows {
			if r.UnixMs != next || len(r.Path) != maxPath {
				t.Fatalf("row at %d with a path of %d; want %d and %d", r.UnixMs, len(r.Path), next, maxPath)
			}
			next++
		}
		if res.WindowEnd {
			break
		}
		req.Cursor = res.NextCursor
	}
	if next != filterT0+200 || pages < 2 {
		t.Fatalf("%d rows in %d pages", next-filterT0, pages)
	}
}

func TestReadRow_keepsNoRowLongerThanItsMost(t *testing.T) {
	was := maxRow
	maxRow = 100
	t.Cleanup(func() { maxRow = was })
	long := strings.Repeat("\x00", 5000)
	r := bufio.NewReaderSize(strings.NewReader("one\n"+strings.Repeat("b", 90)+"\n"+long+"\ntwo\n"+long), 16)
	for i, want := range []struct {
		row string
		n   int64
	}{{"one\n", 4}, {strings.Repeat("b", 90) + "\n", 91}, {"", 5001}, {"two\n", 4}} {
		row, n, err := readRow(r)
		if err != nil || string(row) != want.row || n != want.n {
			t.Fatalf("row %d: %q of %d, err %v", i, row, n, err)
		}
	}
	if row, n, err := readRow(r); err != io.EOF || row != nil || n != 5000 {
		t.Fatalf("no end of line: %d kept of %d, err %v", len(row), n, err)
	}
}

func TestReadAccessFrom_countsALineTooLongAndGoesOn(t *testing.T) {
	was := maxRow
	maxRow = 1000
	t.Cleanup(func() { maxRow = was })
	path := filepath.Join(t.TempDir(), accessLogFile)
	// What a power cut leaves: zeros with no end of line, until the proxy writes on.
	mustWrite(t, path, strings.Repeat("\x00", 200_000))
	j := newJournal(t.TempDir())
	var pos accessPos
	if _, _, err := readAccessFrom(path, &pos, j); err != nil || pos.Offset != 0 {
		t.Fatalf("offset %d, err %v", pos.Offset, err)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString("\n" + traefikLine + "\n")
	_ = f.Close()
	_, _, _ = readAccessFrom(path, &pos, j)
	got, _, _ := readAll(j, "", 0, 10)
	if len(got) != 1 || j.lost(time.Now().UnixMilli(), 0) != 1 || pos.Offset != int64(200_002+len(traefikLine)) {
		t.Fatalf("%d rows, %d lost, offset %d", len(got), j.refused(), pos.Offset)
	}
}
