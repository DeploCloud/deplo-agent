package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const traefikLine = `{"ClientHost":"198.51.100.7","DownstreamContentSize":512,"DownstreamStatus":200,"Duration":12500000,` +
	`"RequestHost":"shop.example.com","RequestMethod":"GET","RequestPath":"/cart?session=secret","RouterName":"deplo-web-0@docker",` +
	`"ServiceName":"deplo-web@docker","StartUTC":"2026-12-10T10:00:00.123456789Z","level":"info","msg":"","time":"2026-12-10T10:00:00Z"}`

func TestParseAccessLine_keepsTheFieldsWithoutTheQuery(t *testing.T) {
	got, ok := parseAccessLine([]byte(traefikLine))
	want := accessRow{T: 1796896800123, Host: "shop.example.com", Method: "GET", Path: "/cart", Status: 200, Client: "198.51.100.7",
		Bytes: 512, DurMs: 12, Router: "deplo-web-0@docker", Svc: "deplo-web@docker"}
	if !ok || got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if _, ok := parseAccessLine([]byte(`{"level":"error","msg":"proxy log"}`)); ok {
		t.Fatal("a line that is no request was kept")
	}
}

func TestReadAccessFrom_readsWholeLinesOnceAndStartsANewFileAt0(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, accessLogFile)
	j := newJournal(t.TempDir())
	mustWrite(t, path, traefikLine+"\n"+traefikLine[:40])
	var pos accessPos
	if _, _, err := readAccessFrom(path, &pos, j); err != nil {
		t.Fatal(err)
	}
	if pos.Offset != int64(len(traefikLine)+1) {
		t.Fatalf("offset %d after a half line", pos.Offset)
	}
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	f.WriteString(traefikLine[40:] + "\n")
	f.Close()
	_, _, _ = readAccessFrom(path, &pos, j)
	got, _, _ := readAll(j, "", 0, 10)
	if len(got) != 2 || strings.Contains(got[0], "session") {
		t.Fatalf("rows %q", got)
	}
	// A rotated file is a new inode: read from its start.
	_ = os.Rename(path, path+".1")
	mustWrite(t, path, traefikLine+"\n")
	_, _, _ = readAccessFrom(path, &pos, j)
	if got, _, _ := readAll(j, "", 0, 10); len(got) != 3 {
		t.Fatalf("after the rotation: %d rows", len(got))
	}
}
