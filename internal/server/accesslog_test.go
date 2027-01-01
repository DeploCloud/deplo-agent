package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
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
	// The same site, spelled with the root's dot.
	if got, _ := parseAccessLine([]byte(strings.Replace(traefikLine, "example.com", "example.com.", 1))); got.Host != want.Host {
		t.Fatalf("host %q", got.Host)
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
	if _, err := readAccessFrom(path, &pos, j); err != nil {
		t.Fatal(err)
	}
	if pos.Offset != int64(len(traefikLine)+1) {
		t.Fatalf("offset %d after a half line", pos.Offset)
	}
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	f.WriteString(traefikLine[40:] + "\n")
	f.Close()
	_, _ = readAccessFrom(path, &pos, j)
	got, _, _ := readAll(j, "", 0, 10)
	if len(got) != 2 || strings.Contains(got[0], "session") {
		t.Fatalf("rows %q", got)
	}
	// A rotated file is a new inode: read from its start.
	_ = os.Rename(path, path+".1")
	mustWrite(t, path, traefikLine+"\n")
	_, _ = readAccessFrom(path, &pos, j)
	if got, _, _ := readAll(j, "", 0, 10); len(got) != 3 {
		t.Fatalf("after the rotation: %d rows", len(got))
	}
}

// The proxy goes on writing the renamed file until it is told: that file goes only once it was.
func TestIngestAccessLogLosesNothingToARotationThatFails(t *testing.T) {
	bin, answer := t.TempDir(), filepath.Join(t.TempDir(), "answer")
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte("#!/bin/sh\n[ \"$1\" = exec ] || exit 1\nexit $(cat "+answer+")\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	mustWrite(t, answer, "1")
	s := &Service{dataBase: t.TempDir(), agentDir: t.TempDir()}
	if err := os.MkdirAll(s.accessLogDir(), 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(s.accessLogDir(), accessLogFile)
	mustWrite(t, path, traefikLine+"\n")
	proxy, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()
	rows := func() int {
		got, _, _ := readAll(s.serverLogs().access, "", 0, 100)
		return len(got)
	}
	pos := accessPos{RotatedAt: time.Now().Add(-2 * accessRotateAge)}
	s.ingestAccessLog(t.Context(), &pos)
	if _, err := os.Stat(path + ".1"); err != nil || rows() != 1 {
		t.Fatalf("the file the proxy still writes went: %v, %d rows", err, rows())
	}
	_, _ = proxy.WriteString(traefikLine + "\n")
	s.ingestAccessLog(t.Context(), &pos)
	if rows() != 2 {
		t.Fatalf("%d rows while the proxy was not told, want 2", rows())
	}
	// The agent starts again, and Docker answers.
	_, _ = proxy.WriteString(traefikLine + "\n")
	mustWrite(t, path, traefikLine+"\n")
	mustWrite(t, answer, "0")
	s = &Service{dataBase: s.dataBase, agentDir: s.agentDir}
	s.ingestAccessLog(t.Context(), &pos)
	s.ingestAccessLog(t.Context(), &pos)
	if _, err := os.Stat(path + ".1"); !os.IsNotExist(err) || rows() != 4 {
		t.Fatalf("after the proxy was told: %v, %d rows, want 4 and no old file", err, rows())
	}
}

func TestParseAccessLine_cutsWhatAVisitorCanMakeLong(t *testing.T) {
	line := strings.NewReplacer(
		`"GET"`, `"`+strings.Repeat("M", 2000)+`"`,
		"shop.example.com", strings.Repeat("h", 300),
		"/cart?", "/"+strings.Repeat("a", 2000-2)+"è?",
	).Replace(traefikLine)
	got, ok := parseAccessLine([]byte(line))
	if !ok || len(got.Method) != 32 || len(got.Host) != 253 {
		t.Fatalf("method %d, host %d", len(got.Method), len(got.Host))
	}
	// The letter across the limit goes whole, never half of it.
	if got.Path != "/"+strings.Repeat("a", 2000-2) {
		t.Fatalf("path is %d long and ends in %q", len(got.Path), got.Path[len(got.Path)-3:])
	}
}
