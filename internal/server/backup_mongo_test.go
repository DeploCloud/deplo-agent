package server

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// Runs the mongo script against fake tools: mongosh answers as a replica set member or a standalone,
// the others print their arguments.
func runMongoScript(t *testing.T, script string, replicaSet bool) string {
	return runMongoTools(t, script, replicaSet, false, "s3cret")
}

// runMongoTools is runMongoScript with tools that take a --config file when takesConfig, which they print.
func runMongoTools(t *testing.T, script string, replicaSet, takesConfig bool, pw string) string {
	t.Helper()
	dir := t.TempDir()
	write := func(name, body string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	exit := "3"
	if replicaSet {
		exit = "0"
	}
	help := ""
	if takesConfig {
		help = `[ "$1" = --help ] && { echo "  --config=<filename>"; exit 0; }
for a; do case "$a" in --config=*) f=${a#--config=}; echo "file $f: $(cat "$f")" ;; esac; done
`
	}
	write("mongosh", "exit "+exit)
	write("mongodump", help+`echo "mongodump $*"`)
	write("mongorestore", help+`echo "mongorestore $*"`)
	cmd := exec.Command("sh", "-c", script, "sh", "mydb", "admin")
	cmd.Env = []string{"PATH=" + dir + ":/usr/bin:/bin", "MONGO_PW=" + pw, "TMPDIR=" + dir}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("script failed: %v\n%s", err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestMongoDump_replicaSetCarriesTheOplog(t *testing.T) {
	got := runMongoScript(t, mongoShell("mongodump --archive", true), true)
	if !strings.Contains(got, "--archive --oplog") || strings.Contains(got, "--db") {
		t.Errorf("a replica set dumps everything with its oplog, got %q", got)
	}
}

func TestMongoDump_standaloneKeepsThePerDatabaseDump(t *testing.T) {
	got := runMongoScript(t, mongoShell("mongodump --archive", true), false)
	if strings.Contains(got, "--oplog") || !strings.Contains(got, "--db=mydb") {
		t.Errorf("a standalone cannot dump an oplog, got %q", got)
	}
}

// mongorestore refuses --oplogReplay next to --nsExclude: the data and the oplog go back one after the other.
func TestMongoRestore_sparesTheUsersAndReplaysTheOplogApart(t *testing.T) {
	got := runMongoScript(t, mongoShell(mongoRestoreTool, true), true)
	for _, want := range []string{"--nsExclude=admin.*", "--drop"} {
		if !strings.Contains(got, want) {
			t.Errorf("restore missing %s: %q", want, got)
		}
	}
	if strings.Contains(got, "--oplogReplay") {
		t.Errorf("mongorestore refuses this: %q", got)
	}
	replay := runMongoScript(t, mongoShell(mongoReplayTool, true), true)
	if !strings.Contains(replay, "--oplogReplay") || strings.Contains(replay, "--nsExclude") || strings.Contains(replay, "--drop") {
		t.Errorf("replay = %q", replay)
	}
	if strings.Contains(got, "--db") {
		t.Errorf("a full archive restores without --db: %q", got)
	}
}

// Every user of the server can read a process's argv: a tool that takes a config file gets the password there.
func TestMongoTools_thePasswordStaysOffArgv(t *testing.T) {
	for _, tool := range []string{"mongodump --archive", mongoRestoreTool, mongoReplayTool} {
		got := runMongoTools(t, mongoShell(tool, true), false, true, "it's s3cret")
		file, argv, _ := strings.Cut(got, "\n")
		if strings.Contains(argv, "s3cret") || !strings.Contains(argv, "--config=") {
			t.Errorf("%s: the password must go through --config, got argv %q", tool, argv)
		}
		path, content, _ := strings.Cut(strings.TrimPrefix(file, "file "), ": ")
		if content != `password: 'it''s s3cret'` {
			t.Errorf("%s: config file holds %q", tool, content)
		}
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("%s: the config file %s outlived the tool", tool, path)
		}
	}
}

func bsonDoc(fields ...string) []byte {
	body := strings.Join(fields, "") + "\x00"
	return append(binary.LittleEndian.AppendUint32(nil, uint32(len(body)+4)), body...)
}

func bsonString(name, value string) string {
	return "\x02" + name + "\x00" + string(binary.LittleEndian.AppendUint32(nil, uint32(len(value)+1))) + value + "\x00"
}

func TestCopyMongoOplog_takesTheOplogAlone(t *testing.T) {
	end := []byte{0xff, 0xff, 0xff, 0xff}
	header := func(db, coll string) []byte { return bsonDoc(bsonString("db", db), bsonString("collection", coll)) }
	insert, users, row := bsonDoc(bsonString("ns", "app.t")), bsonDoc(bsonString("ns", "admin.system.users")), bsonDoc(bsonString("k", "v"))
	archive := bytes.Join([][]byte{
		mongoArchiveMagic, header("app", "t"), header("", "oplog"), end,
		header("app", "t"), row, end,
		header("", "oplog"), insert, end,
		header("app", "oplog"), row, end,
		header("", "oplog"), users, insert, end,
	}, nil)
	var out bytes.Buffer
	if err := copyMongoOplog(bytes.NewReader(archive), &out); err != nil {
		t.Fatal(err)
	}
	if want := append(slices.Clone(insert), insert...); !bytes.Equal(out.Bytes(), want) {
		t.Errorf("oplog = %q, want %q", out.Bytes(), want)
	}
	if err := copyMongoOplog(bytes.NewReader(archive[:len(archive)-9]), io.Discard); err == nil {
		t.Error("a cut archive must be refused")
	}
}
