package server

import (
	"os"
	"os/exec"
	"path/filepath"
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

func TestMongoRestore_replaysTheOplogAndSparesTheUsers(t *testing.T) {
	got := runMongoScript(t, mongoShell("mongorestore --archive --drop", true), true)
	for _, want := range []string{"--oplogReplay", "--nsExclude=admin.*", "--drop"} {
		if !strings.Contains(got, want) {
			t.Errorf("restore missing %s: %q", want, got)
		}
	}
	if strings.Contains(got, "--db") {
		t.Errorf("a full archive restores without --db: %q", got)
	}
}

// Every user of the server can read a process's argv: a tool that takes a config file gets the password there.
func TestMongoTools_thePasswordStaysOffArgv(t *testing.T) {
	for _, tool := range []string{"mongodump --archive", "mongorestore --archive --drop"} {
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
