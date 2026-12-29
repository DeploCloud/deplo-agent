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

	pb "github.com/DeploCloud/deplo-agent/gen"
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

func mongoArchive(oplog bool, dbs ...string) []byte {
	end := []byte{0xff, 0xff, 0xff, 0xff}
	oplogHeader := bsonDoc(bsonString("db", ""), bsonString("collection", "oplog"))
	b := append(slices.Clone(mongoArchiveMagic), bsonDoc("\x10concurrent_collections\x00\x04\x00\x00\x00")...)
	for _, db := range dbs {
		b = append(b, bsonDoc(bsonString("db", db), bsonString("collection", "t"))...)
	}
	if oplog {
		b = append(b, oplogHeader...)
	}
	b = append(b, end...)
	if oplog {
		b = append(append(append(b, oplogHeader...), bsonDoc(bsonString("ns", "app.t"))...), end...)
	}
	return b
}

func TestReadMongoPrelude_namesTheDatabasesAndGivesTheArchiveBack(t *testing.T) {
	archive := mongoArchive(true, "app", "admin", "app", "shop", "config")
	r, holds, err := readMongoPrelude(bytes.NewReader(archive))
	if err != nil || !holds.oplog || !slices.Equal(holds.databases, []string{"app", "shop"}) {
		t.Fatalf("holds %+v (%v)", holds, err)
	}
	if got, err := io.ReadAll(r); err != nil || !bytes.Equal(got, archive) {
		t.Fatalf("the archive did not come back whole (%v)", err)
	}
	if _, holds, err := readMongoPrelude(bytes.NewReader(mongoArchive(false, "app"))); err != nil || holds.oplog {
		t.Fatalf("a dump of one database: %+v (%v)", holds, err)
	}
	if _, _, err := readMongoPrelude(strings.NewReader("PGDMP not mongo")); err == nil {
		t.Fatal("another file passed for an archive")
	}
}

// What was made after the backup goes with its database, and a copy of another database takes the name of this one.
func TestRestoreMongo_replacesTheRightDatabase(t *testing.T) {
	for _, c := range []struct {
		name             string
		archive          []byte
		uploaded         bool
		dropped, renamed string
		replayed         bool
	}{
		{"in place", mongoArchive(true, "app"), false, `["app"]`, "", true},
		{"one database, by another name", mongoArchive(false, "old"), true, `["app"]`, " old app", false},
		{"a name its app chose, in place", mongoArchive(true, "shop"), false, `["shop"]`, "", true},
		{"a file from another server", mongoArchive(true, "old"), true, `["app"]`, " old app", false},
		{"a file, and its app's name is here", mongoArchive(true, "here"), true, `["here"]`, "", true},
		{"nothing but users", mongoArchive(true), false, "", "", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			argv := dockerOnPath(t, `case "$*" in *listDatabases*) echo '["admin","here"]'; exit 0 ;; *dropDatabase*) exit 0 ;; esac
cat >/dev/null`)
			e, result := collectRestore()
			src := spooledSource(t, gzipped(t, c.archive))
			src.configUntrusted = c.uploaded
			New(t.TempDir(), t.TempDir(), "/", "").restoreDatabase(t.Context(),
				&pb.DatabaseDescriptor{Container: "m", DbType: "mongodb", DbName: "app", User: "admin", Password: "s3cret"}, src, e)
			if r := result(); r == nil || !r.GetOk() {
				t.Fatalf("result %+v", r)
			}
			got := strings.Join(argv(), "\n")
			drop := strings.Index(got, "for (const n of "+c.dropped+")")
			if c.dropped == "" {
				if strings.Contains(got, "dropDatabase") {
					t.Errorf("dropped a database the archive does not hold:\n%s", got)
				}
			} else if drop < 0 || drop > strings.Index(got, "mongorestore --archive") {
				t.Errorf("want %s dropped before the data comes back:\n%s", c.dropped, got)
			}
			if strings.Contains(got, " admin old app") != (c.renamed != "") {
				t.Errorf("renamed %q:\n%s", c.renamed, got)
			}
			if strings.Contains(got, "--oplogReplay") != c.replayed {
				t.Errorf("replayed the changes = %v:\n%s", !c.replayed, got)
			}
			if strings.Contains(got, "s3cret") {
				t.Errorf("the password is on argv:\n%s", got)
			}
		})
	}
}

func TestMongoRestore_renamesTheNamespaces(t *testing.T) {
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "mongorestore"), []byte("#!/bin/sh\necho \"$*\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("sh", "-c", mongoShell(mongoRestoreTool, false), "sh", "", "admin", "old", "app")
	cmd.Env = []string{"PATH=" + bin + ":/usr/bin:/bin"}
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "--nsFrom=old.* --nsTo=app.*") {
		t.Fatalf("%v\n%s", err, out)
	}
	if got := runMongoScript(t, mongoShell(mongoRestoreTool, true), true); strings.Contains(got, "--nsFrom") {
		t.Fatalf("a restore under the same name renames nothing: %q", got)
	}
}
