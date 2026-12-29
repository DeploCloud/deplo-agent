package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// A redis restore that fails before anything is flushed must leave redis saving as it did.
func TestRestoreRedis_aFailureBeforeTheFlushTurnsSavingBackOn(t *testing.T) {
	argv := dockerOnPath(t, `case "$*" in
*"CONFIG GET save"*) printf 'save\n900 1\n' ;;
*"CONFIG GET appendonly"*) printf 'appendonly\nyes\n' ;;
*"CONFIG GET"*) printf 'dir\n/data\n' ;;
*"CONFIG SET appendonly no"*) echo refused >&2; exit 1 ;;
esac
exit 0`)
	s := New(t.TempDir(), t.TempDir(), "/", "")
	var gz bytes.Buffer
	w := gzip.NewWriter(&gz)
	_, _ = w.Write([]byte("REDIS0011"))
	_ = w.Close()
	e, result := collectRestore()
	s.restoreDatabase(context.Background(), &pb.DatabaseDescriptor{Container: "deplo-agent-test-redis", DbType: "redis"},
		&artifactSource{stream: &gz}, e)
	if r := result(); r == nil || r.GetOk() {
		t.Fatalf("want the restore to fail, got %+v", r)
	}
	got := strings.Join(argv(), "\n")
	if strings.Contains(got, "FLUSHALL") {
		t.Fatalf("nothing is flushed once a step before it failed: %q", got)
	}
	if !strings.Contains(got, "CONFIG SET save 900 1") || !strings.Contains(got, "CONFIG SET appendonly yes") {
		t.Fatalf("saving must be turned back on as it was: %q", got)
	}
}

// Unread, the save rules could not be put back: redis would be left never saving again.
func TestRestoreRedis_stopsWhenTheSaveRulesCannotBeRead(t *testing.T) {
	argv := dockerOnPath(t, `case "$*" in
*"CONFIG GET save"*) echo unreachable >&2; exit 1 ;;
*"CONFIG GET"*) printf 'dir\n/data\n' ;;
esac
exit 0`)
	s := New(t.TempDir(), t.TempDir(), "/", "")
	e, result := collectRestore()
	s.restoreDatabase(context.Background(), &pb.DatabaseDescriptor{Container: "deplo-agent-test-redis", DbType: "redis"},
		&artifactSource{stream: strings.NewReader("")}, e)
	if r := result(); r == nil || r.GetOk() {
		t.Fatalf("want the restore to fail, got %+v", r)
	}
	if got := strings.Join(argv(), "\n"); strings.Contains(got, "CONFIG SET") {
		t.Fatalf("nothing is changed: %q", got)
	}
}

// A redis that is reading a large snapshot in is back: only one that never answers is reported lost.
func TestWaitRedisReady_waitsWhileItLoads(t *testing.T) {
	n := filepath.Join(t.TempDir(), "n")
	dockerOnPath(t, `n=$(cat `+n+` 2>/dev/null || echo 0); echo $((n+1)) >`+n+`
[ "$n" -ge 2 ] && { echo PONG; exit 0; }
echo "LOADING Redis is loading the dataset in memory"; exit 1`)
	if !waitRedisReady(t.Context(), "deplo-agent-test-redis", "", 3*time.Second) {
		t.Fatal("gave up on a redis that was still loading")
	}
	dockerOnPath(t, `exit 1`)
	if waitRedisReady(t.Context(), "deplo-agent-test-redis", "", time.Second) {
		t.Fatal("a redis that never answers is not back")
	}
}

// A dump restored into a database of another name landed under the old one and said success, and what was made after
// the backup stayed.
func TestRetargetMysqlDump(t *testing.T) {
	long := "INSERT INTO `t` VALUES ('" + strings.Repeat("a", 64<<10)
	long = long[:64<<10] + "USE `old`;')" // where the reader's buffer ends, not a line
	dump := func(db string) string {
		return "-- Current Database: `old`\n\nCREATE DATABASE /*!32312 IF NOT EXISTS*/ " + db + " /*!40100 DEFAULT CHARACTER SET latin1 */;\n\nUSE " + db + ";\n" +
			"INSERT INTO `t` VALUES ('x\\nUSE `old`;');\n" + long + "\nALTER DATABASE " + db + " CHARACTER SET utf8mb4;\nUSE `other`;\n"
	}
	for target, quoted := range map[string]string{"new": "`new`", "old": "`old`", "we`ird": "`we``ird`"} {
		r, stop := retargetMysqlDump(strings.NewReader(dump("`old`")), target)
		got, err := io.ReadAll(r)
		stop()
		want := strings.Replace(dump(quoted), "CREATE DATABASE", "DROP DATABASE IF EXISTS "+quoted+";\nCREATE DATABASE", 1)
		if err != nil || string(got) != want {
			t.Errorf("%s: %v\n%.400s\nwant\n%.400s", target, err, got, want)
		}
	}
	r, stop := retargetMysqlDump(io.MultiReader(strings.NewReader("USE `a`;\n"), iotest.ErrReader(errors.New("cut"))), "b")
	defer stop()
	if got, err := io.ReadAll(r); err == nil || string(got) != "USE `a`;\n" {
		t.Errorf("a dump that breaks off must fail: %q (%v)", got, err)
	}
}

// The whole restore is one transaction: what was made after the backup goes in it, and a dump that breaks off undoes it.
func TestPostgresRestore_replacesTheDatabaseInOneTransaction(t *testing.T) {
	run := func(end string) string {
		dir := t.TempDir()
		for name, body := range map[string]string{
			"psql":       "cat >" + dir + "/sql\necho \"$*\" >" + dir + "/args",
			"pg_restore": "cat >/dev/null\necho \"$*\" >" + dir + "/restore\necho 'CREATE TABLE t ();'\n" + end,
		} {
			if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		cmd := exec.Command("sh", "-c", pgRestoreScript, "sh", "admin", "app db", pgCreateRole("reader"))
		cmd.Env = []string{"PATH=" + dir + ":/usr/bin:/bin"}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("script: %v\n%s", err, out)
		}
		for file, want := range map[string]string{"args": "ON_ERROR_STOP=1 -U admin -d app db", "restore": "--clean --if-exists --single-transaction"} {
			if b, _ := os.ReadFile(filepath.Join(dir, file)); !strings.Contains(string(b), want) {
				t.Errorf("%s = %q, want %q", file, b, want)
			}
		}
		b, _ := os.ReadFile(filepath.Join(dir, "sql"))
		return string(b)
	}
	got := run("echo 'COMMIT;'")
	begin, drop, dump := strings.Index(got, "\nBEGIN;\n"), strings.Index(got, "DROP TYPE IF EXISTS"), strings.Index(got, "CREATE TABLE t")
	role := strings.Index(got, "CREATE ROLE %I")
	if begin < 0 || drop < begin || role < drop || dump < role || !strings.HasSuffix(got, "COMMIT;\n") || strings.Contains(got, "RAISE") {
		t.Errorf("order of the transaction:\n%s", got)
	}
	if got := run("exit 1"); strings.Contains(got, "COMMIT;") || !strings.HasSuffix(got, "END$$;\n") || !strings.Contains(got, "\n\\.\nDO $$BEGIN RAISE EXCEPTION") {
		t.Errorf("a dump that breaks off must fail the transaction:\n%s", got)
	}
}

// A restore outlives its call: a second one, or a scheduled backup, met it halfway.
func TestHoldDatabase_aRestoreRunsAlone(t *testing.T) {
	s := &Service{}
	hold := func(restore bool) (func(), string) {
		release, err := s.holdDatabase("db", restore)
		if err != nil {
			return nil, err.Error()
		}
		return release, ""
	}
	first, _ := hold(false)
	second, msg := hold(false)
	if msg != "" {
		t.Fatalf("two backups at once: %s", msg)
	}
	if _, msg := hold(true); !strings.Contains(msg, "a backup of this database is still running") {
		t.Errorf("a restore over a backup: %q", msg)
	}
	first()
	second()
	restore, msg := hold(true)
	if msg != "" {
		t.Fatalf("a restore alone: %s", msg)
	}
	for _, again := range []bool{true, false} {
		if _, msg := hold(again); !strings.Contains(msg, "a restore of this database is still running") {
			t.Errorf("over a restore: %q", msg)
		}
	}
	if release, err := s.holdDatabase("another", true); err != nil {
		t.Errorf("another database waits: %v", err)
	} else {
		release()
	}
	restore()
	if release, msg := hold(false); msg != "" || len(s.dbBusy) != 1 {
		t.Errorf("after the restore: %q %v", msg, s.dbBusy)
	} else {
		release()
	}
}

// Every statement of a ClickHouse dump names its database: under another one it came back beside it.
func TestRestoreClickhouse_refusesABackupOfAnotherDatabase(t *testing.T) {
	argv := dockerOnPath(t, "cat >/dev/null")
	dump := gzipped(t, []byte(chDumpHeader+"\"app\"\nDROP TABLE IF EXISTS `app`.`e`;\n"))
	for db, ok := range map[string]bool{"app": true, "shop": false} {
		e, result := collectRestore()
		New(t.TempDir(), t.TempDir(), "/", "").restoreDatabase(t.Context(),
			&pb.DatabaseDescriptor{Container: "ch-" + db, DbType: "clickhouse", DbName: db}, spooledSource(t, dump), e)
		if r := result(); r == nil || r.GetOk() != ok {
			t.Errorf("into %s: %+v", db, r)
		}
	}
	if got := strings.Join(argv(), "\n"); strings.Contains(got, "ch-shop") {
		t.Errorf("something ran before the refusal: %s", got)
	}
}

// Nothing vouches for an artifact with no digest: a cut one emptied the database before it was found out.
func TestRestoreArtifact_aCutDatabaseBackupChangesNothing(t *testing.T) {
	argv := dockerOnPath(t, "cat >/dev/null")
	s, _ := newStoreService(t)
	whole := gzipped(t, []byte(strings.Repeat("CREATE TABLE t ();", 9000)))
	e, result := collectRestore()
	s.restoreArtifact(t.Context(), pb.BackupKind_BACKUP_KIND_DATABASE, &pb.DatabaseDescriptor{Container: "m", DbType: "mysql", DbName: "app"}, nil,
		&artifactSource{stream: bytes.NewReader(whole[:len(whole)/2])}, e)
	if r := result(); r == nil || r.GetOk() || !strings.Contains(r.GetError(), "nothing was changed") {
		t.Fatalf("result %+v", r)
	}
	if got := strings.Join(argv(), "\n"); got != "" {
		t.Fatalf("docker ran before the backup was read whole: %s", got)
	}
}

func gzipped(t *testing.T, b []byte) []byte {
	t.Helper()
	var gz bytes.Buffer
	w := gzip.NewWriter(&gz)
	_, _ = w.Write(b)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return gz.Bytes()
}
