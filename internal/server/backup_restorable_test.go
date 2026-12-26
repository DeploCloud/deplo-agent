package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// clickhouse-client prints TSV by default, which escapes the quotes of a DDL; TSVRaw does not.
func TestDumpClickhouse_theSchemaCanBeRunAgain(t *testing.T) {
	dockerOnPath(t, `case "$*" in
*"SELECT name FROM"*) echo events ;;
*create_table_query*"FORMAT TSVRaw"*) echo "CREATE TABLE app.events (at DateTime('UTC')) ENGINE = MergeTree ORDER BY at" ;;
*create_table_query*) echo "CREATE TABLE app.events (at DateTime(\\\\'UTC\\\\')) ENGINE = MergeTree ORDER BY at" ;;
esac`)
	var out bytes.Buffer
	err := New(t.TempDir(), t.TempDir(), "/", "").dumpClickhouse(t.Context(),
		&pb.DatabaseDescriptor{Container: "ch", DbType: "clickhouse", DbName: "app"}, &out)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "DateTime('UTC')") {
		t.Errorf("the dump holds a schema clickhouse refuses:\n%s", out.String())
	}
}

// A standalone's dump has no oplog: nothing is replayed.
func TestRestoreMongo_aStandaloneDumpRestores(t *testing.T) {
	bin := t.TempDir()
	tool := "#!/bin/sh\ncat >/dev/null\ncase \"$*\" in *--oplogReplay*) echo 'Failed: no oplog file to replay; make sure you run mongodump with --oplog' >&2; exit 1 ;; esac\nexit 0\n"
	if err := os.WriteFile(filepath.Join(bin, "mongorestore"), []byte(tool), 0o755); err != nil {
		t.Fatal(err)
	}
	// docker exec -i <container> sh -c <script>: the script runs here, against the fake tool.
	dockerOnPath(t, `while [ "$1" != sh ]; do shift; done; PATH=`+bin+`:$PATH exec "$@"`)
	var gz bytes.Buffer
	w := gzip.NewWriter(&gz)
	_, _ = w.Write(append(mongoArchiveMagic, 0xff, 0xff, 0xff, 0xff))
	_ = w.Close()
	e, result := collectRestore()
	New(t.TempDir(), t.TempDir(), "/", "").restoreDatabase(context.Background(),
		&pb.DatabaseDescriptor{Container: "m", DbType: "mongodb", DbName: "app", User: "admin"},
		spooledSource(t, gz.Bytes()), e)
	if r := result(); r == nil || !r.GetOk() {
		t.Fatalf("result %v, want the restore to finish", r)
	}
}

// The schema of an older dump holds \' for a quote: as it was, the restore dropped the table and failed on it.
func TestReadableClickhouse_mendsAnOlderDump(t *testing.T) {
	const old = "-- Deplo clickhouse backup of database \"app\"\nDROP TABLE IF EXISTS `app`.`e`;\n" +
		"CREATE TABLE IF NOT EXISTS app.e (at DateTime(\\'UTC\\'), re String DEFAULT \\'\\\\\\\\d\\') ENGINE = Log;\n" +
		"INSERT INTO app.e VALUES ('it\\'s');\n"
	for dump, want := range map[string]string{
		old: "-- Deplo clickhouse backup of database \"app\"\nDROP TABLE IF EXISTS `app`.`e`;\n" +
			"CREATE TABLE IF NOT EXISTS app.e (at DateTime('UTC'), re String DEFAULT '\\\\d') ENGINE = Log;\n" +
			"INSERT INTO app.e VALUES ('it\\'s');\n",
		chDumpHeader + "\"app\"\nCREATE TABLE IF NOT EXISTS app.e (x String DEFAULT '\\'');\n": chDumpHeader + "\"app\"\nCREATE TABLE IF NOT EXISTS app.e (x String DEFAULT '\\'');\n",
	} {
		r, stop := readableClickhouse(strings.NewReader(dump))
		got, err := io.ReadAll(r)
		stop()
		if err != nil || string(got) != want {
			t.Errorf("got %v\n%s\nwant\n%s", err, got, want)
		}
	}
}
