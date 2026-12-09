package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"strings"
	"testing"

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
