package server

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

// The helper's script runs for real, on a folder standing in for the volume at /v.
func wipeWithFakeDocker(t *testing.T, tools string) (string, error) {
	t.Helper()
	was := missingVolumes
	missingVolumes = func(context.Context, []string) []string { return nil }
	t.Cleanup(func() { missingVolumes = was })
	dir := t.TempDir()
	for _, f := range []string{"a", ".hidden", "..dots", "sub/x"} {
		mustWrite(t, filepath.Join(dir, f), "data")
	}
	dockerOnPath(t, `[ "$1" = run ] || exit 0
for a; do last="$a"; done
PATH=`+tools+`:$PATH sh -c "$(printf '%s' "$last" | sed "s#/v#`+dir+`#g")"`)
	return dir, wipeVolume(t.Context(), "app_data")
}

func TestWipeVolumeEmptiesEverything(t *testing.T) {
	dir, err := wipeWithFakeDocker(t, t.TempDir())
	if err != nil {
		t.Fatalf("wipe: %v", err)
	}
	if left, _ := os.ReadDir(dir); len(left) != 0 {
		t.Fatalf("files stayed: %v", left)
	}
}

func TestWipeVolumeFailsWhenAFileStays(t *testing.T) {
	tools := t.TempDir()
	if err := os.WriteFile(filepath.Join(tools, "rm"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := wipeWithFakeDocker(t, tools); err == nil {
		t.Fatal("a wipe that left files reported success")
	}
}
