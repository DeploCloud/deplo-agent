package server

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func fakeDockerCat(t *testing.T, before string) {
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte("#!/bin/sh\n"+before+"cat >/dev/null\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
}

// A backup that stops arriving ends the restore; a slow restore tool that is still working does not.
func TestRestorePipeCutsAStalledBackupOnly(t *testing.T) {
	old := restoreStall
	restoreStall = 200 * time.Millisecond
	t.Cleanup(func() { restoreStall = old })

	fakeDockerCat(t, "")
	stuck, w := io.Pipe()
	defer w.Close()
	start := time.Now()
	_, err := restorePipe(context.Background(), stuck, nil, "exec", "-i", "db", "restore")
	if err == nil || !strings.Contains(err.Error(), "stopped arriving") {
		t.Fatalf("a stalled backup must end the restore, got %v", err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatalf("the stall took %s to end the restore", time.Since(start))
	}

	late, lw := io.Pipe()
	defer lw.Close()
	if _, err := readStart(context.Background(), late, 10); err == nil || !strings.Contains(err.Error(), "stopped arriving") {
		t.Fatalf("a backup that stalls at its start must end the restore, got %v", err)
	}

	fakeDockerCat(t, "sleep 1\n")
	if code, err := restorePipe(context.Background(), strings.NewReader("dump"), nil, "exec", "-i", "db", "restore"); err != nil || code != 0 {
		t.Fatalf("a busy restore tool is no stall: code %d, %v", code, err)
	}
}
