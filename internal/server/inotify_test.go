package server

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRaiseInotifyLimit(t *testing.T) {
	was := []string{inotifyInstances, sysctlDir}
	t.Cleanup(func() { inotifyInstances, sysctlDir = was[0], was[1] })
	sysctlDir = t.TempDir()
	inotifyInstances = filepath.Join(t.TempDir(), "max_user_instances")
	read := func(p string) string { b, _ := os.ReadFile(p); return string(b) }

	mustWrite(t, inotifyInstances, "128\n")
	RaiseInotifyLimit()
	if got := read(inotifyInstances); got != "8192" {
		t.Fatalf("limit %q", got)
	}
	if got := read(filepath.Join(sysctlDir, inotifyConf)); got != "fs.inotify.max_user_instances = 8192\n" {
		t.Fatalf("kept for boot: %q", got)
	}

	sysctlDir = t.TempDir()
	mustWrite(t, inotifyInstances, "65536\n")
	RaiseInotifyLimit()
	if files, _ := os.ReadDir(sysctlDir); read(inotifyInstances) != "65536\n" || len(files) != 0 {
		t.Fatal("a higher limit was touched")
	}
}
