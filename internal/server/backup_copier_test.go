package server

import (
	"context"
	"strconv"
	"strings"
	"testing"
)

// The copier slept for one step's timeout, so a backup longer than that lost it, and every step after with it.
func TestStartCopier_outlivesAStepOfTheBackup(t *testing.T) {
	calls := dockerOnPath(t, "echo copier-id")
	c := startCopier(context.Background(), []string{"data"}, "")
	if c == nil {
		t.Fatal("no copier started")
	}
	for _, call := range calls() {
		if !strings.Contains(call, copierLabel) {
			continue
		}
		f := strings.Fields(call)
		secs, err := strconv.Atoi(f[len(f)-1])
		if err != nil || f[len(f)-2] != "sleep" {
			t.Fatalf("the copier does not sleep: %q", call)
		}
		if secs <= int(backupStepTimeout.Seconds()) {
			t.Fatalf("the copier lives %d s, no longer than one step of the backup", secs)
		}
		return
	}
	t.Fatalf("no copier run among %q", calls())
}
