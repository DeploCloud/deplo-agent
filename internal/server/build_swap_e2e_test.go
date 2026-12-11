package server

import (
	"os"
	"path/filepath"
	"testing"
)

// End-to-end (root, real swap): the build's swap file is turned on, then off and gone. It changes
// the host's swap for a moment, so it runs only when asked: DEPLO_AGENT_SWAP_E2E=1.
func TestE2E_BuildSwapComesAndGoes(t *testing.T) {
	if os.Geteuid() != 0 || os.Getenv("DEPLO_AGENT_SWAP_E2E") != "1" {
		t.Skip("needs root and DEPLO_AGENT_SWAP_E2E=1")
	}
	dir, err := os.MkdirTemp("/var/tmp", "deplo-swap-e2e-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path, err := addBuildSwap(dir, 60<<20)
	if err != nil {
		t.Skipf("this filesystem takes no swap file: %v", err)
	}
	if path != filepath.Join(dir, buildSwapName) || !swapActive(path) {
		t.Fatalf("swap %q is not on", path)
	}
	removeBuildSwap(path)
	if swapActive(path) {
		t.Fatal("the swap is still on")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("the swap file is still there: %v", err)
	}
}
