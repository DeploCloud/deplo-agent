package server

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// The swap a developer-mode build borrows when the host's memory falls short; removed once it ends.
const buildSwapName = "deplo-build.swap"

var procSwaps = "/proc/swaps"

func addBuildSwap(dir string, size int64) (string, error) {
	size = (size + 1<<20 - 1) &^ (1<<20 - 1)
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return "", err
	}
	// Room for the swap, and a little for the build that fills the disk beside it.
	if free := int64(st.Bavail) * int64(st.Bsize); free < size+1<<30 {
		return "", fmt.Errorf("%s has %s of free disk", dir, gib(free))
	}
	path := filepath.Join(dir, buildSwapName)
	removeBuildSwap(path)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return "", err
	}
	err = unix.Fallocate(int(f.Fd()), 0, 0, size)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = runSwapTool("mkswap", path)
	}
	if err == nil {
		err = runSwapTool("swapon", path)
	}
	if err != nil {
		_ = os.Remove(path)
		return "", err
	}
	return path, nil
}

// removeBuildSwap gives the swap back; a file the kernel still swaps to stays, or nothing could turn it off later.
func removeBuildSwap(path string) {
	if path == "" {
		return
	}
	if _, err := os.Stat(path); err != nil {
		return
	}
	if swapActive(path) {
		if err := runSwapTool("swapoff", path); err != nil {
			log.Printf("deplo-agent: could not remove the build's swap %s: %v", path, err)
			return
		}
	}
	_ = os.Remove(path)
}

func swapActive(path string) bool {
	b, err := os.ReadFile(procSwaps)
	if err != nil {
		return true
	}
	for _, l := range strings.Split(string(b), "\n")[1:] {
		if f := strings.Fields(l); len(f) > 0 && f[0] == path {
			return true
		}
	}
	return false
}

func runSwapTool(name, path string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if out, err := exec.CommandContext(ctx, name, path).CombinedOutput(); err != nil {
		return fmt.Errorf("%s: %v %s", name, err, strings.TrimSpace(string(out)))
	}
	return nil
}
