package server

import (
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// within fails the test when fn has not returned in a few seconds: a FIFO open would hang forever.
func within(t *testing.T, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); fn() }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s hung on a FIFO", what)
	}
}

func TestFiles_aFIFOIsNeitherReadNorWritten(t *testing.T) {
	s, root := newFilesService(t, "app")
	if err := unix.Mkfifo(filepath.Join(root, "pipe"), 0o644); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	within(t, "ReadFile", func() {
		if _, err := s.ReadFile(ctx, &pb.ReadFileRequest{Slug: "app", Path: "pipe"}); err == nil {
			t.Error("ReadFile of a FIFO must fail")
		}
	})
	within(t, "WriteFile", func() {
		if _, err := s.WriteFile(ctx, &pb.WriteFileRequest{Slug: "app", Path: "pipe", Content: "x"}); err == nil {
			t.Error("WriteFile into a FIFO must fail")
		}
	})
}

// A device node a container made (it holds CAP_MKNOD) must not let the agent write the host's disk.
func TestFiles_aDeviceNodeIsNotWritten(t *testing.T) {
	s, root := newFilesService(t, "app")
	if err := unix.Mknod(filepath.Join(root, "dev"), unix.S_IFCHR|0o666, int(unix.Mkdev(1, 3))); err != nil {
		t.Skipf("mknod needs root: %v", err)
	}
	if _, err := s.WriteFile(t.Context(), &pb.WriteFileRequest{Slug: "app", Path: "dev", Content: "x"}); err == nil {
		t.Fatal("WriteFile into a device node must fail")
	}
}
