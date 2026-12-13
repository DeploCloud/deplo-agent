package server

import (
	"os"
	"path/filepath"
	"strings"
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

// The env-file sits in a folder the app's containers write: whatever they left at .env is replaced, never opened.
func TestWriteComposeEnv_replacesWhatAContainerLeftAtTheEnvFile(t *testing.T) {
	outside := filepath.Join(t.TempDir(), "host.env")
	if err := os.WriteFile(outside, []byte("HOST=1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	plant := map[string]func(string) error{
		"fifo":    func(p string) error { return unix.Mkfifo(p, 0o644) },
		"symlink": func(p string) error { return os.Symlink(outside, p) },
		"device":  func(p string) error { return unix.Mknod(p, unix.S_IFCHR|0o666, int(unix.Mkdev(1, 3))) },
	}
	for name, mk := range plant {
		t.Run(name, func(t *testing.T) {
			s := &Service{stackDir: t.TempDir()}
			dir := filepath.Join(s.stackDir, "files", "app")
			if err := os.MkdirAll(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := mk(filepath.Join(dir, ".env")); err != nil {
				t.Skipf("cannot plant a %s here: %v", name, err)
			}
			var envFile string
			within(t, "writeComposeEnv", func() {
				var err error
				if envFile, _, err = s.writeComposeEnv("app", map[string]string{"A": "1"}); err != nil {
					t.Error(err)
				}
			})
			fi, err := os.Lstat(envFile)
			if err != nil || !fi.Mode().IsRegular() || fi.Mode().Perm() != 0o600 {
				t.Fatalf(".env is %v (err %v), want a 0600 regular file", fi.Mode(), err)
			}
			if body, _ := os.ReadFile(envFile); !strings.Contains(string(body), `A="1"`) {
				t.Fatalf(".env holds %q", body)
			}
		})
	}
	if body, _ := os.ReadFile(outside); string(body) != "HOST=1\n" {
		t.Fatalf("the link's target was written: %q", body)
	}
}

// A build never reads a FIFO a container left where its Dockerfile goes.
func TestCheckStackBinds_aFIFOIsNotBuilt(t *testing.T) {
	const slug = "deplo-agent-test-binds"
	s, root := newFilesService(t, slug)
	if err := unix.Mkfifo(filepath.Join(root, "Dockerfile"), 0o644); err != nil {
		t.Fatal(err)
	}
	within(t, "checkStackBinds", func() {
		err := s.checkStackBinds(slug, "services:\n  web:\n    image: x\n    build: .\n", nil)
		if err == nil || !strings.Contains(err.Error(), "is not built") {
			t.Errorf("want a refusal, got %v", err)
		}
	})
}

// A FIFO swapped into the working copy after the Lstat must not hang the comparison.
func TestSameContent_aFIFOIsNotOpened(t *testing.T) {
	dir := t.TempDir()
	if err := unix.Mkfifo(filepath.Join(dir, "pipe"), 0o644); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	within(t, "sameContent", func() {
		if sameContent(root, "pipe", strings.NewReader("")) {
			t.Error("a FIFO compared equal to an empty file")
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
