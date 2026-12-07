package server

import (
	"archive/tar"
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// swapInLoop keeps swapping root/d between a real folder and a link out of root, the way a
// container racing the agent would (AGT-03). It returns the folder the link points at.
func swapInLoop(t *testing.T, root string) string {
	t.Helper()
	outside := t.TempDir()
	mustWrite(t, filepath.Join(outside, "a.txt"), "SECRET")
	link, d := filepath.Join(root, "link"), filepath.Join(root, "d")
	mustWrite(t, filepath.Join(d, "a.txt"), "in")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	var stop atomic.Bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		for !stop.Load() {
			_ = unix.Renameat2(unix.AT_FDCWD, link, unix.AT_FDCWD, d, unix.RENAME_EXCHANGE)
		}
	}()
	t.Cleanup(func() { stop.Store(true); <-done })
	return outside
}

func TestFiles_aSwappedLinkNeverLeadsOut(t *testing.T) {
	s, root := newFilesService(t, "app")
	outside := swapInLoop(t, root)
	ctx := t.Context()
	for end := time.Now().Add(time.Second); time.Now().Before(end); {
		if res, err := s.ReadFile(ctx, &pb.ReadFileRequest{Slug: "app", Path: "d/a.txt"}); err == nil && res.GetText() == "SECRET" {
			t.Fatal("ReadFile followed a swapped link out of the files dir")
		}
		_, _ = s.WriteFile(ctx, &pb.WriteFileRequest{Slug: "app", Path: "d/b.txt", Content: "x"})
		if res, err := s.ListFiles(ctx, &pb.ListFilesRequest{Slug: "app", Path: "d"}); err == nil {
			for _, e := range res.GetEntries() {
				if e.GetName() == "a.txt" && e.GetSize() == int64(len("SECRET")) {
					t.Fatal("ListFiles described a file out of the files dir")
				}
			}
		}
	}
	if _, err := os.Stat(filepath.Join(outside, "b.txt")); err == nil {
		t.Fatal("WriteFile wrote through a swapped link out of the files dir")
	}
}

func TestAddDirToTar_aSwappedLinkNeverLeadsOut(t *testing.T) {
	_, root := newFilesService(t, "app")
	swapInLoop(t, root)
	for end := time.Now().Add(time.Second); time.Now().Before(end); {
		var buf bytes.Buffer
		tw := tar.NewWriter(&buf)
		if addDirToTar(tw, root, "files") != nil || tw.Close() != nil {
			continue
		}
		tr := tar.NewReader(&buf)
		for {
			if _, err := tr.Next(); err != nil {
				break
			}
			if b, _ := io.ReadAll(tr); strings.Contains(string(b), "SECRET") {
				t.Fatal("the files backup carried a file from out of the files dir")
			}
		}
	}
}
