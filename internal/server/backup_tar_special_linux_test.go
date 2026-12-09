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
)

func TestExtractToDir_aFIFOIsNotWritten(t *testing.T) {
	root := t.TempDir()
	if err := unix.Mkfifo(filepath.Join(root, "pipe"), 0o644); err != nil {
		t.Fatal(err)
	}
	within(t, "extractToDir", func() {
		hdr := &tar.Header{Name: "pipe", Typeflag: tar.TypeReg, Size: 1, Mode: 0o644}
		if err := extractToDir(root, "pipe", hdr, strings.NewReader("x")); err == nil {
			t.Error("a restore into a FIFO must fail")
		}
	})
}

// A file the app keeps writing (and rotating) during a backup is archived at the size it had when opened.
func TestAddDirToTar_aChangingFileKeepsTheArchiveWhole(t *testing.T) {
	root := t.TempDir()
	p := filepath.Join(root, "app.log")
	mustWrite(t, p, strings.Repeat("x", 1<<20))
	var stop atomic.Bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		f, err := os.OpenFile(p, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			return
		}
		defer f.Close()
		chunk := bytes.Repeat([]byte("y"), 4096)
		for !stop.Load() {
			_, _ = f.Write(chunk)
			if fi, err := f.Stat(); err == nil && fi.Size() > 4<<20 {
				_ = f.Truncate(1 << 20)
			}
		}
	}()
	t.Cleanup(func() { stop.Store(true); <-done })
	for end := time.Now().Add(time.Second); time.Now().Before(end); {
		var buf bytes.Buffer
		tw := tar.NewWriter(&buf)
		if err := addDirToTar(tw, root, "files"); err != nil {
			t.Fatalf("a changing file broke the archive: %v", err)
		}
		if err := tw.Close(); err != nil {
			t.Fatal(err)
		}
		tr := tar.NewReader(&buf)
		for {
			if _, err := tr.Next(); err == io.EOF {
				break
			} else if err != nil {
				t.Fatal(err)
			}
		}
	}
}
