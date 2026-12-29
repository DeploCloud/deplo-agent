package server

import (
	"archive/tar"
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// A restore gives a volume back as it was backed up: its links, and the folder's own owner.
func TestUnpackProjectArchive_keepsLinksAndTheVolumesOwnFolder(t *testing.T) {
	out := filepath.Join(t.TempDir(), "extracted.tar")
	fakeDockerCat(t, `case "$*" in *"tar -C /v -xf -"*) cat >`+out+`; exit;; esac`+"\n")

	var archive bytes.Buffer
	tw := tar.NewWriter(&archive)
	write := func(h tar.Header, body string) {
		t.Helper()
		h.Size = int64(len(body))
		if err := tw.WriteHeader(&h); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	write(tar.Header{Name: "volumes/data/", Typeflag: tar.TypeDir, Mode: 0o700, Uid: 999, Gid: 999}, "")
	write(tar.Header{Name: "volumes/data/a", Typeflag: tar.TypeReg, Mode: 0o600}, "hello")
	write(tar.Header{Name: "volumes/data/b", Typeflag: tar.TypeLink, Linkname: "./a"}, "")
	write(tar.Header{Name: "volumes/data/live/cert", Typeflag: tar.TypeSymlink, Linkname: "../a"}, "")
	write(tar.Header{Name: "volumes/data/current", Typeflag: tar.TypeSymlink, Linkname: "/data/releases/3"}, "")
	write(tar.Header{Name: "volumes/data/out", Typeflag: tar.TypeLink, Linkname: "/etc/passwd"}, "")
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}

	var warned []string
	e := &rsEmitter{send: func(ev *pb.RestoreEvent) error {
		if l := ev.GetLog(); l.GetLevel() == "warn" {
			warned = append(warned, l.GetText())
		}
		return nil
	}}
	s := &Service{stackDir: t.TempDir()}
	if _, err := s.unpackProjectArchive(context.Background(), "app", []string{"data"}, &archive, e); err != nil {
		t.Fatal(err)
	}

	f, err := os.Open(out)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	got := map[string]*tar.Header{}
	for tr := tar.NewReader(f); ; {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		got[h.Name] = h
	}
	if h := got["./"]; h == nil || h.Uid != 999 || h.Mode != 0o700 {
		t.Errorf("the volume's own folder came back as %+v", h)
	}
	if h := got["b"]; h == nil || h.Typeflag != tar.TypeLink || h.Linkname != "./a" {
		t.Errorf("the hard link came back as %+v", h)
	}
	if h := got["live/cert"]; h == nil || h.Linkname != "../a" {
		t.Errorf("the symlink came back as %+v", h)
	}
	if h := got["current"]; h == nil || h.Linkname != "/data/releases/3" {
		t.Errorf("a symlink by its path in the container came back as %+v", h)
	}
	if got["out"] != nil || len(warned) != 1 || !strings.Contains(warned[0], "out") {
		t.Errorf("a hard link out of the volume: %+v, warned %q", got["out"], warned)
	}
}
