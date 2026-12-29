package server

import (
	"archive/tar"
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"
)

// Let's Encrypt's live/ is nothing but links: a files folder that lost them does not start.
func TestFilesArchive_keepsTheLinksThatStayInside(t *testing.T) {
	from, to := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(from, "v2.pem"), []byte("cert"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, target := range map[string]string{"live.pem": "v2.pem", "out": "../../etc/passwd", "root": "/etc/passwd"} {
		if err := os.Symlink(target, filepath.Join(from, name)); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := addDirToTar(tw, from, "files"); err != nil {
		t.Fatal(err)
	}
	_ = tw.Close()
	tr := tar.NewReader(&buf)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := extractToDir(to, h.Name[len("files/"):], h, tr); err != nil {
			t.Fatal(err)
		}
	}
	if b, _ := os.ReadFile(filepath.Join(to, "live.pem")); string(b) != "cert" {
		t.Errorf("the link did not come back: %q", b)
	}
	for _, name := range []string{"out", "root"} {
		if _, err := os.Lstat(filepath.Join(to, name)); err == nil {
			t.Errorf("%s leads out of the folder and was put back", name)
		}
	}
}
