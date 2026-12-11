package server

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// A link an app's container planted in its files must not hand a copy another app's files.
func TestValidateHostPath_staysInTheAppsOwnFiles(t *testing.T) {
	stackDir := t.TempDir()
	svc := &Service{stackDir: stackDir}
	files := filepath.Join(stackDir, "files")
	mustWrite(t, filepath.Join(files, "shop", "secret.txt"), "theirs")
	mustWrite(t, filepath.Join(files, "web", "data", "a.txt"), "mine")
	for name, target := range map[string]string{"other": filepath.Join(files, "shop"), "own": "data"} {
		if err := os.Symlink(target, filepath.Join(files, "web", name)); err != nil {
			t.Fatal(err)
		}
	}
	for _, good := range []string{"web", "web/data", "web/own", "web/new/dir"} {
		if _, err := svc.validateHostPath(filepath.Join(files, good)); err != nil {
			t.Errorf("%s must be copyable: %v", good, err)
		}
	}
	for _, bad := range []string{"web/other", "web/other/secret.txt", "Not_A_Slug/x"} {
		if _, err := svc.validateHostPath(filepath.Join(files, bad)); err == nil {
			t.Errorf("%s must be refused", bad)
		}
	}
	if _, err := svc.validateHostPath(filepath.Join(t.TempDir(), "my..data")); err != nil {
		t.Errorf("a name holding two dots is no climb: %v", err)
	}
}

// Inside an app's files the helper binds their root and walks in: a link resolves in the helper, not on the host.
func TestHostPathCopy_bindsTheAppsFilesRoot(t *testing.T) {
	argv := dockerOnPath(t, "cat >/dev/null")
	svc := New(t.TempDir(), t.TempDir(), "/", "")
	root := svc.filesRoot("web")
	mustWrite(t, filepath.Join(root, "data", "a.txt"), "x")

	if err := svc.ExportHostPath(&pb.ExportHostPathRequest{Path: filepath.Join(root, "data")}, &fakeExportStream{}); err != nil {
		t.Fatalf("export: %v", err)
	}
	if err := svc.ExportHostPath(&pb.ExportHostPathRequest{Path: filepath.Join(root, "data", "a.txt"), AllowFile: true}, &fakeExportStream{}); err != nil {
		t.Fatalf("export a file: %v", err)
	}
	im := &fakeHostPathImportStream{in: []*pb.HostPathChunk{
		{Frame: &pb.HostPathChunk_Header_{Header: &pb.HostPathChunk_Header{Path: filepath.Join(root, "up")}}},
		{Frame: &pb.HostPathChunk_Data{Data: gzTar(t, "./f.txt", "hi")}},
	}}
	if err := svc.ImportHostPath(im); err != nil || !im.result.GetOk() {
		t.Fatalf("import: %v %+v", err, im.result)
	}
	got := strings.Join(argv(), "\n")
	for _, want := range []string{
		"-v " + root + ":/v:ro", "tar -C /v/data -cf - .", "tar -C /v/data -cf - a.txt",
		"-v " + root + ":/v ", "tar -C /v/up -xf -",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("want %q among:\n%s", want, got)
		}
	}
}

// The wipe and the file swap of an import go through an os.Root: a folder swapped for a link leads nowhere.
func TestImportPlace_aSwappedLinkNeverLeadsOut(t *testing.T) {
	svc := New(t.TempDir(), t.TempDir(), "/", "")
	root := svc.filesRoot("web")
	outside := t.TempDir()
	mustWrite(t, filepath.Join(outside, "keep.txt"), "host")

	p, err := svc.importPlace(filepath.Join(root, "data"), false)
	if err != nil {
		t.Fatal(err)
	}
	defer p.close()
	if err := os.Remove(filepath.Join(root, "data")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "data")); err != nil {
		t.Fatal(err)
	}
	_ = p.wipe()

	f, err := svc.importPlace(filepath.Join(root, "conf", "app.yml"), true)
	if err != nil {
		t.Fatal(err)
	}
	defer f.close()
	mustWrite(t, filepath.Join(root, f.staging, "app.yml"), "new")
	if err := os.RemoveAll(filepath.Join(root, "conf")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "conf")); err != nil {
		t.Fatal(err)
	}
	_ = f.move()

	if b, err := os.ReadFile(filepath.Join(outside, "keep.txt")); err != nil || string(b) != "host" {
		t.Fatalf("an import reached out of the app's files: %q %v", b, err)
	}
	if _, err := os.Stat(filepath.Join(outside, "app.yml")); err == nil {
		t.Fatal("an import wrote out of the app's files")
	}
}

func gzTar(t *testing.T, name, body string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	if err := addBytesToTar(tw, name, []byte(body)); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}
