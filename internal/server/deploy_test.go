package server

import (
	"archive/tar"
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

func (s *Service) runDeploy(ctx context.Context, req *pb.DeployRequest, e *emitter) {
	s.runDeployFrom(ctx, req, "", e)
}

func (s *Service) materializeUpload(tarBytes []byte, slug string) (string, func(), error) {
	return s.materializeUploadFrom(bytes.NewReader(tarBytes), slug)
}

func tarball(t *testing.T, entries []tar.Header, bodies map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, h := range entries {
		hh := h
		if body, ok := bodies[h.Name]; ok {
			hh.Size = int64(len(body))
		}
		if err := tw.WriteHeader(&hh); err != nil {
			t.Fatal(err)
		}
		if body, ok := bodies[h.Name]; ok {
			if _, err := tw.Write([]byte(body)); err != nil {
				t.Fatal(err)
			}
		}
	}
	tw.Close()
	return buf.Bytes()
}

func TestMaterializeUpload_extractsRegularFiles(t *testing.T) {
	s := New(t.TempDir(), t.TempDir(), "/", "")
	data := tarball(t,
		[]tar.Header{
			{Name: "Dockerfile", Typeflag: tar.TypeReg, Mode: 0o644},
			{Name: "src/", Typeflag: tar.TypeDir, Mode: 0o755},
			{Name: "src/app.js", Typeflag: tar.TypeReg, Mode: 0o644},
		},
		map[string]string{
			"Dockerfile": "FROM scratch\n",
			"src/app.js": "console.log(1)\n",
		},
	)
	dir, cleanup, err := s.materializeUpload(data, "demo")
	if err != nil {
		t.Fatalf("materialize: %v", err)
	}
	defer cleanup()

	got, err := os.ReadFile(filepath.Join(dir, "Dockerfile"))
	if err != nil || string(got) != "FROM scratch\n" {
		t.Fatalf("Dockerfile content = %q, err=%v", got, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "src", "app.js")); err != nil {
		t.Fatalf("nested file missing: %v", err)
	}
}

func TestMaterializeUpload_rejectsTraversal(t *testing.T) {
	s := New(t.TempDir(), t.TempDir(), "/", "")
	data := tarball(t,
		[]tar.Header{{Name: "../escape.txt", Typeflag: tar.TypeReg, Mode: 0o644}},
		map[string]string{"../escape.txt": "pwned"},
	)
	dir, cleanup, err := s.materializeUpload(data, "demo")
	if err != nil {
		return
	}
	defer cleanup()
	if _, err := os.Stat(filepath.Join(filepath.Dir(dir), "escape.txt")); err == nil {
		t.Fatal("traversal escaped the build dir")
	}
}

func TestMaterializeUpload_rejectsSymlink(t *testing.T) {
	s := New(t.TempDir(), t.TempDir(), "/", "")
	data := tarball(t,
		[]tar.Header{{Name: "evil", Typeflag: tar.TypeSymlink, Linkname: "/etc/passwd"}},
		nil,
	)
	if _, _, err := s.materializeUpload(data, "demo"); err == nil {
		t.Fatal("expected symlink entry to be rejected")
	}
}

// An uploaded script stays executable in the build, and no upload carries setuid, setgid or sticky onto the host.
func TestMaterializeUpload_keepsEachFilesPermissionBitsOnly(t *testing.T) {
	s := New(t.TempDir(), t.TempDir(), "/", "")
	data := tarball(t,
		[]tar.Header{
			{Name: "run.sh", Typeflag: tar.TypeReg, Mode: 0o755},
			{Name: "secret.env", Typeflag: tar.TypeReg, Mode: 0o600},
			{Name: "su", Typeflag: tar.TypeReg, Mode: 0o4755 | 0o2000 | 0o1000},
		},
		map[string]string{"run.sh": "#!/bin/sh\n", "secret.env": "A=1\n", "su": "x"},
	)
	dir, cleanup, err := s.materializeUpload(data, "demo")
	if err != nil {
		t.Fatalf("materialize: %v", err)
	}
	defer cleanup()
	for name, want := range map[string]os.FileMode{"run.sh": 0o755, "secret.env": 0o600, "su": 0o755} {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if got := info.Mode() & (os.ModePerm | os.ModeSetuid | os.ModeSetgid | os.ModeSticky); got != want {
			t.Errorf("%s: mode %v, want %v", name, got, want)
		}
	}
}

// image_ref reaches the build argv and, with project_id, a --label value: a leading "-" is a flag
// and a newline breaks the value, so a build refuses both before anything runs.
func TestRunDeployRefusesAnUnsafeImageRefOrProjectID(t *testing.T) {
	s := newTestService(t)
	for _, req := range []*pb.DeployRequest{
		{ImageRef: "--network=host"},
		{ImageRef: "deplo/app:1\nRUN touch /pwned"},
		{ImageRef: "nginx:latest"},
		{ImageRef: "deplo/app:1", ProjectId: "prj\nLABEL x=y"},
		{ImageRef: "deplo/app:1", ProjectId: "-prj"},
	} {
		req.Slug, req.SourceKind = "deplo-agent-test-ref", pb.SourceKind_SOURCE_KIND_GIT
		var got *pb.DeployResult
		s.runDeploy(context.Background(), req, &emitter{send: func(ev *pb.DeployEvent) error {
			if r := ev.GetResult(); r != nil && got == nil {
				got = r
			}
			return nil
		}})
		if got == nil || got.GetReady() || !strings.Contains(got.GetError(), "unsafe image ref") && !strings.Contains(got.GetError(), "invalid project id") {
			t.Fatalf("%q / %q was not refused up front: %v", req.GetImageRef(), req.GetProjectId(), got)
		}
	}
}

// One byte that is not UTF-8 in a log line or an error made gRPC refuse the event, and the deploy failed for good.
func TestEmitters_sendTextGrpcTakes(t *testing.T) {
	const bad = "caf\xe9.txt"
	sent := 0
	check := func(m proto.Message) error {
		sent++
		if _, err := proto.Marshal(m); err != nil {
			t.Errorf("%T: %v", m, err)
		}
		return nil
	}
	d := &emitter{send: func(ev *pb.DeployEvent) error { return check(ev) }}
	d.log("info", bad)
	d.result(false, bad, "")
	b := &bkEmitter{send: func(ev *pb.BackupEvent) error { return check(ev) }}
	b.log("warn", bad)
	b.result(false, bad, "", 0)
	r := &rsEmitter{send: func(ev *pb.RestoreEvent) error { return check(ev) }}
	r.log("info", bad)
	r.result(false, bad)
	if sent != 6 {
		t.Fatalf("sent %d events, want 6", sent)
	}
}
