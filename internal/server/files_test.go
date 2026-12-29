package server

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

func newFilesService(t *testing.T, slug string) (*Service, string) {
	t.Helper()
	stackDir := t.TempDir()
	s := New(stackDir, t.TempDir(), "/", "")
	root := filepath.Join(stackDir, "files", slug)
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	return s, root
}

func TestNormalizeRel(t *testing.T) {
	ok := map[string]string{
		"":     "",
		".":    "",
		"a":    "a",
		"a/b":  "a/b",
		"/a/b": "a/b",
		"a//b": "a/b",
		"a/b/": "a/b",
		`a\b`:  "a/b",
	}
	for in, want := range ok {
		got, err := normalizeRel(in)
		if err != nil || got != want {
			t.Errorf("normalizeRel(%q) = (%q,%v), want (%q,nil)", in, got, err, want)
		}
	}
	bad := []string{"..", "a/../b", "../escape", `a\..\b`, "sub/../../x"}
	for _, in := range bad {
		if _, err := normalizeRel(in); err == nil {
			t.Errorf("normalizeRel(%q) = nil error, want traversal rejection", in)
		}
	}
}

func TestFiles_WriteReadList(t *testing.T) {
	ctx := context.Background()
	s, _ := newFilesService(t, "app")

	if _, err := s.WriteFile(ctx, &pb.WriteFileRequest{Slug: "app", Path: "config/app.yml", Content: "key: value\n"}); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	rd, err := s.ReadFile(ctx, &pb.ReadFileRequest{Slug: "app", Path: "config/app.yml"})
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if rd.Text != "key: value\n" || rd.Reason != "" {
		t.Fatalf("ReadFile got text=%q reason=%q", rd.Text, rd.Reason)
	}
	ls, err := s.ListFiles(ctx, &pb.ListFilesRequest{Slug: "app", Path: ""})
	if err != nil {
		t.Fatalf("ListFiles: %v", err)
	}
	if len(ls.Entries) != 1 || ls.Entries[0].Name != "config" || ls.Entries[0].Kind != "dir" {
		t.Fatalf("ListFiles root = %#v, want one dir 'config'", ls.Entries)
	}
}

func TestFiles_BinaryDetection(t *testing.T) {
	ctx := context.Background()
	s, root := newFilesService(t, "app")
	if err := os.WriteFile(filepath.Join(root, "blob.bin"), []byte("abc\x00def"), 0o644); err != nil {
		t.Fatal(err)
	}
	rd, err := s.ReadFile(ctx, &pb.ReadFileRequest{Slug: "app", Path: "blob.bin"})
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if rd.Reason != "binary" || rd.Text != "" {
		t.Fatalf("binary file got reason=%q text=%q, want reason=binary", rd.Reason, rd.Text)
	}
}

func TestFiles_TooLarge(t *testing.T) {
	ctx := context.Background()
	s, root := newFilesService(t, "app")
	big := make([]byte, maxViewBytes+1)
	for i := range big {
		big[i] = 'a'
	}
	if err := os.WriteFile(filepath.Join(root, "big.txt"), big, 0o644); err != nil {
		t.Fatal(err)
	}
	rd, err := s.ReadFile(ctx, &pb.ReadFileRequest{Slug: "app", Path: "big.txt"})
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if rd.Reason != "too-large" || rd.Text != "" {
		t.Fatalf("oversized file got reason=%q, want too-large", rd.Reason)
	}
}

func TestFiles_WriteCapEnforced(t *testing.T) {
	ctx := context.Background()
	s, _ := newFilesService(t, "app")
	huge := strings.Repeat("x", maxWriteBytes+1)
	if _, err := s.WriteFile(ctx, &pb.WriteFileRequest{Slug: "app", Path: "x", Content: huge}); err == nil {
		t.Fatal("WriteFile oversized = nil error, want rejection")
	}
}

func TestFiles_RejectTraversal(t *testing.T) {
	ctx := context.Background()
	s, _ := newFilesService(t, "app")
	bad := []string{"../escape.txt", "sub/../../escape.txt", "..", `..\win.txt`}
	for _, p := range bad {
		if _, err := s.ReadFile(ctx, &pb.ReadFileRequest{Slug: "app", Path: p}); err == nil {
			t.Errorf("ReadFile(%q) = nil error, want traversal rejection", p)
		}
		if _, err := s.WriteFile(ctx, &pb.WriteFileRequest{Slug: "app", Path: p, Content: "x"}); err == nil {
			t.Errorf("WriteFile(%q) = nil error, want traversal rejection", p)
		}
	}
}

func TestFiles_RejectSymlinkEscape(t *testing.T) {
	ctx := context.Background()
	s, root := newFilesService(t, "app")
	outside := t.TempDir()
	secret := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(secret, []byte("top secret"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "escape")); err != nil {
		t.Skip("symlinks unsupported on this platform")
	}
	if _, err := s.ReadFile(ctx, &pb.ReadFileRequest{Slug: "app", Path: "escape/secret.txt"}); err == nil {
		t.Fatal("ReadFile through escaping symlink = nil error, want rejection")
	}
}

// A link an app's container planted in its files dir must not become a host mount on the next deploy.
func TestCheckFilesBinds(t *testing.T) {
	const slug = "deplo-agent-test-binds"
	s, root := newFilesService(t, slug)
	if err := os.MkdirAll(filepath.Join(root, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/", filepath.Join(root, "data", "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("data", filepath.Join(root, "current")); err != nil {
		t.Fatal(err)
	}
	for _, ok := range []string{"", "data", "data/new/conf.yml", "current", "current/x"} {
		if err := s.checkFilesBinds(slug, []string{ok}); err != nil {
			t.Errorf("%q must be mountable: %v", ok, err)
		}
	}
	for _, bad := range []string{"data/link", "data/link/etc", "current/link", "../other"} {
		if err := s.checkFilesBinds(slug, []string{"data", bad}); err == nil {
			t.Errorf("%q must be refused", bad)
		}
	}
}

func TestReroute_refusesALinkOutOfTheFilesDir(t *testing.T) {
	const slug = "deplo-agent-test-binds"
	s, root := newFilesService(t, slug)
	if err := os.Symlink("/etc", filepath.Join(root, "conf")); err != nil {
		t.Fatal(err)
	}
	res, err := s.Reroute(context.Background(), &pb.RerouteRequest{
		Slug: slug, ComposeYaml: "services: {}\n", Network: "deplo-env-agent-selftest",
		FilesBindSources: []string{"conf"},
	})
	if err != nil || res.GetOk() || !strings.Contains(res.GetError(), "links outside") {
		t.Fatalf("want a refusal naming the link, got %+v / %v", res, err)
	}
	if _, err := os.Stat(s.stackPath(slug)); err == nil {
		t.Error("the refused stack was written to disk")
	}
}

func TestDeploy_refusesALinkOutOfTheFilesDir(t *testing.T) {
	argv := dockerOnPath(t, "exit 0")
	const slug = "deplo-agent-test-binds"
	s, root := newFilesService(t, slug)
	if err := os.Symlink("/", filepath.Join(root, "data")); err != nil {
		t.Fatal(err)
	}
	var res *pb.DeployResult
	s.runDeploy(context.Background(), &pb.DeployRequest{
		Slug: slug, SourceKind: pb.SourceKind_SOURCE_KIND_COMPOSE, ComposeYaml: "services: {}\n",
		Network: "deplo-env-agent-selftest", FilesBindSources: []string{"data"},
	}, &emitter{send: func(ev *pb.DeployEvent) error {
		if r := ev.GetResult(); r != nil {
			res = r
		}
		return nil
	}})
	if res == nil || res.GetReady() || !strings.Contains(res.GetError(), "links outside") {
		t.Fatalf("want the deploy refused, got %+v", res)
	}
	for _, a := range argv() {
		if strings.HasPrefix(a, "compose") {
			t.Fatalf("compose ran after the refusal: %q", a)
		}
	}
}

func TestFiles_RefuseClobberDir(t *testing.T) {
	ctx := context.Background()
	s, _ := newFilesService(t, "app")
	if _, err := s.CreateDir(ctx, &pb.CreateDirRequest{Slug: "app", Path: "data"}); err != nil {
		t.Fatalf("CreateDir: %v", err)
	}
	if _, err := s.WriteFile(ctx, &pb.WriteFileRequest{Slug: "app", Path: "data", Content: "x"}); err == nil {
		t.Fatal("WriteFile over a directory = nil error, want refusal")
	}
}

func TestFiles_DeleteRefusesRoot(t *testing.T) {
	ctx := context.Background()
	s, _ := newFilesService(t, "app")
	if _, err := s.DeleteFile(ctx, &pb.DeleteFileRequest{Slug: "app", Path: ""}); err == nil {
		t.Fatal("DeleteFile(root) = nil error, want refusal")
	}
	if _, err := s.DeleteFile(ctx, &pb.DeleteFileRequest{Slug: "app", Path: "."}); err == nil {
		t.Fatal("DeleteFile(.) = nil error, want refusal")
	}
}

func TestFiles_RenameContainment(t *testing.T) {
	ctx := context.Background()
	s, _ := newFilesService(t, "app")
	if _, err := s.WriteFile(ctx, &pb.WriteFileRequest{Slug: "app", Path: "a.txt", Content: "hi"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RenameFile(ctx, &pb.RenameFileRequest{Slug: "app", Path: "a.txt", NewPath: "sub/b.txt"}); err != nil {
		t.Fatalf("RenameFile in-root: %v", err)
	}
	if _, err := s.RenameFile(ctx, &pb.RenameFileRequest{Slug: "app", Path: "sub/b.txt", NewPath: "../escape.txt"}); err == nil {
		t.Fatal("RenameFile to escaping dest = nil error, want rejection")
	}
}

func TestFiles_RejectBadSlug(t *testing.T) {
	ctx := context.Background()
	s, _ := newFilesService(t, "app")
	bad := []string{"../../../etc", "..", "a/b", "App", "x..y/../..", ""}
	for _, slug := range bad {
		if _, err := s.ReadFile(ctx, &pb.ReadFileRequest{Slug: slug, Path: "hostname"}); err == nil {
			t.Errorf("ReadFile(slug=%q) = nil error, want invalid-slug rejection", slug)
		}
		if _, err := s.WriteFile(ctx, &pb.WriteFileRequest{Slug: slug, Path: "x", Content: "y"}); err == nil {
			t.Errorf("WriteFile(slug=%q) = nil error, want invalid-slug rejection", slug)
		}
		if _, err := s.FilesExist(ctx, &pb.FilesExistRequest{Slug: slug}); err == nil {
			t.Errorf("FilesExist(slug=%q) = nil error, want invalid-slug rejection", slug)
		}
	}
	good := []string{"app", "my-app", "a1-b2-c3"}
	for _, slug := range good {
		if err := validateSlug(slug); err != nil {
			t.Errorf("validateSlug(%q) = %v, want nil", slug, err)
		}
	}
}

// A DEPLOY KEY may carry one `__<suffix>`, which is how one app owns more than one stack on a host (a pull request preview is `<slug>__pr-<n>`).
func TestValidateSlug_DeployKeySuffix(t *testing.T) {
	good := []string{
		"app",
		"my-app",
		"blog__pr-42",
		"a1-b2-c3__pr-1",
		"app__staging",
	}
	for _, slug := range good {
		if err := validateSlug(slug); err != nil {
			t.Errorf("validateSlug(%q) = %v, want nil", slug, err)
		}
	}

	bad := []string{
		"app__",
		"__pr-1",
		"app__pr__1",
		"app__../etc",
		"app__.",
		"app__A",
		"app__-x",
		"app_pr-1",
		"../../../etc",
		"..",
		"a/b",
		"App",
		"",
	}
	for _, slug := range bad {
		if err := validateSlug(slug); err == nil {
			t.Errorf("validateSlug(%q) = nil error, want rejection", slug)
		}
	}
}

func TestFiles_Exist(t *testing.T) {
	ctx := context.Background()
	s, _ := newFilesService(t, "app")
	ex, err := s.FilesExist(ctx, &pb.FilesExistRequest{Slug: "app"})
	if err != nil || !ex.Exists {
		t.Fatalf("FilesExist(app) = (%v,%v), want exists=true", ex, err)
	}
	none, err := s.FilesExist(ctx, &pb.FilesExistRequest{Slug: "nope"})
	if err != nil || none.Exists {
		t.Fatalf("FilesExist(nope) = (%v,%v), want exists=false", none, err)
	}
}

// Under a remap, what Files makes belongs to the App's root, and a file it already had keeps its owner.
func TestFiles_belongToTheRemappedRoot(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("chown needs root")
	}
	dockerOnPath(t, `case "$1" in info) `+remappedInfo+`;; esac`)
	s := &Service{stackDir: t.TempDir()}
	root := s.filesRoot("web")
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "kept.txt"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(filepath.Join(root, "kept.txt"), 1234, 1234); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if _, err := s.CreateDir(ctx, &pb.CreateDirRequest{Slug: "web", Path: "a/b"}); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"a/b/c.txt", "d/e.txt", "kept.txt"} {
		if _, err := s.WriteFile(ctx, &pb.WriteFileRequest{Slug: "web", Path: p, Content: "x"}); err != nil {
			t.Fatal(err)
		}
	}
	want := map[string]uint32{".": 100000, "a": 100000, "a/b": 100000, "a/b/c.txt": 100000, "d": 100000, "d/e.txt": 100000, "kept.txt": 1234}
	for p, uid := range want {
		st, err := os.Lstat(filepath.Join(root, p))
		if err != nil {
			t.Fatal(err)
		}
		if got := st.Sys().(*syscall.Stat_t); got.Uid != uid || got.Gid != uid {
			t.Errorf("%s is %d:%d, want %d", p, got.Uid, got.Gid, uid)
		}
	}
}

// A name or a text that is not UTF-8 made gRPC refuse the whole answer: the folder could not be listed at all.
func TestFiles_namesAndTextThatAreNotUTF8(t *testing.T) {
	ctx := context.Background()
	s, root := newFilesService(t, "app")
	mustWrite(t, filepath.Join(root, "caf\xe9.txt"), "x")
	mustWrite(t, filepath.Join(root, "latin1.txt"), "caf\xe9")
	ls, err := s.ListFiles(ctx, &pb.ListFilesRequest{Slug: "app"})
	if err != nil || len(ls.GetEntries()) != 2 {
		t.Fatalf("list = %v (%v)", ls.GetEntries(), err)
	}
	rd, err := s.ReadFile(ctx, &pb.ReadFileRequest{Slug: "app", Path: "latin1.txt"})
	if err != nil || rd.GetReason() != "binary" {
		t.Fatalf("read = %v (%v)", rd, err)
	}
	drops := &tarDrops{}
	drops.add("caf\xe9", true)
	for _, m := range []proto.Message{ls, rd, &pb.StackResult{DroppedNames: drops.names}} {
		if _, err := proto.Marshal(m); err != nil {
			t.Errorf("%T: %v", m, err)
		}
	}
}
