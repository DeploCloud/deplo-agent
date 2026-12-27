package server

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

func projectArchive(t *testing.T, entries map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for name, body := range entries {
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(body)), Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func spooledSource(t *testing.T, b []byte) *artifactSource {
	t.Helper()
	p := filepath.Join(t.TempDir(), "backup.tar.gz")
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return &artifactSource{spooled: p, label: "a test backup"}
}

type restoreEvents struct {
	mu     sync.Mutex
	logs   []string
	result *pb.RestoreResult
	onLog  func(string)
}

func (r *restoreEvents) emitter() *rsEmitter {
	return &rsEmitter{send: func(ev *pb.RestoreEvent) error {
		r.mu.Lock()
		defer r.mu.Unlock()
		if l := ev.GetLog(); l != nil {
			r.logs = append(r.logs, l.GetText())
			if r.onLog != nil {
				r.onLog(l.GetText())
			}
		}
		if res := ev.GetResult(); res != nil {
			r.result = res
		}
		return nil
	}}
}

// A cut archive nobody vouched for fails before the stop and the wipe (AGT-01).
func TestRestoreProject_cutArchiveChangesNothing(t *testing.T) {
	argv := dockerOnPath(t, "exit 0")
	whole := projectArchive(t, map[string]string{"volumes/app_data/a.txt": strings.Repeat("data ", 50000)})
	s := New(t.TempDir(), t.TempDir(), "/", "")
	ev := &restoreEvents{}

	s.restoreProject(t.Context(), &pb.ProjectDescriptor{Slug: "restore-test", VolumeNames: []string{"app_data"}},
		spooledSource(t, whole[:len(whole)/2]), ev.emitter())

	if ev.result == nil || ev.result.GetOk() || !strings.Contains(ev.result.GetError(), "nothing was changed") {
		t.Fatalf("result %v, want a refusal that changed nothing", ev.result)
	}
	if calls := strings.Join(argv(), "\n"); calls != "" {
		t.Fatalf("docker ran before the archive was read whole:\n%s", calls)
	}
}

// From the wipe on, the panel leaving must not stop the restore halfway (AGT-01).
func TestRestoreProject_finishesWhenTheCallerLeavesAfterTheWipe(t *testing.T) {
	was := missingVolumes
	missingVolumes = func(context.Context, []string) []string { return nil }
	t.Cleanup(func() { missingVolumes = was })
	vol := t.TempDir()
	dockerOnPath(t, `case "$*" in *"tar -C /v -xf -"*) exec tar -C `+vol+` -xf - ;; esac`)

	s := New(t.TempDir(), t.TempDir(), "/", "")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ev := &restoreEvents{onLog: func(l string) {
		if strings.HasPrefix(l, "Wiping volume") {
			cancel()
		}
	}}
	archive := projectArchive(t, map[string]string{"volumes/app_data/a.txt": "vol", "files/hello.txt": "hi"})

	s.restoreProject(ctx, &pb.ProjectDescriptor{Slug: "restore-test", VolumeNames: []string{"app_data"}},
		spooledSource(t, archive), ev.emitter())

	if ev.result == nil || !ev.result.GetOk() {
		t.Fatalf("result %v, want the restore to finish", ev.result)
	}
	if b, _ := os.ReadFile(filepath.Join(vol, "a.txt")); string(b) != "vol" {
		t.Errorf("volume holds %q", b)
	}
	if b, _ := os.ReadFile(filepath.Join(s.filesRoot("restore-test"), "hello.txt")); string(b) != "hi" {
		t.Errorf("files dir holds %q", b)
	}
}

// A volume the App got after the backup is in no archive: wiping it would lose the only copy.
func TestRestoreProject_leavesAVolumeTheBackupDoesNotHold(t *testing.T) {
	was := missingVolumes
	missingVolumes = func(context.Context, []string) []string { return nil }
	t.Cleanup(func() { missingVolumes = was })
	argv := dockerOnPath(t, `case "$*" in *"tar -C /v -xf -"*) cat >/dev/null ;; esac`)
	s := New(t.TempDir(), t.TempDir(), "/", "")
	ev := &restoreEvents{}

	s.restoreProject(t.Context(), &pb.ProjectDescriptor{Slug: "restore-test", VolumeNames: []string{"app_data", "app_new"}},
		spooledSource(t, projectArchive(t, map[string]string{"volumes/app_data/a.txt": "vol"})), ev.emitter())

	if ev.result == nil || !ev.result.GetOk() {
		t.Fatalf("result %v, want the restore to finish", ev.result)
	}
	wiped := ""
	for _, call := range argv() {
		if strings.Contains(call, "rm -rf") {
			wiped += call + "\n"
		}
	}
	if !strings.Contains(wiped, "app_data:/v") || strings.Contains(wiped, "app_new:/v") {
		t.Errorf("wiped:\n%s", wiped)
	}
	if logs := strings.Join(ev.logs, "\n"); !strings.Contains(logs, "Left volume app_new as it is") {
		t.Errorf("logs:\n%s", logs)
	}
}

func TestBudgetReaderStopsPastTheBudget(t *testing.T) {
	r := &budgetReader{r: strings.NewReader("0123456789"), budget: 4}
	if _, err := r.Read(make([]byte, 10)); err == nil || !strings.Contains(err.Error(), "restore limit") {
		t.Fatalf("got %v, want the restore limit", err)
	}
}

// An App with no files when it was backed up may have some now: this backup does not hold them.
func TestRestoreProject_leavesFilesTheBackupDoesNotHold(t *testing.T) {
	dockerOnPath(t, `case "$*" in *"tar -C /v -xf -"*) cat >/dev/null ;; esac`)
	was := missingVolumes
	missingVolumes = func(context.Context, []string) []string { return nil }
	t.Cleanup(func() { missingVolumes = was })
	s := New(t.TempDir(), t.TempDir(), "/", "")
	kept := filepath.Join(s.filesRoot("restore-test"), "new.txt")
	put := func() {
		if err := os.MkdirAll(filepath.Dir(kept), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(kept, []byte("only copy"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	restore := func(entries map[string]string) {
		ev := &restoreEvents{}
		s.restoreProject(t.Context(), &pb.ProjectDescriptor{Slug: "restore-test", VolumeNames: []string{"app_data"}},
			spooledSource(t, projectArchive(t, entries)), ev.emitter())
		if ev.result == nil || !ev.result.GetOk() {
			t.Fatalf("result %v, want the restore to finish", ev.result)
		}
	}
	put()
	restore(map[string]string{"volumes/app_data/a.txt": "vol"})
	if b, _ := os.ReadFile(kept); string(b) != "only copy" {
		t.Fatal("a backup with no files wiped the app's")
	}
	restore(map[string]string{"files/old.txt": "old"})
	if _, err := os.Stat(kept); !os.IsNotExist(err) {
		t.Fatal("a backup with files left the newer ones beside them")
	}
}

// archiveOf backs p up and answers its archive.
func archiveOf(t *testing.T, s *Service, p *pb.ProjectDescriptor) []byte {
	t.Helper()
	var buf bytes.Buffer
	var res *pb.BackupResult
	s.backupProject(t.Context(), p, &artifactDestination{stream: func(b []byte) error { buf.Write(b); return nil }},
		&bkEmitter{send: func(ev *pb.BackupEvent) error {
			if r := ev.GetResult(); r != nil {
				res = r
			}
			return nil
		}})
	if res == nil || !res.GetOk() {
		t.Fatalf("backup: %+v", res)
	}
	return buf.Bytes()
}

func holds(t *testing.T, dir string, want map[string]string) {
	t.Helper()
	for name, body := range want {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if body == "" && os.IsNotExist(err) {
			continue
		}
		if string(b) != body {
			t.Errorf("%s holds %q, want %q", name, b, body)
		}
	}
}

// A stack from a repository keeps its ./ folders in its working copy: they were in no backup, which still said success.
func TestProjectBackup_holdsTheFoldersOfARepositoryStack(t *testing.T) {
	dockerOnPath(t, "exit 0")
	s := New(t.TempDir(), t.TempDir(), "/", "")
	src := s.srcDir("shop")
	put := func(files map[string]string) {
		for name, body := range files {
			mustWrite(t, filepath.Join(src, name), body)
		}
	}
	compose := "services:\n  web:\n    image: nginx\n    volumes:\n"
	for _, v := range []string{"/data:/data", "/data/sub:/sub", "/db.sqlite:/db.sqlite", "/conf:/conf:ro", "/never:/never"} {
		compose += "      - " + src + v + "\n"
	}
	put(map[string]string{"data/a.txt": "kept", "data/sub/b.txt": "kept too", "db.sqlite": "rows", "conf/app.conf": "repo", "main.go": "code"})
	archive := archiveOf(t, s, &pb.ProjectDescriptor{Slug: "shop", IncludeFiles: true, ComposeYaml: compose,
		EnvSnapshot: map[string]string{"KEY": "line1\nline2"}})

	gz, err := gzip.NewReader(bytes.NewReader(archive))
	if err != nil {
		t.Fatal(err)
	}
	if hdr, err := tar.NewReader(gz).Next(); err != nil || hdr.Name != "snapshot/compose.yml" {
		t.Fatalf("the stack is read before the data, so it comes first: %v (%v)", hdr, err)
	}

	put(map[string]string{"data/a.txt": "lost", "data/new.txt": "later", "db.sqlite": "none", "conf/app.conf": "newer", "main.go": "newer"})
	ev := &restoreEvents{}
	s.restoreProject(t.Context(), &pb.ProjectDescriptor{Slug: "shop", ComposeYaml: compose, Network: testNetwork},
		spooledSource(t, archive), ev.emitter())
	if ev.result == nil || !ev.result.GetOk() {
		t.Fatalf("restore: %v\n%s", ev.result, strings.Join(ev.logs, "\n"))
	}
	holds(t, src, map[string]string{"data/a.txt": "kept", "data/sub/b.txt": "kept too", "data/new.txt": "", "db.sqlite": "rows",
		"conf/app.conf": "newer", "main.go": "newer"})
	holds(t, s.filesRoot("shop"), map[string]string{".env": "KEY=\"line1\\nline2\"\n"})
}

// An archive from before the folders and env.json were in it.
func TestRestoreProject_anOldArchiveStillRestores(t *testing.T) {
	dockerOnPath(t, "exit 0")
	s := New(t.TempDir(), t.TempDir(), "/", "")
	src := s.srcDir("shop")
	mustWrite(t, filepath.Join(src, "data/a.txt"), "only copy")
	ev := &restoreEvents{}
	s.restoreProject(t.Context(), &pb.ProjectDescriptor{Slug: "shop", Network: testNetwork}, spooledSource(t, projectArchive(t, map[string]string{
		"files/a.txt": "file", "snapshot/env": "A=1\nB=x=y\n",
		"snapshot/compose.yml": "services:\n  web:\n    image: nginx\n    volumes: [\"" + src + "/data:/data\"]\n",
	})), ev.emitter())
	if ev.result == nil || !ev.result.GetOk() {
		t.Fatalf("restore: %v", ev.result)
	}
	holds(t, s.filesRoot("shop"), map[string]string{"a.txt": "file", ".env": "A=\"1\"\nB=\"x=y\"\n"})
	holds(t, src, map[string]string{"data/a.txt": "only copy"})
	if logs := strings.Join(ev.logs, "\n"); !strings.Contains(logs, "Left the app's ./ folders as they are") {
		t.Errorf("nobody is told the folders are not in this backup:\n%s", logs)
	}
}

// An archive must not write outside the working copy.
func TestRestoreProject_refusesAFolderThatClimbsOut(t *testing.T) {
	dockerOnPath(t, "exit 0")
	s := New(t.TempDir(), t.TempDir(), "/", "")
	for _, name := range []string{"src/../../evil", "src//evil"} {
		ev := &restoreEvents{}
		s.restoreProject(t.Context(), &pb.ProjectDescriptor{Slug: "shop"}, spooledSource(t, projectArchive(t, map[string]string{name: "x"})), ev.emitter())
		if ev.result == nil || ev.result.GetOk() || !strings.Contains(ev.result.GetError(), "path traversal") {
			t.Errorf("%s: %v", name, ev.result)
		}
	}
}

// A built image is removed some releases after its own: the restore wiped the data and then had nothing to start.
func TestRestoreProject_whenTheBackupsImageWasRemoved(t *testing.T) {
	dockerOnPath(t, "exit 0")
	was := imageHeld
	t.Cleanup(func() { imageHeld = was })
	stack := func(image string) string { return "services:\n  web:\n    image: " + image + "\n" }
	for _, c := range []struct {
		name, own, held, runs, env string
	}{
		{"the archived one is here", stack("deplo/shop:new"), "deplo/shop:old deplo/shop:new", "deplo/shop:old", "old"},
		{"only today's is here", stack("deplo/shop:new"), "deplo/shop:new", "deplo/shop:new", "new"},
		{"neither is here", stack("deplo/shop:new"), "", "", ""},
		{"the app was never deployed here", "", "", "", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			imageHeld = func(_ context.Context, ref string) (bool, error) {
				return slices.Contains(strings.Fields(c.held), ref), nil
			}
			s := New(t.TempDir(), t.TempDir(), "/", "")
			mustWrite(t, filepath.Join(s.filesRoot("shop"), "a.txt"), "now")
			src := spooledSource(t, projectArchive(t, map[string]string{
				"files/a.txt": "restored", "snapshot/compose.yml": stack("deplo/shop:old"), "snapshot/env.json": `{"V":"old"}`}))
			src.integrityProven = true
			ev := &restoreEvents{}
			s.restoreProject(t.Context(), &pb.ProjectDescriptor{Slug: "shop", Network: testNetwork, ComposeYaml: c.own,
				EnvSnapshot: map[string]string{"V": "new"}}, src, ev.emitter())
			if c.runs == "" {
				if ev.result == nil || ev.result.GetOk() || !strings.Contains(ev.result.GetError(), "nothing was changed") {
					t.Fatalf("result %v, want a refusal before the wipe", ev.result)
				}
				holds(t, s.filesRoot("shop"), map[string]string{"a.txt": "now"})
				return
			}
			if ev.result == nil || !ev.result.GetOk() {
				t.Fatalf("restore: %v", ev.result)
			}
			holds(t, s.filesRoot("shop"), map[string]string{"a.txt": "restored", ".env": `V="` + c.env + `"` + "\n"})
			if b, _ := os.ReadFile(s.stackPath("shop")); string(b) != stack(c.runs) {
				t.Errorf("stack = %q, want %s", b, c.runs)
			}
		})
	}
}
