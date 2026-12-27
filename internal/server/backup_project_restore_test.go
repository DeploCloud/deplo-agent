package server

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"os"
	"path/filepath"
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
