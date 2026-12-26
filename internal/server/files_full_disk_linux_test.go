package server

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// Runs itself again in its own mount namespace, where a 1 MiB tmpfs is the disk that fills up.
func TestWriteFile_aFullDiskKeepsWhatTheFileHeld(t *testing.T) {
	disk := os.Getenv("DEPLO_TEST_FULL_DISK")
	if disk == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$")
		cmd.Env = append(os.Environ(), "DEPLO_TEST_FULL_DISK="+t.TempDir())
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Cloneflags:  syscall.CLONE_NEWNS | syscall.CLONE_NEWUSER,
			UidMappings: []syscall.SysProcIDMap{{HostID: os.Getuid(), Size: 1}},
			GidMappings: []syscall.SysProcIDMap{{HostID: os.Getgid(), Size: 1}},
		}
		out, err := cmd.CombinedOutput()
		if err != nil && len(out) == 0 {
			t.Skipf("no mount namespace here: %v", err)
		}
		if err != nil {
			t.Fatalf("%s", out)
		}
		return
	}
	if err := syscall.Mount("none", "/", "", syscall.MS_REC|syscall.MS_PRIVATE, ""); err != nil {
		t.Skip(err)
	}
	if err := syscall.Mount("tmpfs", disk, "tmpfs", 0, "size=1m"); err != nil {
		t.Skip(err)
	}
	s := New(disk, disk, "/", "")
	file := filepath.Join(disk, "files", "shop", "settings.json")
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(disk, "filler"), make([]byte, 900<<10), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := s.WriteFile(context.Background(), &pb.WriteFileRequest{
		Slug: "shop", Path: "settings.json", Content: string(bytes.Repeat([]byte("n"), 512<<10)),
	}); err == nil {
		t.Fatal("the disk is full: the write must fail")
	}
	if got, _ := os.ReadFile(file); string(got) != "old" {
		t.Fatalf("the file holds %d bytes of the refused write", len(got))
	}
}
