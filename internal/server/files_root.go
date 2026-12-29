package server

import (
	"context"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/DeploCloud/deplo-agent/internal/safepath"
)

// openFiles opens the app's files dir as a root, so no link its containers plant can lead an RPC out (AGT-03).
func (s *Service) openFiles(slug string, create bool) (*os.Root, error) {
	dir := s.filesRoot(slug)
	if create {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, status.Errorf(codes.Internal, "mkdir: %v", err)
		}
		// Under a remap the App's root is not the host's, and it has to write what Files makes here.
		if uid, gid, remapped := usernsRoot(context.Background()); remapped && ownerOf(dir) == 0 {
			_ = os.Lchown(dir, uid, gid)
		}
	}
	r, err := os.OpenRoot(dir)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "this app has no files yet: %v", err)
	}
	return r, nil
}

// mkdirOwned is MkdirAll where each new folder takes the owner of the one it is made in.
func mkdirOwned(r *os.Root, rel string) error {
	var made []string
	for p := rel; p != "." && p != "/"; p = path.Dir(p) {
		if _, err := r.Lstat(p); err == nil {
			break
		}
		made = append(made, p)
	}
	if err := r.MkdirAll(rel, 0o755); err != nil {
		return err
	}
	for _, p := range slices.Backward(made) {
		inheritOwner(r, p)
	}
	return nil
}

func inheritOwner(r *os.Root, p string) {
	if fi, err := r.Lstat(path.Dir(p)); err == nil {
		if st, ok := fi.Sys().(*syscall.Stat_t); ok {
			_ = r.Lchown(p, int(st.Uid), int(st.Gid))
		}
	}
}

func ownerOf(p string) int {
	if fi, err := os.Lstat(p); err == nil {
		if st, ok := fi.Sys().(*syscall.Stat_t); ok {
			return int(st.Uid)
		}
	}
	return -1
}

var errNotRegular = errors.New("not a regular file")

// openRegular opens name as a regular file only: a container can plant a FIFO that hangs the open or a
// device node of the host's disk. O_NONBLOCK keeps a FIFO swapped in after the Stat from hanging it.
func openRegular(r *os.Root, name string, flag int, perm os.FileMode) (*os.File, error) {
	if fi, err := r.Stat(name); err == nil && !fi.Mode().IsRegular() {
		return nil, errNotRegular
	}
	f, err := r.OpenFile(name, flag|syscall.O_NONBLOCK, perm)
	if err != nil {
		return nil, err
	}
	if fi, err := f.Stat(); err != nil || !fi.Mode().IsRegular() {
		f.Close()
		return nil, errNotRegular
	}
	return f, nil
}

// refill replaces what f holds, keeping its inode: a running service may bind this one file. The room is taken
// first, so a full disk refuses the write with the old content still there.
func refill(f *os.File, r io.Reader, size int64) error {
	for size > 0 {
		err := unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_KEEP_SIZE, 0, size)
		if err == nil || err == unix.EOPNOTSUPP || err == unix.ENOSYS {
			break
		}
		if err != unix.EINTR {
			return err
		}
	}
	n, err := io.Copy(f, r)
	if err != nil {
		return err
	}
	return f.Truncate(n)
}

func normalizeRel(rel string) (string, error) {
	r := strings.ReplaceAll(rel, "\\", "/")
	r = strings.TrimLeft(r, "/")
	r = strings.TrimRight(r, "/")
	for strings.Contains(r, "//") {
		r = strings.ReplaceAll(r, "//", "/")
	}
	if r == "" || r == "." {
		return "", nil
	}
	if hasDotDot(r) {
		return "", status.Error(codes.InvalidArgument, "path traversal is not allowed")
	}
	var kept []string
	for _, seg := range strings.Split(r, "/") {
		if seg == "." || seg == "" {
			continue
		}
		kept = append(kept, seg)
	}
	r = strings.Join(kept, "/")
	if r == "" {
		return "", nil
	}
	if r == ".env" {
		return "", status.Error(codes.PermissionDenied, "the env-file is written by the deploy, not a file of the app's")
	}
	return r, nil
}

func requiredRel(p string) (string, error) {
	rel, err := normalizeRel(p)
	if err == nil && rel == "" {
		err = status.Error(codes.InvalidArgument, "a path is required")
	}
	return rel, err
}

// inRoot names a normalized path for an os.Root, where the files dir itself is ".".
func inRoot(rel string) string {
	if rel == "" {
		return "."
	}
	return rel
}

func resolveInside(root, rel string) (string, error) {
	norm, err := normalizeRel(rel)
	if err != nil {
		return "", err
	}
	if norm == "" {
		return canonicalRoot(root), nil
	}
	existing := norm
	var tail []string
	for {
		cand := filepath.Join(root, existing)
		if _, statErr := os.Lstat(cand); statErr == nil {
			break
		}
		parent := path.Dir(existing)
		tail = append([]string{path.Base(existing)}, tail...)
		if parent == "." {
			existing = ""
			break
		}
		existing = parent
	}
	base := canonicalRoot(root)
	if existing != "" {
		abs, _ := safepath.Inside(root, filepath.Join(root, existing))
		if abs == canonicalRoot(root) && existing != "" {
			return "", status.Error(codes.InvalidArgument, "path escapes the project files directory")
		}
		base = abs
	}
	if len(tail) > 0 {
		return filepath.Join(append([]string{base}, tail...)...), nil
	}
	return base, nil
}

func resolveParentInside(root, rel string) (abs, norm string, err error) {
	norm, err = normalizeRel(rel)
	if err != nil {
		return "", "", err
	}
	if norm == "" {
		return "", "", status.Error(codes.InvalidArgument, "a path is required")
	}
	parentRel := path.Dir(norm)
	if parentRel == "." {
		parentRel = ""
	}
	realParent, err := resolveInside(root, parentRel)
	if err != nil {
		return "", "", err
	}
	return filepath.Join(realParent, path.Base(norm)), norm, nil
}

func canonicalRoot(root string) string {
	if r, err := filepath.EvalSymlinks(root); err == nil {
		return r
	}
	return filepath.Clean(root)
}
