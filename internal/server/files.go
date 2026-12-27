package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/safepath"
)

const (
	maxViewBytes  = 512 * 1024
	maxWriteBytes = 1024 * 1024
)

var slugPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*(__[a-z0-9][a-z0-9-]*)?$`)

// A compose service name. Refuses a leading "-", which docker would read as a flag.
var servicePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*$`)

func validateSlug(slug string) error {
	if !slugPattern.MatchString(slug) {
		return status.Errorf(codes.InvalidArgument, "invalid slug %q", slug)
	}
	return nil
}

func (s *Service) filesRoot(slug string) string {
	return filepath.Join(s.stackDir, "files", slug)
}

// checkFilesBinds refuses a mount source under the app's files dir that resolves outside it: the
// app's containers can write that dir, and Docker follows a link they planted to anywhere on the host.
func (s *Service) checkFilesBinds(slug string, rels []string) error {
	root, err := resolveHostPath(s.filesRoot(slug))
	if err != nil {
		return err
	}
	for _, rel := range rels {
		p, ok := safepath.Join(s.filesRoot(slug), rel)
		if !ok {
			return fmt.Errorf("%s climbs out of this app's files", rel)
		}
		real, err := resolveHostPath(p)
		if err != nil {
			return fmt.Errorf("%s: %v", rel, err)
		}
		if real != root && !strings.HasPrefix(real, root+string(os.PathSeparator)) {
			return fmt.Errorf("%s in this app's files links outside them, so it is not mounted", rel)
		}
	}
	return nil
}

// checkStackBinds is checkFilesBinds over every source the stack mounts from the app's files, and it refuses
// one inside another a service mounts writable: Docker follows a link swapped in there on every start.
func (s *Service) checkStackBinds(slug, composeYaml string, rels []string) error {
	root := s.filesRoot(slug)
	reads, writable, builds, err := filesMounts(composeYaml, root)
	if err != nil {
		return err
	}
	if msg := swappableUse(reads, writable, root); msg != "" {
		return errors.New(msg)
	}
	for _, b := range builds {
		if bad := specialOnPath(root, b.path); bad != "" {
			return fmt.Errorf("%s (%s) goes through %s, a link or a special file in this app's files that one of "+
				"its containers could have put there, so it is not built", b.what, dotRel(root, b.path), dotRel(root, bad))
		}
	}
	all := slices.Clone(rels)
	for _, u := range reads {
		if r, _ := filepath.Rel(root, u.path); r != "." {
			all = append(all, r)
		}
	}
	return s.checkFilesBinds(slug, all)
}

// checkStoredBinds is checkStackBinds on the stack file a start or a restart mounts again.
func (s *Service) checkStoredBinds(slug string) error {
	stack, err := os.ReadFile(s.stackPath(slug))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return s.checkStackBinds(slug, string(stack), nil)
}

type composeFileRef struct {
	File string `yaml:"file"`
}

// specialOnPath is the first part of p below root that is neither a folder nor a regular file, "" when none is.
func specialOnPath(root, p string) string {
	rel, err := filepath.Rel(root, p)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") {
		return ""
	}
	cur := root
	for _, part := range strings.Split(rel, string(os.PathSeparator)) {
		cur = filepath.Join(cur, part)
		fi, err := os.Lstat(cur)
		if err != nil {
			return ""
		}
		if !fi.IsDir() && !fi.Mode().IsRegular() {
			return cur
		}
	}
	return ""
}

// dotRel names p as the stack writes it, relative to root.
func dotRel(root, p string) string {
	r, err := filepath.Rel(root, p)
	if err != nil || r == "." {
		return "./"
	}
	return "./" + filepath.ToSlash(r)
}

// filesMounts gathers what composeYaml mounts or reads from root, the app's files, and what its builds
// read there. A source with a variable is a host path, which needs its own grant and is left to it.
func filesMounts(composeYaml, root string) (reads, writable, builds []hostUse, err error) {
	var doc struct {
		Services map[string]struct {
			Volumes []any `yaml:"volumes"`
			EnvFile any   `yaml:"env_file"`
			Build   any   `yaml:"build"`
		} `yaml:"services"`
		Secrets map[string]composeFileRef `yaml:"secrets"`
		Configs map[string]composeFileRef `yaml:"configs"`
	}
	if err := yaml.Unmarshal([]byte(composeYaml), &doc); err != nil {
		return nil, nil, nil, fmt.Errorf("read the stack's mounts: %w", err)
	}
	// file: a bare relative name is a path, where in a volume it names a named volume.
	under := func(src string, file bool) (string, bool) {
		src = strings.TrimSpace(src)
		switch {
		case src == "" || strings.Contains(src, "$") || strings.HasPrefix(src, "~") || remoteRef(src):
			return "", false
		case src == "." || strings.HasPrefix(src, "./") || (file && !filepath.IsAbs(src)):
			src = filepath.Join(root, src)
		case !filepath.IsAbs(src):
			return "", false
		}
		p := filepath.Clean(src)
		return p, p == root || strings.HasPrefix(p, root+string(os.PathSeparator))
	}
	for _, name := range slices.Sorted(maps.Keys(doc.Services)) {
		svc := doc.Services[name]
		for _, v := range svc.Volumes {
			src, ro, ok := bindOf(v)
			if p, in := under(src, false); ok && in {
				reads = append(reads, hostUse{"service " + name + "'s volume", p})
				if !ro {
					writable = append(writable, hostUse{"service " + name, p})
				}
			}
		}
		for _, f := range envFilesOf(svc.EnvFile) {
			// The deploy writes .env itself, by a rename, right before compose reads it.
			if p, in := under(f, true); in && p != filepath.Join(root, ".env") {
				reads = append(reads, hostUse{"service " + name + "'s env_file", p})
			}
		}
		// A build inside a writable mount is common (build: . beside .:/app): only what is there now is judged.
		for _, b := range buildReadsOf(svc.Build) {
			if p, in := under(b.path, true); in {
				builds = append(builds, hostUse{"service " + name + "'s " + b.what, p})
			}
		}
	}
	for _, block := range []struct {
		kind string
		refs map[string]composeFileRef
	}{{"secret", doc.Secrets}, {"config", doc.Configs}} {
		for _, k := range slices.Sorted(maps.Keys(block.refs)) {
			if p, in := under(block.refs[k].File, true); in {
				reads = append(reads, hostUse{block.kind + " " + k, p})
			}
		}
	}
	return reads, writable, builds, nil
}

// remoteRef is a build context or file compose fetches rather than reads from disk.
func remoteRef(s string) bool { return strings.Contains(s, "://") || strings.HasPrefix(s, "git@") }

// envFilesOf reads env_file in each compose form: a path, a list of paths, a list of {path, required}.
func envFilesOf(v any) []string {
	list, ok := v.([]any)
	if !ok {
		list = []any{v}
	}
	var out []string
	for _, e := range list {
		switch e := e.(type) {
		case string:
			out = append(out, e)
		case map[string]any:
			if p, ok := e["path"].(string); ok {
				out = append(out, p)
			}
		}
	}
	return out
}

// buildReadsOf names what a service's build reads, as written: its context, its Dockerfile and each
// local additional context.
func buildReadsOf(v any) []hostUse {
	b, ok := v.(map[string]any)
	if s, isStr := v.(string); isStr {
		b, ok = map[string]any{"context": s}, true
	}
	if !ok {
		return nil
	}
	ctx, _ := b["context"].(string)
	if strings.TrimSpace(ctx) == "" {
		ctx = "."
	}
	out := []hostUse{{"build context", ctx}}
	if df, _ := b["dockerfile"].(string); !remoteRef(ctx) {
		df = orDefault(df, "Dockerfile")
		if !filepath.IsAbs(df) {
			df = filepath.Join(ctx, df)
		}
		out = append(out, hostUse{"Dockerfile", df})
	}
	add := func(name, src string) {
		if !strings.HasPrefix(src, "service:") {
			out = append(out, hostUse{"build context " + name, src})
		}
	}
	switch ac := b["additional_contexts"].(type) {
	case map[string]any:
		for _, k := range slices.Sorted(maps.Keys(ac)) {
			if s, ok := ac[k].(string); ok {
				add(k, s)
			}
		}
	case []any:
		for _, e := range ac {
			if s, ok := e.(string); ok {
				k, src, _ := strings.Cut(s, "=")
				add(k, src)
			}
		}
	}
	return out
}

// bindOf reads a service volume in either compose syntax; ok is false for a named, anonymous or tmpfs one.
// A type with a variable may turn out a bind, so it counts as one.
func bindOf(v any) (src string, ro, ok bool) {
	switch v := v.(type) {
	case string:
		parts := strings.Split(v, ":")
		if len(parts) < 2 {
			return "", false, false
		}
		if len(parts) > 2 {
			// compose applies them in order, so the last of ro and rw wins.
			for _, o := range strings.Split(parts[2], ",") {
				if o == "ro" || o == "rw" {
					ro = o == "ro"
				}
			}
		}
		return parts[0], ro, true
	case map[string]any:
		src, _ = v["source"].(string)
		kind, _ := v["type"].(string)
		return src, composeTrue(v["read_only"]), kind == "bind" || kind == "" || strings.Contains(kind, "$")
	}
	return "", false, false
}

// composeTrue reads a compose boolean written as a bool, a number or a string, as the panel does.
func composeTrue(v any) bool {
	switch v := v.(type) {
	case bool:
		return v
	case int:
		return v == 1
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "y", "yes", "true", "on", "1":
			return true
		}
	}
	return false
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

func (s *Service) FilesExist(ctx context.Context, req *pb.FilesExistRequest) (*pb.FilesExistResponse, error) {
	if err := validateSlug(req.GetSlug()); err != nil {
		return nil, err
	}
	st, err := os.Stat(s.filesRoot(req.GetSlug()))
	exists := err == nil && st.IsDir()
	return &pb.FilesExistResponse{Exists: exists}, nil
}

func (s *Service) ListFiles(ctx context.Context, req *pb.ListFilesRequest) (*pb.ListFilesResponse, error) {
	if err := validateSlug(req.GetSlug()); err != nil {
		return nil, err
	}
	rel, err := normalizeRel(req.GetPath())
	if err != nil {
		return nil, err
	}
	r, err := s.openFiles(req.GetSlug(), false)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	dir, err := r.Open(inRoot(rel))
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "list %s: %v", rel, err)
	}
	dirents, err := dir.ReadDir(-1)
	dir.Close()
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "list %s: %v", rel, err)
	}
	entries := make([]*pb.FileEntry, 0, len(dirents))
	for _, d := range dirents {
		info, err := r.Stat(path.Join(inRoot(rel), d.Name()))
		if err != nil {
			continue
		}
		kind := ""
		if info.IsDir() {
			kind = "dir"
		} else if info.Mode().IsRegular() {
			kind = "file"
		} else {
			continue
		}
		entryPath := d.Name()
		if rel != "" {
			entryPath = rel + "/" + d.Name()
		}
		size := int64(0)
		if kind == "file" {
			size = info.Size()
		}
		entries = append(entries, &pb.FileEntry{
			Path:       validText(entryPath),
			Name:       validText(d.Name()),
			Kind:       kind,
			Size:       size,
			ModifiedAt: info.ModTime().UTC().Format(time.RFC3339Nano),
		})
	}
	sort.SliceStable(entries, func(i, j int) bool {
		a, b := entries[i], entries[j]
		if a.Kind != b.Kind {
			return a.Kind == "dir"
		}
		return a.Name < b.Name
	})
	return &pb.ListFilesResponse{Entries: entries}, nil
}

func (s *Service) ReadFile(ctx context.Context, req *pb.ReadFileRequest) (*pb.ReadFileResponse, error) {
	if err := validateSlug(req.GetSlug()); err != nil {
		return nil, err
	}
	rel, err := normalizeRel(req.GetPath())
	if err != nil {
		return nil, err
	}
	r, err := s.openFiles(req.GetSlug(), false)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	f, err := openRegular(r, inRoot(rel), os.O_RDONLY, 0)
	if errors.Is(err, errNotRegular) {
		return nil, status.Error(codes.InvalidArgument, "not a file")
	}
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "read %s: %v", rel, err)
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "read %s: %v", rel, err)
	}
	if st.Size() > maxViewBytes {
		return &pb.ReadFileResponse{Path: rel, Size: st.Size(), Reason: "too-large"}, nil
	}
	buf, err := io.ReadAll(io.LimitReader(f, maxViewBytes+1))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "read %s: %v", rel, err)
	}
	if int64(len(buf)) > maxViewBytes {
		return &pb.ReadFileResponse{Path: rel, Size: int64(len(buf)), Reason: "too-large"}, nil
	}
	probe := buf
	if len(probe) > 8000 {
		probe = probe[:8000]
	}
	if bytes.IndexByte(probe, 0) >= 0 || !utf8.Valid(buf) {
		return &pb.ReadFileResponse{Path: rel, Size: st.Size(), Reason: "binary"}, nil
	}
	return &pb.ReadFileResponse{Path: rel, Text: string(buf), Size: st.Size(), Reason: ""}, nil
}

func (s *Service) WriteFile(ctx context.Context, req *pb.WriteFileRequest) (*pb.FileEntryResult, error) {
	if len(req.GetContent()) > maxWriteBytes {
		return nil, status.Error(codes.InvalidArgument, "file is too large to save (1 MiB max)")
	}
	return s.writeBytes(req.GetSlug(), req.GetPath(), []byte(req.GetContent()))
}

func (s *Service) UploadFile(ctx context.Context, req *pb.UploadFileRequest) (*pb.FileEntryResult, error) {
	if len(req.GetData()) > maxWriteBytes {
		return nil, status.Error(codes.InvalidArgument, "file is too large to upload (1 MiB max)")
	}
	return s.writeBytes(req.GetSlug(), req.GetPath(), req.GetData())
}

func (s *Service) writeBytes(slug, p string, data []byte) (*pb.FileEntryResult, error) {
	if err := validateSlug(slug); err != nil {
		return nil, err
	}
	rel, err := requiredRel(p)
	if err != nil {
		return nil, err
	}
	r, err := s.openFiles(slug, true)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	li, missing := r.Lstat(rel)
	if missing == nil {
		if li.Mode()&os.ModeSymlink != 0 {
			return nil, status.Error(codes.InvalidArgument, "refusing to write through a symlink")
		}
		if li.IsDir() {
			return nil, status.Error(codes.InvalidArgument, "a folder already exists there")
		}
	}
	if err := mkdirOwned(r, path.Dir(rel)); err != nil {
		return nil, status.Errorf(codes.Internal, "mkdir: %v", err)
	}
	f, err := openRegular(r, rel, os.O_WRONLY|os.O_CREATE, 0o644)
	if errors.Is(err, errNotRegular) {
		return nil, status.Error(codes.InvalidArgument, "only a regular file can be written there")
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "write %s: %v", rel, err)
	}
	if err := refill(f, bytes.NewReader(data), int64(len(data))); err != nil {
		f.Close()
		return nil, status.Errorf(codes.Internal, "write %s: %v", rel, err)
	}
	if err := f.Close(); err != nil {
		return nil, status.Errorf(codes.Internal, "write %s: %v", rel, err)
	}
	if missing != nil {
		inheritOwner(r, rel)
	}
	return entryResult(r, rel)
}

func (s *Service) CreateDir(ctx context.Context, req *pb.CreateDirRequest) (*pb.FileEntryResult, error) {
	if err := validateSlug(req.GetSlug()); err != nil {
		return nil, err
	}
	rel, err := requiredRel(req.GetPath())
	if err != nil {
		return nil, err
	}
	r, err := s.openFiles(req.GetSlug(), true)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	if _, e := r.Lstat(rel); e == nil {
		return nil, status.Error(codes.AlreadyExists, "that path already exists")
	}
	if err := mkdirOwned(r, rel); err != nil {
		return nil, status.Errorf(codes.Internal, "mkdir %s: %v", rel, err)
	}
	return entryResult(r, rel)
}

func (s *Service) DeleteFile(ctx context.Context, req *pb.DeleteFileRequest) (*pb.DeleteFileResult, error) {
	if err := validateSlug(req.GetSlug()); err != nil {
		return nil, err
	}
	rel, err := normalizeRel(req.GetPath())
	if err != nil {
		return nil, err
	}
	if rel == "" {
		return nil, status.Error(codes.InvalidArgument, "cannot delete the project files root")
	}
	r, err := s.openFiles(req.GetSlug(), false)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	if err := r.RemoveAll(rel); err != nil {
		return nil, status.Errorf(codes.Internal, "delete: %v", err)
	}
	return &pb.DeleteFileResult{Ok: true}, nil
}

func (s *Service) RenameFile(ctx context.Context, req *pb.RenameFileRequest) (*pb.FileEntryResult, error) {
	if err := validateSlug(req.GetSlug()); err != nil {
		return nil, err
	}
	from, err := normalizeRel(req.GetPath())
	if err != nil {
		return nil, err
	}
	if from == "" {
		return nil, status.Error(codes.InvalidArgument, "cannot move the project files root")
	}
	to, err := requiredRel(req.GetNewPath())
	if err != nil {
		return nil, err
	}
	r, err := s.openFiles(req.GetSlug(), false)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	if _, e := r.Lstat(to); e == nil {
		return nil, status.Error(codes.AlreadyExists, "the destination already exists")
	}
	if err := mkdirOwned(r, path.Dir(to)); err != nil {
		return nil, status.Errorf(codes.Internal, "mkdir: %v", err)
	}
	if err := r.Rename(from, to); err != nil {
		return nil, status.Errorf(codes.Internal, "rename: %v", err)
	}
	return entryResult(r, to)
}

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

// inRoot names a normalized path for an os.Root, where the files dir itself is ".".
func inRoot(rel string) string {
	if rel == "" {
		return "."
	}
	return rel
}

func requiredRel(p string) (string, error) {
	rel, err := normalizeRel(p)
	if err == nil && rel == "" {
		err = status.Error(codes.InvalidArgument, "a path is required")
	}
	return rel, err
}

func entryResult(r *os.Root, rel string) (*pb.FileEntryResult, error) {
	st, err := r.Stat(rel)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "stat: %v", err)
	}
	kind := "file"
	size := st.Size()
	if st.IsDir() {
		kind = "dir"
		size = 0
	}
	return &pb.FileEntryResult{Entry: &pb.FileEntry{
		Path:       rel,
		Name:       path.Base(rel),
		Kind:       kind,
		Size:       size,
		ModifiedAt: st.ModTime().UTC().Format(time.RFC3339Nano),
	}}, nil
}
