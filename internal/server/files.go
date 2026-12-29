package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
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
