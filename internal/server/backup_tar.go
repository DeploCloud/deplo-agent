package server

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/dockercli"
	"github.com/DeploCloud/deplo-agent/internal/pace"
)

var volumeNamePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*$`)

func hasDotDot(p string) bool {
	for _, seg := range strings.Split(filepath.ToSlash(p), "/") {
		if seg == ".." {
			return true
		}
	}
	return false
}

func validateVolumeName(name string) error {
	if !volumeNamePattern.MatchString(name) || strings.Contains(name, "..") {
		return fmt.Errorf("unsafe volume name %q (must be a docker named volume, not a path)", name)
	}
	return nil
}

// addDirToTar archives all of root under prefix.
func addDirToTar(tw *tar.Writer, root, prefix string) error {
	_, err := addPathToTar(tw, root, ".", prefix)
	return err
}

// addPathToTar archives start, a folder or a file below root, and counts its files. It reads through an os.Root:
// an app's container can swap a file for a link mid-walk (AGT-03).
func addPathToTar(tw *tar.Writer, root, start, prefix string) (files int, err error) {
	r, err := os.OpenRoot(root)
	if err != nil {
		return 0, err
	}
	defer r.Close()
	baseUID, baseGID, _ := usernsRoot(context.Background())
	// The ids as a container sees them: the server that extracts may remap them differently, or not at all.
	owned := func(hdr *tar.Header, fi fs.FileInfo) *tar.Header {
		if st, ok := fi.Sys().(*syscall.Stat_t); ok {
			hdr.Uid, hdr.Gid = max(int(st.Uid)-baseUID, 0), max(int(st.Gid)-baseGID, 0)
		}
		return hdr
	}
	fsys := r.FS()
	err = fs.WalkDir(fsys, start, func(p string, d fs.DirEntry, err error) (ferr error) {
		// The app runs while its files are read: one it deletes meanwhile is not in the backup, and no reason to fail it.
		defer func() {
			if p != start && errors.Is(ferr, fs.ErrNotExist) {
				ferr = nil
			}
		}()
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		name := path.Join(prefix, p)
		switch {
		case info.IsDir():
			return tw.WriteHeader(owned(&tar.Header{
				Name:     name + "/",
				Mode:     int64(info.Mode().Perm()),
				Typeflag: tar.TypeDir,
				ModTime:  info.ModTime(),
			}, info))
		case info.Mode().IsRegular():
			f, err := openRegular(r, p, os.O_RDONLY, 0)
			if errors.Is(err, errNotRegular) {
				return nil
			}
			if err != nil {
				return err
			}
			defer f.Close()
			// The header comes from the open file, and exactly its size is copied: a file that grows or
			// shrinks while the app runs must not break the archive.
			fi, err := f.Stat()
			if err != nil {
				return err
			}
			hdr := owned(&tar.Header{
				Name:     name,
				Mode:     int64(fi.Mode().Perm()),
				Size:     fi.Size(),
				Typeflag: tar.TypeReg,
				ModTime:  fi.ModTime(),
			}, fi)
			if err := tw.WriteHeader(hdr); err != nil {
				return err
			}
			files++
			n, err := io.CopyN(tw, f, hdr.Size)
			if err == io.EOF {
				_, err = io.CopyN(tw, zeroReader{}, hdr.Size-n)
			}
			return err
		case info.Mode()&fs.ModeSymlink != 0:
			to, err := r.Readlink(p)
			if err != nil {
				return err
			}
			return tw.WriteHeader(owned(&tar.Header{
				Name:     name,
				Linkname: to,
				Mode:     0o777,
				Typeflag: tar.TypeSymlink,
				ModTime:  info.ModTime(),
			}, info))
		default:
			return nil
		}
	})
	return files, err
}

func addBytesToTar(tw *tar.Writer, name string, content []byte) error {
	if err := tw.WriteHeader(&tar.Header{
		Name:     name,
		Mode:     0o600,
		Size:     int64(len(content)),
		Typeflag: tar.TypeReg,
		ModTime:  time.Unix(0, 0),
	}); err != nil {
		return err
	}
	_, err := tw.Write(content)
	return err
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) { clear(p); return len(p), nil }

func extractToDir(root, rel string, hdr *tar.Header, r io.Reader) error {
	if hasDotDot(rel) {
		return fmt.Errorf("archive entry %q escapes the target dir", rel)
	}
	name := strings.TrimPrefix(filepath.Clean("/"+rel), "/")
	switch hdr.Typeflag {
	case tar.TypeDir, tar.TypeReg:
	case tar.TypeSymlink:
		if name == "" || !linkStaysInside(name, hdr.Linkname, false) {
			return nil
		}
	default:
		return nil
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return err
	}
	// The files dir is writable by the app's own containers: os.Root refuses any link out of it, race-free.
	dir, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer dir.Close()
	if hdr.Typeflag == tar.TypeDir {
		if name == "" {
			name = "."
		} else if err := dir.MkdirAll(name, 0o755); err != nil {
			return err
		}
		giveBack(dir, name, hdr)
		return nil
	}
	if parent := filepath.Dir(name); parent != "." {
		if err := dir.MkdirAll(parent, 0o755); err != nil {
			return err
		}
	}
	if hdr.Typeflag == tar.TypeSymlink {
		if err := dir.Symlink(hdr.Linkname, name); err != nil && !errors.Is(err, fs.ErrExist) {
			return err
		}
		lchownBack(dir, name, hdr)
		return nil
	}
	f, err := openRegular(dir, name, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, os.FileMode(hdr.Mode&0o777))
	if errors.Is(err, errNotRegular) {
		return fmt.Errorf("%s is not a regular file here, so it is not overwritten", name)
	}
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := io.Copy(f, r); err != nil {
		return err
	}
	giveBack(dir, name, hdr)
	return nil
}

// giveBack puts back who owns an extracted entry and its mode: an App that is not root writes its files by them.
func giveBack(dir *os.Root, name string, hdr *tar.Header) {
	lchownBack(dir, name, hdr)
	_ = dir.Chmod(name, os.FileMode(hdr.Mode&0o777))
}

// maxContainerID is the last id Docker maps: an uploaded archive must not name one outside, which is a user of the host.
const maxContainerID = 65535

func lchownBack(dir *os.Root, name string, hdr *tar.Header) {
	if hdr.Uid < 0 || hdr.Gid < 0 || hdr.Uid > maxContainerID || hdr.Gid > maxContainerID {
		return
	}
	uid, gid, _ := usernsRoot(context.Background())
	if uid, gid = uid+hdr.Uid, gid+hdr.Gid; uid != 0 || gid != 0 {
		_ = dir.Lchown(name, uid, gid)
	}
}

func wipeVolume(ctx context.Context, vol string) error {
	if err := validateVolumeName(vol); err != nil {
		return err
	}
	code, err := dockercli.Stream(ctx, restoreExtractTimeout, func(string) {}, nil,
		volumeHelperRun(ctx, "-v", vol+":/v", volumeHelperImage,
			// A glob that matches nothing already exits 0, so a non-zero exit is a file that stayed.
			"sh", "-c", `rm -rf /v/..?* /v/.[!.]* /v/* && [ -z "$(ls -A /v)" ]`)...)
	if err != nil {
		return err
	}
	if code != 0 {
		return fmt.Errorf("the volume could not be emptied (exit %d)", code)
	}
	return nil
}

func parseEnvFile(s string) map[string]string {
	out := map[string]string{}
	for _, line := range strings.Split(s, "\n") {
		line = strings.TrimRight(line, "\r")
		if line == "" {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		out[k] = v
	}
	return out
}

// ponytail: one deadline sized for the largest archive at the pace floor; an idle timeout if a stuck helper must die sooner.
const restoreExtractTimeout = 10*time.Minute + time.Duration(maxProjectRestoreBytes/pace.Floor)*time.Second

type volumeStreams struct {
	ctx     context.Context
	writers map[string]*volumeWriter
}

type volumeWriter struct {
	pw   *io.PipeWriter
	tw   *tar.Writer
	done chan error
}

func newVolumeStreams(ctx context.Context, vols []string) *volumeStreams {
	vs := &volumeStreams{ctx: ctx, writers: map[string]*volumeWriter{}}
	for _, vol := range vols {
		if vol == "" || vs.writers[vol] != nil {
			continue
		}
		pr, pw := io.Pipe()
		w := &volumeWriter{pw: pw, tw: tar.NewWriter(pw), done: make(chan error, 1)}
		go func(v string, reader *io.PipeReader) {
			code, err := dockercli.PipeIn(ctx, restoreExtractTimeout, reader, nil,
				volumeHelperRun(ctx, "-i", "-v", v+":/v", volumeHelperImage,
					"tar", "-C", "/v", "-xf", "-")...)
			if err == nil && code != 0 {
				err = fmt.Errorf("volume extract exited %d", code)
			}
			_ = reader.CloseWithError(err)
			w.done <- err
		}(vol, pr)
		vs.writers[vol] = w
	}
	return vs
}

func (vs *volumeStreams) writerFor(vol string) (*tar.Writer, bool) {
	w, ok := vs.writers[vol]
	if !ok {
		return nil, false
	}
	return w.tw, true
}

func (vs *volumeStreams) finish(e *rsEmitter) error {
	var firstErr error
	for vol, w := range vs.writers {
		if err := w.tw.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		if err := w.pw.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		if err := <-w.done; err != nil {
			e.log("warn", fmt.Sprintf("volume %q: %v", vol, err))
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (vs *volumeStreams) closeAll() {
	for _, w := range vs.writers {
		_ = w.pw.CloseWithError(io.ErrClosedPipe)
	}
}
