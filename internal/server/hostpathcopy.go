package server

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
	"github.com/DeploCloud/deplo-agent/internal/room"
)

var deniedHostRoots = []string{
	"/", "/bin", "/boot", "/dev", "/etc", "/home", "/lib", "/lib32", "/lib64",
	"/media", "/mnt", "/opt", "/proc", "/root", "/run", "/sbin", "/srv", "/sys",
	"/tmp", "/usr", "/var", "/var/lib", "/var/lib/docker", "/var/run",
}

// Whole subtrees no service keeps its data in: the OS, the container runtime and Deplo itself.
var deniedHostSubtrees = []string{
	"/proc", "/sys", "/dev", "/run", "/var/run", "/boot", "/bin", "/sbin",
	"/lib", "/lib32", "/lib64", "/libx32", "/usr", "/etc", "/root",
	"/var/lib/docker", "/var/lib/containerd", "/var/lib/deplo-agent", "/var/spool",
	"/opt/deplo", "/data/stacks", "/data/backups",
}

// A platform a migration leaves keeps its apps' data under /etc/<platform>.
var allowedHostSubtrees = []string{"/etc/dokploy"}

// An app may keep data in a home folder, never its owner's credentials (nor the whole home, which holds them).
var homeCredentialDirs = []string{".ssh", ".gnupg", ".docker", ".kube", ".aws"}

func (s *Service) validateHostPath(p string) (string, error) {
	if strings.TrimSpace(p) == "" {
		return "", status.Error(codes.InvalidArgument, "no path given")
	}
	if !filepath.IsAbs(p) {
		return "", status.Errorf(codes.InvalidArgument, "host path %q is not absolute", p)
	}
	if hasDotDot(p) {
		return "", status.Errorf(codes.InvalidArgument, "host path %q climbs out of itself", p)
	}
	clean := filepath.Clean(p)
	if err := s.refuseSystemPath(clean); err != nil {
		return "", err
	}
	real, err := resolveHostPath(clean)
	if err != nil {
		return "", status.Errorf(codes.InvalidArgument, "host path %q cannot be resolved: %v", p, err)
	}
	if real != clean {
		if err := s.refuseSystemPath(real); err != nil {
			return "", err
		}
	}
	// An app's files are its containers' to write: a link there must not reach another app's files.
	cs, _, cin := s.filesSlug(clean)
	rs, _, rin := s.filesSlug(real)
	if cin != rin || cs != rs || (cin && validateSlug(cs) != nil) {
		return "", status.Errorf(codes.PermissionDenied, "host path %q leads out of the app's files it names", p)
	}
	return real, nil
}

// filesSlug names the app whose files hold p and p's path inside them; ok is false outside every app's files.
func (s *Service) filesSlug(p string) (slug, rel string, ok bool) {
	if !filepath.IsAbs(s.stackDir) {
		return "", "", false
	}
	base := filepath.Join(s.stackDir, "files")
	for _, b := range []string{base, canonicalRoot(base)} {
		if rest, in := strings.CutPrefix(p, b+"/"); in {
			slug, rel, _ = strings.Cut(rest, "/")
			return slug, rel, true
		}
	}
	return "", "", false
}

// ownHostDirs are this agent's configured directories, wherever the install put them.
func (s *Service) ownHostDirs() []string {
	var out []string
	for _, d := range []string{s.stackDir, s.managedStoreRoot(), filepath.Join(s.dataBase, "tools"), s.agentDir} {
		if filepath.IsAbs(d) {
			out = append(out, filepath.Clean(d))
		}
	}
	return out
}

func (s *Service) refuseSystemPath(clean string) error {
	allowed := allowedHostSubtrees
	if filepath.IsAbs(s.stackDir) {
		allowed = append([]string{filepath.Join(s.stackDir, "files")}, allowed...)
	}
	for _, root := range allowed {
		if strings.HasPrefix(clean, root+"/") {
			return nil
		}
	}
	for _, root := range deniedHostRoots {
		if clean == root {
			return status.Errorf(
				codes.PermissionDenied,
				"%q is a system directory and is not something Deplo will copy", clean,
			)
		}
	}
	for _, root := range slices.Concat(deniedHostSubtrees, s.ownHostDirs()) {
		if clean == root || strings.HasPrefix(clean, root+"/") {
			return status.Errorf(
				codes.PermissionDenied,
				"%q is under %s, which is never a service's own data", clean, root,
			)
		}
	}
	if rest, ok := strings.CutPrefix(clean, "/home/"); ok {
		parts := strings.SplitN(rest, "/", 3)
		if len(parts) == 1 || slices.Contains(homeCredentialDirs, parts[1]) {
			return status.Errorf(
				codes.PermissionDenied,
				"%q holds a user's sign-in keys and is not something Deplo will copy", clean,
			)
		}
	}
	return nil
}

func resolveHostPath(p string) (string, error) {
	cur, rest := p, ""
	for {
		real, err := filepath.EvalSymlinks(cur)
		if err == nil {
			return filepath.Join(real, rest), nil
		}
		if !os.IsNotExist(err) {
			return "", err
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return p, nil
		}
		rest = filepath.Join(filepath.Base(cur), rest)
		cur = parent
	}
}

// ExportHostPath tars a host directory out of this machine, gzipped, as raw byte chunks - the same producer as ExportVolume, with a bind mount in place of the named volume.
func (s *Service) ExportHostPath(
	req *pb.ExportHostPathRequest,
	stream pb.Agent_ExportHostPathServer,
) error {
	path, err := s.validateHostPath(req.GetPath())
	if err != nil {
		return err
	}
	info, statErr := os.Stat(path)
	if statErr != nil {
		return status.Errorf(codes.NotFound, "no such directory on this host: %s", path)
	}
	mount, dir, entry := path, "/v", "."
	if !info.IsDir() {
		if !req.GetAllowFile() {
			return status.Errorf(codes.InvalidArgument, "%s is a file, not a directory", path)
		}
		mount, entry = filepath.Dir(path), filepath.Base(path)
		if err := s.refuseSystemPath(mount); err != nil {
			return err
		}
	}
	// In an app's files the helper mounts their root and walks in, so a link swapped in resolves in the helper.
	if slug, rel, ok := s.filesSlug(path); ok {
		mount, dir = s.filesRoot(slug), filepath.Join("/v", rel)
		if !info.IsDir() {
			dir = filepath.Dir(dir)
		}
	}

	ctx := stream.Context()
	cw := &chunkWriter{send: func(b []byte) error {
		return stream.Send(&pb.VolumeChunk{Frame: &pb.VolumeChunk_Data{Data: b}})
	}}
	gz, _ := gzip.NewWriterLevel(cw, gzip.BestSpeed)

	code, runErr := dockercli.PipeOut(ctx, volumeCopyTimeout, gz, nil,
		volumeHelperRun(ctx, append(hostUserns(usernsRemapped(ctx)), "-v", mount+":/v:ro", volumeHelperImage,
			"tar", "-C", dir, "-cf", "-", entry)...)...)
	if cerr := gz.Close(); cerr != nil && runErr == nil {
		return fmt.Errorf("export host path %q: finish gzip: %w", path, cerr)
	}
	if cw.err != nil {
		return cw.err
	}
	if runErr != nil {
		return fmt.Errorf("export host path %q: %w", path, runErr)
	}
	if code != 0 {
		return fmt.Errorf("export host path %q: tar exited %d", path, code)
	}
	return nil
}

// ImportHostPath is the destination half: header first (target dir + wipe flag), then the gzipped tar.
func (s *Service) ImportHostPath(stream pb.Agent_ImportHostPathServer) error {
	ctx := stream.Context()

	first, err := stream.Recv()
	if err != nil {
		return fmt.Errorf("import host path: read header: %w", err)
	}
	hdr := first.GetHeader()
	if hdr == nil {
		return sendHostPathResult(stream, false, 0, "", "first message must carry a header (path)")
	}
	path, verr := s.validateHostPath(hdr.GetPath())
	if verr != nil {
		return sendHostPathResult(stream, false, 0, "", verr.Error())
	}
	isFile := hdr.GetFile()
	place, perr := s.importPlace(path, isFile)
	if perr != nil {
		return sendHostPathResult(stream, false, 0, "", perr.Error())
	}
	defer place.close()

	pr, pw := io.Pipe()
	done := make(chan error, 1)
	helper := importHelperName()
	go func() {
		code, perr := dockercli.PipeIn(ctx, volumeCopyTimeout, pr, nil,
			volumeHelperRun(ctx, append(hostUserns(usernsRemapped(ctx)), "-i", "--name", helper, "-v", place.mount+":/v",
				volumeHelperImage, "tar", "-C", place.into, "-xf", "-")...)...)
		if perr == nil && code != 0 {
			perr = fmt.Errorf("host path extract exited %d", code)
		}
		_ = pr.CloseWithError(perr)
		done <- perr
	}()

	gz, gzErr := newSanitizingGunzipPump(pw)
	if gzErr != nil {
		_ = pw.CloseWithError(gzErr)
		<-done
		return sendHostPathResult(stream, false, 0, "",
			fmt.Sprintf("import host path %q: %v", path, gzErr))
	}

	var recvErr, wipeErr error
	var received, looked int64
	digest := sha256.New()
	wiped := false
	for {
		msg, rerr := stream.Recv()
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			recvErr = rerr
			break
		}
		if data := msg.GetData(); len(data) > 0 {
			if hdr.GetWipeFirst() && !isFile && !wiped {
				if werr := place.wipe(); werr != nil {
					wipeErr = werr
					break
				}
				wiped = true
			}
			if received == 0 || received-looked >= room.Step/4 {
				looked = received
				if err := room.CheckDir(place.mount); err != nil {
					recvErr = err
					break
				}
			}
			received += int64(len(data))
			digest.Write(data)
			if _, werr := gz.Write(data); werr != nil {
				recvErr = werr
				break
			}
		}
	}

	gzCloseErr := gz.Close()
	_ = pw.Close()
	extractErr := <-done

	failure := ""
	switch {
	case wipeErr != nil:
		failure = fmt.Sprintf("empty target %q: %v", path, wipeErr)
	case recvErr != nil:
		failure = fmt.Sprintf("import host path %q: receive: %v", path, recvErr)
	case gzCloseErr != nil:
		failure = fmt.Sprintf("import host path %q: decompress: %v", path, gzCloseErr)
	case extractErr != nil:
		failure = fmt.Sprintf("import host path %q: extract: %v", path, extractErr)
	case received == 0:
		failure = fmt.Sprintf("import host path %q: the source sent no data", path)
	}
	if failure != "" {
		if wiped || wipeErr != nil {
			failure += abandonImport(helper, func(context.Context) error {
				return place.wipe()
			})
		}
		return stream.SendAndClose(importResult(false, 0, "", failure, &gz.drops))
	}
	if isFile {
		if mvErr := place.move(); mvErr != nil {
			return sendHostPathResult(stream, false, 0, "",
				fmt.Sprintf("import host path %q: %v", path, mvErr))
		}
	}
	return stream.SendAndClose(
		importResult(true, received, hex.EncodeToString(digest.Sum(nil)), "", &gz.drops))
}

// importPlace is where an import lands. The helper binds mount at /v and extracts into into; every
// host-side step goes through root, so a link in an app's files never leads one out of them.
type importPlace struct {
	root        *os.Root
	mount, into string
	dir         string // in root: what wipe-first empties
	staging     string // in root, a file import: the folder tar fills, then file is replaced from it
	file        string
}

func (s *Service) importPlace(target string, isFile bool) (*importPlace, error) {
	top, rel := target, "."
	if slug, inner, ok := s.filesSlug(target); ok {
		top, rel = s.filesRoot(slug), inRoot(inner)
	} else if isFile {
		top, rel = filepath.Dir(target), filepath.Base(target)
		if err := s.refuseSystemPath(top); err != nil {
			return nil, err
		}
	}
	dir := rel
	if isFile {
		if rel == "." {
			return nil, fmt.Errorf("%s is an app's files folder, not a file", target)
		}
		dir = filepath.Dir(rel)
	}
	if err := os.MkdirAll(top, 0o755); err != nil {
		return nil, fmt.Errorf("create %s: %v", top, err)
	}
	root, err := os.OpenRoot(top)
	if err != nil {
		return nil, err
	}
	if err := root.MkdirAll(dir, 0o755); err != nil {
		root.Close()
		return nil, fmt.Errorf("create %s: %v", target, err)
	}
	p := &importPlace{root: root, mount: top, into: filepath.Join("/v", dir), dir: dir}
	if isFile {
		p.staging, p.file = filepath.Join(dir, "."+importHelperName()), rel
		if err := root.Mkdir(p.staging, 0o700); err != nil {
			root.Close()
			return nil, fmt.Errorf("create a staging directory beside %s: %v", target, err)
		}
		p.into = filepath.Join("/v", p.staging)
	}
	return p, nil
}

func (p *importPlace) wipe() error {
	d, err := p.root.Open(p.dir)
	if err != nil {
		return err
	}
	entries, err := d.ReadDir(-1)
	d.Close()
	if err != nil {
		return err
	}
	for _, e := range entries {
		if err := p.root.RemoveAll(filepath.Join(p.dir, e.Name())); err != nil {
			return err
		}
	}
	return nil
}

func (p *importPlace) move() error {
	d, err := p.root.Open(p.staging)
	if err != nil {
		return err
	}
	entries, err := d.ReadDir(-1)
	d.Close()
	if err != nil {
		return err
	}
	if len(entries) != 1 {
		return fmt.Errorf("expected one file in the archive, got %d", len(entries))
	}
	if entries[0].IsDir() {
		return fmt.Errorf("%s is a directory, and %s names a file", entries[0].Name(), p.file)
	}
	if err := p.root.RemoveAll(p.file); err != nil {
		return err
	}
	return p.root.Rename(filepath.Join(p.staging, entries[0].Name()), p.file)
}

func (p *importPlace) close() {
	if p.staging != "" {
		_ = p.root.RemoveAll(p.staging)
	}
	p.root.Close()
}

func sendHostPathResult(
	stream pb.Agent_ImportHostPathServer,
	ok bool,
	bytesWritten int64,
	sha256Hex string,
	errMsg string,
) error {
	return stream.SendAndClose(importResult(ok, bytesWritten, sha256Hex, errMsg, nil))
}
