package server

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"path"
	"path/filepath"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
	"github.com/DeploCloud/deplo-agent/internal/room"
)

const volumeCopyTimeout = 6 * time.Hour

const chunkBytes = 1 << 20

const volumeExistsTimeout = 15 * time.Second

const importCleanupTimeout = 6 * time.Minute

func abandonImport(helper string, empty func(context.Context) error) string {
	ctx, cancel := context.WithTimeout(context.Background(), importCleanupTimeout)
	defer cancel()
	if helper != "" {
		_, _ = dockercli.Run(ctx, 30*time.Second, "rm", "-f", helper)
	}
	if err := empty(ctx); err != nil {
		return fmt.Sprintf(" (the destination is INCOMPLETE: it could not be emptied either: %v)", err)
	}
	return " (the destination was emptied: nothing of this copy was kept)"
}

func importHelperName() string {
	return fmt.Sprintf("deplo-import-%d", time.Now().UnixNano())
}

// ExportVolume tars a named volume from a read-only helper container, gzips it, and streams it out as raw byte chunks.
func (s *Service) ExportVolume(req *pb.ExportVolumeRequest, stream pb.Agent_ExportVolumeServer) error {
	vol := req.GetVolumeName()
	if err := validateVolumeName(vol); err != nil {
		return fmt.Errorf("export volume: %w", err)
	}
	return exportVolumeTo(stream.Context(), vol, func(b []byte) error {
		return stream.Send(&pb.VolumeChunk{Frame: &pb.VolumeChunk_Data{Data: b}})
	})
}

// exportVolumeTo is ExportVolume's work, the gzipped tar handed to send a chunk at a time.
func exportVolumeTo(ctx context.Context, vol string, send func([]byte) error) error {
	if err := assertVolumeExists(ctx, vol); err != nil {
		return err
	}

	cw := &chunkWriter{send: send}
	gz, _ := gzip.NewWriterLevel(cw, gzip.BestSpeed)

	code, err := dockercli.PipeOut(ctx, volumeCopyTimeout, gz, nil,
		volumeHelperRun(ctx, "-v", vol+":/v:ro", volumeHelperImage,
			"tar", "-C", "/v", "-cf", "-", ".")...)
	if cerr := gz.Close(); cerr != nil && err == nil {
		return fmt.Errorf("export volume %q: finish gzip: %w", vol, cerr)
	}
	if cw.err != nil {
		return cw.err
	}
	if err != nil {
		return fmt.Errorf("export volume %q: %w", vol, err)
	}
	if code != 0 {
		return fmt.Errorf("export volume %q: tar exited %d", vol, code)
	}
	return nil
}

func assertVolumeExists(ctx context.Context, vol string) error {
	res, err := dockercli.Run(ctx, volumeExistsTimeout, "volume", "inspect", vol)
	if err != nil {
		return status.Errorf(codes.Unavailable, "docker is not reachable on this host: %v", err)
	}
	if res.Code != 0 {
		return status.Errorf(
			codes.NotFound,
			"no volume named %q on this host - nothing to export (docker: %s)",
			vol, strings.TrimSpace(res.Stderr),
		)
	}
	return nil
}

type chunkWriter struct {
	send func([]byte) error
	err  error
}

func (w *chunkWriter) Write(p []byte) (int, error) {
	if w.err != nil {
		return 0, w.err
	}
	total := 0
	for len(p) > 0 {
		n := min(len(p), chunkBytes)
		buf := bytes.Clone(p[:n])
		if err := w.send(buf); err != nil {
			w.err = err
			return total, err
		}
		total += n
		p = p[n:]
	}
	return total, nil
}

// ImportVolume is the destination half: the FIRST client message carries the target volume name + wipe flag; every following message carries a slice of the gzipped tar.
func (s *Service) ImportVolume(stream pb.Agent_ImportVolumeServer) error {
	ctx := stream.Context()

	first, err := stream.Recv()
	if err != nil {
		return fmt.Errorf("import volume: read header: %w", err)
	}
	hdr := first.GetHeader()
	if hdr == nil {
		return stream.SendAndClose(importResult(false, 0, "", "first message must carry a header (volume name)", nil))
	}
	return stream.SendAndClose(importVolumeFrom(ctx, hdr, func() ([]byte, error) {
		msg, err := stream.Recv()
		return msg.GetData(), err
	}))
}

// importVolumeFrom is ImportVolume's work: next hands the gzipped tar a slice at a time, io.EOF at its end.
func importVolumeFrom(ctx context.Context, hdr *pb.VolumeChunk_Header, next func() ([]byte, error)) *pb.StackResult {
	vol := hdr.GetVolumeName()
	if err := validateVolumeName(vol); err != nil {
		return importResult(false, 0, "", fmt.Sprintf("import volume: %v", err), nil)
	}

	mount := ""
	return unpackImport(ctx, importTarget{
		kind: "volume", name: vol, bind: vol, into: "/v",
		disk: func() string {
			if mount == "" {
				mount = volumePath(ctx, vol)
			}
			return mount
		},
		links:     true,
		wipeFirst: hdr.GetWipeFirst(),
		wipe:      func(ctx context.Context) error { return wipeVolume(ctx, vol) },
		wiping:    fmt.Sprintf("wipe target volume %q", vol),
	}, next)
}

// importTarget is where an import unpacks: a volume or a host path.
type importTarget struct {
	kind, name string        // as messages call it
	bind       string        // what the helper mounts at /v
	into       string        // where in the helper tar extracts
	userns     []string      // the helper's user namespace flags
	disk       func() string // a path on the disk that must keep room; "" when docker cannot say
	links      bool          // keeps every symlink: only an App's own containers follow those of a volume
	wipeFirst  bool
	wipe       func(context.Context) error
	wiping     string // what a failed wipe is called
}

// unpackImport extracts the gzipped tar next hands over. The first data wipes the target, never the header alone, and
// a copy that fails after that leaves the target empty.
func unpackImport(ctx context.Context, t importTarget, next func() ([]byte, error)) *pb.StackResult {
	pr, pw := io.Pipe()
	done := make(chan error, 1)
	helper := importHelperName()
	go func() {
		code, err := dockercli.PipeIn(ctx, volumeCopyTimeout, pr, nil,
			volumeHelperRun(ctx, append(t.userns, "-i", "--name", helper, "-v", t.bind+":/v", volumeHelperImage,
				"tar", "-C", t.into, "-xf", "-")...)...)
		if err == nil && code != 0 {
			err = fmt.Errorf("%s extract exited %d", t.kind, code)
		}
		_ = pr.CloseWithError(err)
		done <- err
	}()

	gz := newSanitizingGunzipPump(pw, t.links)
	var recvErr, wipeErr error
	var received, looked int64
	digest := sha256.New()
	wiped := false
	for {
		data, err := next()
		if err == io.EOF {
			break
		}
		if err != nil {
			recvErr = err
			break
		}
		if len(data) == 0 {
			continue
		}
		if t.wipeFirst && !wiped {
			if wipeErr = t.wipe(ctx); wipeErr != nil {
				break
			}
			wiped = true
		}
		if received == 0 || received-looked >= room.Step/4 {
			looked = received
			if disk := t.disk(); disk != "" {
				if recvErr = room.CheckDir(disk); recvErr != nil {
					break
				}
			}
		}
		received += int64(len(data))
		digest.Write(data)
		if _, recvErr = gz.Write(data); recvErr != nil {
			break
		}
	}

	gzCloseErr := gz.Close()
	_ = pw.Close()
	extractErr := <-done

	what := fmt.Sprintf("import %s %q", t.kind, t.name)
	failure := ""
	switch {
	case wipeErr != nil:
		failure = fmt.Sprintf("%s: %v", t.wiping, wipeErr)
	case recvErr != nil:
		failure = fmt.Sprintf("%s: receive: %v", what, recvErr)
	case gzCloseErr != nil:
		failure = fmt.Sprintf("%s: decompress: %v", what, gzCloseErr)
	case extractErr != nil:
		failure = fmt.Sprintf("%s: extract: %v", what, extractErr)
	case received == 0:
		failure = what + ": the source sent no data"
	}
	if failure != "" {
		if wiped || wipeErr != nil {
			failure += abandonImport(helper, t.wipe)
		}
		return importResult(false, 0, "", failure, &gz.drops)
	}
	return importResult(true, received, hex.EncodeToString(digest.Sum(nil)), "", &gz.drops)
}

func newGunzipPump(dst io.Writer) *gunzipPump {
	return newTarPump(dst, func(dst io.Writer, src io.Reader, _ *tarDrops) error {
		_, err := io.Copy(dst, src)
		return err
	})
}

func newSanitizingGunzipPump(dst io.Writer, links bool) *gunzipPump {
	return newTarPump(dst, func(dst io.Writer, src io.Reader, drops *tarDrops) error {
		return sanitizeTar(dst, src, drops, links)
	})
}

func newTarPump(dst io.Writer, unpack func(io.Writer, io.Reader, *tarDrops) error) *gunzipPump {
	pr, pw := io.Pipe()
	gp := &gunzipPump{pw: pw, done: make(chan error, 1)}
	go func() {
		zr, err := gzip.NewReader(pr)
		if err != nil {
			_ = pr.CloseWithError(err)
			gp.done <- err
			return
		}
		cerr := unpack(dst, zr, &gp.drops)
		if zerr := zr.Close(); zerr != nil && cerr == nil {
			cerr = zerr
		}
		_ = pr.CloseWithError(cerr)
		gp.done <- cerr
	}()
	return gp
}

type tarDrops struct {
	links   int32
	special int32
	names   []string
}

const (
	droppedNamesMax = 5
	droppedNameMax  = 80
)

func (d *tarDrops) add(name string, link bool) {
	if link {
		d.links++
	} else {
		d.special++
	}
	if len(d.names) < droppedNamesMax {
		if len(name) > droppedNameMax {
			name = name[:droppedNameMax] + "~"
		}
		d.names = append(d.names, validText(name))
	}
}

// sanitizeTar copies an archive without what must not reach a disk; links keeps a symlink that points outside it.
func sanitizeTar(dst io.Writer, src io.Reader, drops *tarDrops, links bool) error {
	tw := tar.NewWriter(dst)
	tr := tar.NewReader(src)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if hasDotDot(hdr.Name) {
			return fmt.Errorf("archive entry %q contains a path traversal", hdr.Name)
		}
		switch hdr.Typeflag {
		case tar.TypeReg, tar.TypeDir:
		case tar.TypeSymlink, tar.TypeLink:
			hard := hdr.Typeflag == tar.TypeLink
			if (hard || !links) && !linkStaysInside(hdr.Name, hdr.Linkname, hard) {
				drops.add(hdr.Name, true)
				continue
			}
		default:
			drops.add(hdr.Name, false)
			continue
		}
		hdr.Mode &= 0o777
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if hdr.Typeflag == tar.TypeReg {
			if _, err := io.Copy(tw, tr); err != nil {
				return err
			}
		}
	}
	if _, err := io.Copy(io.Discard, src); err != nil {
		return err
	}
	return tw.Close()
}

func linkStaysInside(name, link string, hard bool) bool {
	if link == "" || strings.HasPrefix(link, "/") {
		return false
	}
	target := link
	if !hard {
		rel := strings.TrimPrefix(path.Clean(filepath.ToSlash(name)), "/")
		target = path.Join(path.Dir(rel), link)
	}
	return !hasDotDot(path.Clean(target))
}

type gunzipPump struct {
	pw    *io.PipeWriter
	done  chan error
	drops tarDrops
}

func (g *gunzipPump) Write(p []byte) (int, error) { return g.pw.Write(p) }

func (g *gunzipPump) Close() error {
	_ = g.pw.Close()
	return <-g.done
}

func importResult(ok bool, bytesWritten int64, sha256Hex, errMsg string, drops *tarDrops) *pb.StackResult {
	res := &pb.StackResult{
		Ok:           ok,
		Error:        errMsg,
		BytesWritten: bytesWritten,
		Sha256:       sha256Hex,
	}
	if drops != nil {
		res.DroppedLinks = drops.links
		res.DroppedSpecial = drops.special
		res.DroppedNames = drops.names
	}
	return res
}

// volumePath is where a volume's data sits on this host; empty when docker cannot say.
func volumePath(ctx context.Context, name string) string {
	res, err := dockercli.Run(ctx, volumeExistsTimeout, "volume", "inspect", "--format", "{{.Mountpoint}}", name)
	if err != nil || res.Code != 0 {
		return ""
	}
	return strings.TrimSpace(res.Stdout)
}
