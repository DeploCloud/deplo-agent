package server

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

const imageCopyTimeout = 30 * time.Minute

const imageRemoveTimeout = 2 * time.Minute

var imageRefPattern = regexp.MustCompile(`^deplo/[a-zA-Z0-9][a-zA-Z0-9._-]*:[a-zA-Z0-9][a-zA-Z0-9._-]*$`)

func validateImageRef(ref string) error {
	if !imageRefPattern.MatchString(ref) || strings.Contains(ref, "..") {
		return fmt.Errorf("unsafe image ref %q (must be deplo/<name>:<tag>)", ref)
	}
	return nil
}

// ExportImage streams a locally built image out as a gzipped `docker save` archive, then optionally deletes it here.
func (s *Service) ExportImage(req *pb.ExportImageRequest, stream pb.Agent_ExportImageServer) error {
	ref := req.GetImageRef()
	if err := validateImageRef(ref); err != nil {
		return fmt.Errorf("export image: %w", err)
	}
	ctx := stream.Context()

	cw := &chunkWriter{send: func(b []byte) error {
		return stream.Send(&pb.ImageChunk{Frame: &pb.ImageChunk_Data{Data: b}})
	}}
	gz, gzErr := gzip.NewWriterLevel(cw, gzip.BestSpeed)
	if gzErr != nil {
		return fmt.Errorf("export image %q: gzip: %w", ref, gzErr)
	}

	code, err := dockercli.PipeOut(ctx, imageCopyTimeout, gz, nil, "save", ref)
	if cerr := gz.Close(); cerr != nil && err == nil {
		return fmt.Errorf("export image %q: finish gzip: %w", ref, cerr)
	}
	if cw.err != nil {
		return cw.err
	}
	if err != nil {
		return fmt.Errorf("export image %q: %w", ref, err)
	}
	if code != 0 {
		return fmt.Errorf("export image %q: docker save exited %d", ref, code)
	}

	if req.GetRemoveAfter() {
		_, _ = dockercli.Run(ctx, imageRemoveTimeout, "rmi", ref)
	}
	return nil
}

// ImportImage is the destination half: the FIRST client message carries the ref the stream is expected to hold, every following message a slice of the gzipped `docker save` archive.
func (s *Service) ImportImage(stream pb.Agent_ImportImageServer) error {
	ctx := stream.Context()

	first, err := stream.Recv()
	if err != nil {
		return fmt.Errorf("import image: read header: %w", err)
	}
	hdr := first.GetHeader()
	if hdr == nil {
		return sendImageResult(stream, false, "first message must carry a header (image ref)", 0, "")
	}
	ref := hdr.GetImageRef()
	if err := validateImageRef(ref); err != nil {
		return sendImageResult(stream, false, fmt.Sprintf("import image: %v", err), 0, "")
	}

	n, sum, err := loadImageArchive(ctx, ref, func(w io.Writer) error {
		for {
			msg, rerr := stream.Recv()
			if rerr == io.EOF {
				return nil
			}
			if rerr != nil {
				return rerr
			}
			if data := msg.GetData(); len(data) > 0 {
				if _, werr := w.Write(data); werr != nil {
					return werr
				}
			}
		}
	})
	if err != nil {
		return sendImageResult(stream, false, fmt.Sprintf("import image %q: %v", ref, err), n, sum)
	}
	return sendImageResult(stream, true, "", n, sum)
}

// loadImageArchive feeds a gzipped `docker save` archive to docker load and refuses one that carries any deplo/ tag but ref.
func loadImageArchive(ctx context.Context, ref string, feed func(w io.Writer) error) (int64, string, error) {
	imageLoadMu.Lock()
	defer imageLoadMu.Unlock()

	before, err := listImageTags(ctx)
	if err != nil {
		return 0, "", err
	}

	pr, pw := io.Pipe()
	tally := &countingHasher{h: sha256.New()}
	done := make(chan error, 1)
	said := &cappedBuffer{limit: 1 << 20}
	go func() {
		code, perr := dockercli.PipeThrough(ctx, imageCopyTimeout, pr, said, nil, "image", "load")
		if perr == nil && code != 0 {
			perr = fmt.Errorf("docker image load exited %d", code)
		}
		_ = pr.CloseWithError(perr)
		done <- perr
	}()

	recvErr := feed(writerFunc(func(p []byte) (int, error) { return tally.WriteTo(pw, p) }))
	_ = pw.Close()
	loadErr := <-done

	if recvErr != nil {
		return 0, "", fmt.Errorf("receive: %v", recvErr)
	}
	if loadErr != nil {
		return 0, "", fmt.Errorf("load: %v", loadErr)
	}

	after, err := listImageTags(ctx)
	if err != nil {
		return tally.n, tally.sum(), err
	}
	unexpected := unexpectedTags(before, after, ref)
	// Another App's build may have tagged its image meanwhile. An old-format archive's tags are not named, so there
	// every new tag counts.
	if named := loadedTags(said.String()); len(named) > 0 && !said.overflow {
		unexpected = slices.DeleteFunc(unexpected, func(tag string) bool { return !named[tag] })
	}
	if len(unexpected) > 0 {
		for _, tag := range unexpected {
			// A tag the archive moved goes back to the image it named; a new one goes.
			if was := before[tag]; was != "" {
				_, _ = dockercli.Run(ctx, imageRemoveTimeout, "tag", was, tag)
			} else {
				_, _ = dockercli.Run(ctx, imageRemoveTimeout, "rmi", tag)
			}
		}
		return tally.n, tally.sum(), fmt.Errorf("the archive also carried %s - refused and undone", strings.Join(unexpected, ", "))
	}
	if after[ref] == "" {
		return tally.n, tally.sum(), errors.New("the archive loaded but that tag is not present on this host")
	}
	return tally.n, tally.sum(), nil
}

// loadedTags are the tags `docker image load` says it took from the archive.
func loadedTags(out string) map[string]bool {
	tags := map[string]bool{}
	for _, line := range splitLines(out) {
		if tag, ok := strings.CutPrefix(line, "Loaded image: "); ok {
			tags[strings.TrimSpace(tag)] = true
		}
	}
	return tags
}

type writerFunc func(p []byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// unexpectedTags are the deplo/ tags the load added or moved to another image, but declared.
func unexpectedTags(before, after map[string]string, declared string) []string {
	var out []string
	for tag, id := range after {
		if tag == declared || before[tag] == id {
			continue
		}
		if !strings.HasPrefix(tag, "deplo/") {
			continue
		}
		out = append(out, tag)
	}
	sort.Strings(out)
	return out
}

var imageLoadMu sync.Mutex

// listImageTags maps every tag on this host to the image it names.
func listImageTags(ctx context.Context) (map[string]string, error) {
	res, err := dockercli.Run(ctx, imageRemoveTimeout, "image", "ls", "--no-trunc", "--format", "{{.Repository}}:{{.Tag}} {{.ID}}")
	if err != nil {
		return nil, fmt.Errorf("list images: %w", err)
	}
	if res.Code != 0 {
		return nil, fmt.Errorf("list images: docker image ls exited %d", res.Code)
	}
	tags := make(map[string]string)
	for _, line := range strings.Split(res.Stdout, "\n") {
		tag, id, ok := strings.Cut(strings.TrimSpace(line), " ")
		if !ok || strings.Contains(tag, "<none>") {
			continue
		}
		tags[tag] = id
	}
	return tags, nil
}

type countingHasher struct {
	h hash.Hash
	n int64
}

func (c *countingHasher) WriteTo(w io.Writer, p []byte) (int, error) {
	n, err := w.Write(p)
	if n > 0 {
		_, _ = c.h.Write(p[:n])
		c.n += int64(n)
	}
	return n, err
}

func (c *countingHasher) sum() string { return hex.EncodeToString(c.h.Sum(nil)) }

func sendImageResult(stream pb.Agent_ImportImageServer, ok bool, errMsg string, n int64, sum string) error {
	return stream.SendAndClose(&pb.StoreResult{Ok: ok, Error: errMsg, BytesWritten: n, Sha256: sum})
}
