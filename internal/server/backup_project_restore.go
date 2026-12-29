package server

import (
	"archive/tar"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

func (s *Service) restoreProject(ctx context.Context, p *pb.ProjectDescriptor, src *artifactSource, e *rsEmitter) {
	if p == nil || p.GetSlug() == "" {
		e.result(false, "project restore request missing descriptor / slug")
		return
	}
	slug := p.GetSlug()
	if err := validateSlug(slug); err != nil {
		e.result(false, err.Error())
		return
	}
	e.log("info", fmt.Sprintf("Restoring project %q from %s", slug, src.label))

	if !src.integrityProven {
		e.log("info", "Reading the whole backup before restoring it")
		if err := checkProjectArchive(ctx, src); err != nil {
			e.result(false, "this backup is damaged or incomplete, so nothing was changed: "+err.Error())
			return
		}
	}

	// Held to the end, so a deploy's compose up never meets half-restored volumes.
	defer s.lockStack(slug)()
	stackGone, err := archivedStackGone(ctx, p, src)
	if err != nil {
		e.result(false, "nothing was changed: "+err.Error())
		return
	}
	e.log("info", "Stopping the stack")
	if err := s.stopForRestore(ctx, slug); err != nil {
		e.result(false, err.Error())
		return
	}

	rd, closeSrc, oerr := src.open(ctx)
	if oerr != nil {
		e.result(false, statusMessage(oerr))
		return
	}
	defer closeSrc()

	// From the wipe on, only finishing keeps the data: a dropped panel link must not stop it halfway.
	ctx = context.WithoutCancel(ctx)
	// A backup of ours is as big as its App: only an archive nobody vouches for has a limit, and it was read whole above.
	budget := int64(maxProjectRestoreBytes)
	if src.integrityProven {
		budget = math.MaxInt64
	}
	snapshot, err := s.unpackProjectArchive(ctx, slug, p.GetVolumeNames(), &budgetReader{r: rd, budget: budget}, e)
	if err != nil {
		e.result(false, err.Error())
		return
	}

	if verr := src.verify(); verr != nil {
		e.result(false, statusMessage(verr))
		return
	}

	if stackGone {
		e.log("warn", "The images this backup ran on are no longer on this server, so its data comes back under the version deployed now")
		snapshot = projectSnapshot{sourceFolders: snapshot.sourceFolders}
	}
	rr := restoreConfig(slug, p, snapshot, src.integrityProven, src.configUntrusted)
	if own, _ := s.sourceFolders(slug, rr.ComposeYaml); len(own) > 0 && !snapshot.sourceFolders {
		e.log("info", "Left the app's ./ folders as they are: this backup does not hold them")
	}
	if rr.ComposeYaml == "" {
		e.log("warn", "No compose snapshot in the archive; leaving the stack stopped")
		e.result(true, "")
		return
	}
	e.log("info", "Re-applying the backed-up stack configuration")
	res, rerr := s.rerouteLocked(ctx, rr)
	if rerr != nil {
		e.result(false, "restart stack: "+rerr.Error())
		return
	}
	if !res.GetOk() {
		e.result(false, "restart stack: "+res.GetError())
		return
	}
	e.log("info", "Restore complete; stack restarted")
	e.result(true, "")
}

// archivedStackGone says the stack in the archive cannot start again: an image Deplo built is removed some releases
// later, and no registry has it. The one the panel sent then runs instead, and must be able to.
func archivedStackGone(ctx context.Context, p *pb.ProjectDescriptor, src *artifactSource) (bool, error) {
	own, gone := p.GetComposeYaml(), ""
	if src.integrityProven || own == "" && !src.configUntrusted {
		archived, err := archivedCompose(ctx, src)
		if err != nil {
			return false, fmt.Errorf("this backup could not be read: %w", err)
		}
		if gone, err = goneBuiltImage(ctx, archived); err != nil || archived != "" && gone == "" {
			return false, err
		}
	}
	ownGone, err := goneBuiltImage(ctx, own)
	if err != nil {
		return false, err
	}
	if ownGone != "" || gone != "" && own == "" {
		return false, fmt.Errorf("the image %s is no longer on this server, so the app could not start again. Deploy the app, then restore this backup",
			cmp.Or(ownGone, gone))
	}
	return gone != "", nil
}

// archivedCompose reads the stack file alone out of an archive; one from an older agent has it at the end.
func archivedCompose(ctx context.Context, src *artifactSource) (string, error) {
	rd, closeSrc, err := src.open(ctx)
	if err != nil {
		return "", err
	}
	defer closeSrc()
	for tr := tar.NewReader(rd); ; {
		hdr, err := tr.Next()
		if err == io.EOF {
			return "", nil
		}
		if err != nil {
			return "", err
		}
		if filepath.ToSlash(hdr.Name) == "snapshot/compose.yml" {
			b, err := readSnapshotEntry(tr, hdr.Name)
			return string(b), err
		}
	}
}

// goneBuiltImage is the first image of the stack that Deplo built and this server no longer has, "" when none is.
func goneBuiltImage(ctx context.Context, composeYaml string) (string, error) {
	var doc struct {
		Services map[string]struct {
			Image string `yaml:"image"`
		} `yaml:"services"`
	}
	_ = yaml.Unmarshal([]byte(composeYaml), &doc)
	for _, name := range slices.Sorted(maps.Keys(doc.Services)) {
		ref := doc.Services[name].Image
		if !strings.HasPrefix(ref, "deplo/") {
			continue
		}
		if held, err := imageHeld(ctx, ref); err != nil {
			return "", fmt.Errorf("look for the image %s: %w", ref, err)
		} else if !held {
			return ref, nil
		}
	}
	return "", nil
}

func restoreConfig(
	slug string,
	p *pb.ProjectDescriptor,
	snap projectSnapshot,
	proven bool,
	untrusted bool,
) *pb.RerouteRequest {
	pick := func(fromArchive, fromControlPlane string) string {
		if proven && fromArchive != "" {
			return fromArchive
		}
		if fromControlPlane != "" {
			return fromControlPlane
		}
		if untrusted {
			return ""
		}
		return fromArchive
	}
	compose := retargetStackNetwork(pick(snap.compose, p.GetComposeYaml()), p.GetNetwork())

	env := p.GetEnvSnapshot()
	if proven && len(snap.env) > 0 {
		env = snap.env
	} else if len(env) == 0 && !untrusted {
		env = snap.env
	}

	mounts := p.GetMounts()
	if proven && len(snap.mounts) > 0 {
		mounts = snap.mounts
	} else if len(mounts) == 0 && !untrusted {
		mounts = snap.mounts
	}

	return &pb.RerouteRequest{
		Slug: slug, ComposeYaml: compose, Env: env, Mounts: mounts,
		Network: p.GetNetwork(),
	}
}

type projectSnapshot struct {
	compose string
	env     map[string]string
	mounts  []*pb.MountFile
	// sourceFolders: the archive held ./ folders of the working copy.
	sourceFolders bool
}

func readSnapshotEntry(tr io.Reader, name string) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(tr, maxSnapshotBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > maxSnapshotBytes {
		return nil, fmt.Errorf("snapshot entry %q exceeds the %d-byte limit", name, int64(maxSnapshotBytes))
	}
	return b, nil
}

// checkProjectArchive reads an unproven archive to its end, so a cut or damaged one fails before the wipe.
func checkProjectArchive(ctx context.Context, src *artifactSource) error {
	rd, closeSrc, err := src.open(ctx)
	if err != nil {
		return err
	}
	defer closeSrc()
	tr := tar.NewReader(&budgetReader{r: rd, budget: maxProjectRestoreBytes})
	for {
		if _, err := tr.Next(); err == io.EOF {
			break
		} else if err != nil {
			return err
		}
	}
	_, err = io.Copy(io.Discard, rd)
	return err
}

type budgetReader struct {
	r      io.Reader
	n      int64
	budget int64
}

func (b *budgetReader) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	b.n += int64(n)
	if b.n > b.budget {
		return n, fmt.Errorf("project archive exceeds the %d-byte restore limit", b.budget)
	}
	return n, err
}

func (s *Service) unpackProjectArchive(ctx context.Context, slug string, volumeNames []string, r io.Reader, e *rsEmitter) (projectSnapshot, error) {
	snap := projectSnapshot{env: map[string]string{}}

	for _, vol := range volumeNames {
		if vol == "" {
			continue
		}
		if err := validateVolumeName(vol); err != nil {
			return snap, err
		}
	}

	filesRoot, filesWiped := s.filesRoot(slug), false
	srcDir, srcWiped := s.srcDir(slug), []string{}

	vstreams := newVolumeStreams(ctx, volumeNames)
	defer vstreams.closeAll()

	wiped := map[string]bool{}
	var drops tarDrops
	tr := tar.NewReader(r)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return snap, fmt.Errorf("read archive: %w", err)
		}
		name := filepath.ToSlash(hdr.Name)
		switch {
		case strings.HasPrefix(name, "volumes/"):
			rest := strings.TrimPrefix(name, "volumes/")
			vol, inner, ok := strings.Cut(rest, "/")
			if !ok || inner == "" && hdr.Typeflag != tar.TypeDir {
				continue
			}
			w, ok := vstreams.writerFor(vol)
			if !ok {
				continue
			}
			if hasDotDot(inner) {
				return snap, fmt.Errorf("archive volume entry %q contains a path traversal", inner)
			}
			// Only what the backup holds: a volume the App got since has its only copy here.
			if !wiped[vol] {
				e.log("info", "Wiping volume "+vol)
				if err := wipeVolume(ctx, vol); err != nil {
					return snap, fmt.Errorf("wipe volume %q: %w", vol, err)
				}
				wiped[vol] = true
			}
			switch hdr.Typeflag {
			case tar.TypeReg, tar.TypeDir:
			case tar.TypeSymlink, tar.TypeLink:
				if !linkStaysInside(inner, hdr.Linkname, hdr.Typeflag == tar.TypeLink) {
					drops.add(inner, true)
					continue
				}
			default:
				drops.add(inner, false)
				continue
			}
			// The volume's own folder keeps the owner its App writes with.
			if hdr.Name = inner; inner == "" {
				hdr.Name = "./"
			}
			if err := w.WriteHeader(hdr); err != nil {
				return snap, fmt.Errorf("write volume entry: %w", err)
			}
			if hdr.Typeflag == tar.TypeReg {
				if _, err := io.Copy(w, tr); err != nil {
					return snap, fmt.Errorf("write volume data: %w", err)
				}
			}
		case strings.HasPrefix(name, "files/"):
			rel := strings.TrimPrefix(name, "files/")
			// Like a volume: files this backup does not hold have their only copy here.
			if !filesWiped {
				if err := os.RemoveAll(filesRoot); err != nil {
					return snap, fmt.Errorf("wipe files dir: %w", err)
				}
				filesWiped = true
			}
			if link := hdr.Typeflag == tar.TypeSymlink || hdr.Typeflag == tar.TypeLink; link && !linkStaysInside(rel, hdr.Linkname, hdr.Typeflag == tar.TypeLink) {
				drops.add(rel, true)
				continue
			}
			if err := extractToDir(filesRoot, rel, hdr, tr); err != nil {
				return snap, fmt.Errorf("extract files: %w", err)
			}
		case strings.HasPrefix(name, "src/"):
			rel := path.Clean(strings.TrimPrefix(name, "src/"))
			if hasDotDot(rel) || path.IsAbs(rel) {
				return snap, fmt.Errorf("archive folder entry %q contains a path traversal", name)
			}
			// Each archived folder opens with its own entry, so an entry in none of those before is the next one.
			if !insideAny(srcWiped, rel) {
				e.log("info", "Wiping the app's folder ./"+rel)
				if err := wipeSourceFolder(srcDir, rel); err != nil {
					return snap, fmt.Errorf("wipe the app's folder %q: %w", rel, err)
				}
				srcWiped = append(srcWiped, rel)
				snap.sourceFolders = true
			}
			if link := hdr.Typeflag == tar.TypeSymlink || hdr.Typeflag == tar.TypeLink; link && !linkStaysInside(rel, hdr.Linkname, hdr.Typeflag == tar.TypeLink) {
				drops.add(rel, true)
				continue
			}
			if err := extractToDir(srcDir, rel, hdr, tr); err != nil {
				return snap, fmt.Errorf("extract the app's folder: %w", err)
			}
		case name == "snapshot/compose.yml":
			b, err := readSnapshotEntry(tr, name)
			if err != nil {
				return snap, err
			}
			snap.compose = string(b)
		case name == "snapshot/env.json":
			b, err := readSnapshotEntry(tr, name)
			if err != nil {
				return snap, err
			}
			if err := json.Unmarshal(b, &snap.env); err != nil {
				return snap, fmt.Errorf("read the backed-up variables: %w", err)
			}
		// An archive from before env.json: its values lost their line breaks when they were written.
		case name == "snapshot/env":
			b, err := readSnapshotEntry(tr, name)
			if err != nil {
				return snap, err
			}
			snap.env = parseEnvFile(string(b))
		case strings.HasPrefix(name, "snapshot/mounts/"):
			b, err := readSnapshotEntry(tr, name)
			if err != nil {
				return snap, err
			}
			snap.mounts = append(snap.mounts, &pb.MountFile{
				Path:    strings.TrimPrefix(name, "snapshot/mounts/"),
				Content: string(b),
			})
		}
	}

	if err := vstreams.finish(e); err != nil {
		return snap, err
	}
	for _, vol := range volumeNames {
		if vol != "" && !wiped[vol] {
			e.log("info", "Left volume "+vol+" as it is: this backup does not hold it")
		}
	}
	if left, _ := os.ReadDir(filesRoot); !filesWiped && len(left) > 0 {
		e.log("info", "Left the app's files as they are: this backup does not hold them")
	}
	if n := drops.links + drops.special; n > 0 {
		e.log("warn", fmt.Sprintf("Left out %d links or special files that cannot be put back: %s", n, strings.Join(drops.names, ", ")))
	}
	return snap, nil
}

func retargetStackNetwork(composeYaml, network string) string {
	if composeYaml == "" || network == "" {
		return composeYaml
	}
	lines := strings.Split(composeYaml, "\n")
	inNetworks := false
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if line != "" && !strings.HasPrefix(line, " ") && !strings.HasPrefix(line, "\t") {
			inNetworks = trimmed == "networks:"
			continue
		}
		if !inNetworks || !strings.HasPrefix(trimmed, "name:") {
			continue
		}
		value := strings.TrimSpace(strings.TrimPrefix(trimmed, "name:"))
		value = strings.Trim(value, `"'`)
		if !dockercli.IsTenantNetwork(value) || value == network {
			continue
		}
		indent := line[:len(line)-len(strings.TrimLeft(line, " \t"))]
		lines[i] = indent + "name: " + network
	}
	return strings.Join(lines, "\n")
}
