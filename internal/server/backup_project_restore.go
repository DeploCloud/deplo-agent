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

// restoreConfig is the stack to bring back up: a proven archive's own, else what the panel sent, else the archive's
// unless it is untrusted.
func restoreConfig(slug string, p *pb.ProjectDescriptor, snap projectSnapshot, proven, untrusted bool) *pb.RerouteRequest {
	pick := func(fromArchive, fromControlPlane string) string {
		if proven && fromArchive != "" || fromControlPlane == "" && !untrusted {
			return fromArchive
		}
		return fromControlPlane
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

// projectUnpacker puts a project archive back entry by entry. Each volume and folder is wiped at its first entry: one
// the backup does not hold has its only copy here.
type projectUnpacker struct {
	e       *rsEmitter
	volumes *volumeStreams
	wiped   map[string]bool // volumes

	filesRoot  string
	filesWiped bool
	srcDir     string
	srcWiped   []string

	drops tarDrops
	snap  projectSnapshot
}

func (s *Service) unpackProjectArchive(ctx context.Context, slug string, volumeNames []string, r io.Reader, e *rsEmitter) (projectSnapshot, error) {
	u := &projectUnpacker{
		e: e, wiped: map[string]bool{}, filesRoot: s.filesRoot(slug), srcDir: s.srcDir(slug),
		snap: projectSnapshot{env: map[string]string{}},
	}
	for _, vol := range volumeNames {
		if vol == "" {
			continue
		}
		if err := validateVolumeName(vol); err != nil {
			return u.snap, err
		}
	}
	u.volumes = newVolumeStreams(ctx, volumeNames)
	defer u.volumes.closeAll()

	tr := tar.NewReader(r)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return u.snap, fmt.Errorf("read archive: %w", err)
		}
		if err := u.entry(ctx, hdr, tr); err != nil {
			return u.snap, err
		}
	}

	if err := u.volumes.finish(e); err != nil {
		return u.snap, err
	}
	for _, vol := range volumeNames {
		if vol != "" && !u.wiped[vol] {
			e.log("info", "Left volume "+vol+" as it is: this backup does not hold it")
		}
	}
	if left, _ := os.ReadDir(u.filesRoot); !u.filesWiped && len(left) > 0 {
		e.log("info", "Left the app's files as they are: this backup does not hold them")
	}
	if n := u.drops.links + u.drops.special; n > 0 {
		e.log("warn", fmt.Sprintf("Left out %d links or special files that cannot be put back: %s", n, strings.Join(u.drops.names, ", ")))
	}
	return u.snap, nil
}

func (u *projectUnpacker) entry(ctx context.Context, hdr *tar.Header, r io.Reader) error {
	kind, rest, ok := strings.Cut(filepath.ToSlash(hdr.Name), "/")
	if !ok {
		return nil
	}
	switch kind {
	case "volumes":
		return u.volumeEntry(ctx, rest, hdr, r)
	case "files":
		return u.filesEntry(rest, hdr, r)
	case "src":
		return u.sourceEntry(rest, hdr, r)
	case "snapshot":
		return u.snapshotEntry(rest, r)
	}
	return nil
}

func (u *projectUnpacker) volumeEntry(ctx context.Context, name string, hdr *tar.Header, r io.Reader) error {
	vol, inner, ok := strings.Cut(name, "/")
	if !ok || inner == "" && hdr.Typeflag != tar.TypeDir {
		return nil
	}
	w, ok := u.volumes.writerFor(vol)
	if !ok {
		return nil
	}
	if hasDotDot(inner) {
		return fmt.Errorf("archive volume entry %q contains a path traversal", inner)
	}
	if !u.wiped[vol] {
		u.e.log("info", "Wiping volume "+vol)
		if err := wipeVolume(ctx, vol); err != nil {
			return fmt.Errorf("wipe volume %q: %w", vol, err)
		}
		u.wiped[vol] = true
	}
	switch hdr.Typeflag {
	// A symlink goes back as the App made it: only the App's own containers ever follow it.
	case tar.TypeReg, tar.TypeDir, tar.TypeSymlink:
	case tar.TypeLink:
		if u.dropsLink(inner, hdr) {
			return nil
		}
	default:
		u.drops.add(inner, false)
		return nil
	}
	// The volume's own folder keeps the owner its App writes with.
	hdr.Name = cmp.Or(inner, "./")
	if err := w.WriteHeader(hdr); err != nil {
		return fmt.Errorf("write volume entry: %w", err)
	}
	if hdr.Typeflag == tar.TypeReg {
		if _, err := io.Copy(w, r); err != nil {
			return fmt.Errorf("write volume data: %w", err)
		}
	}
	return nil
}

// dropsLink leaves out, and counts, a link that points outside what is restored.
func (u *projectUnpacker) dropsLink(name string, hdr *tar.Header) bool {
	hard := hdr.Typeflag == tar.TypeLink
	if !hard && hdr.Typeflag != tar.TypeSymlink || linkStaysInside(name, hdr.Linkname, hard) {
		return false
	}
	u.drops.add(name, true)
	return true
}

func (u *projectUnpacker) filesEntry(rel string, hdr *tar.Header, r io.Reader) error {
	if !u.filesWiped {
		if err := os.RemoveAll(u.filesRoot); err != nil {
			return fmt.Errorf("wipe files dir: %w", err)
		}
		u.filesWiped = true
	}
	if u.dropsLink(rel, hdr) {
		return nil
	}
	if err := extractToDir(u.filesRoot, rel, hdr, r); err != nil {
		return fmt.Errorf("extract files: %w", err)
	}
	return nil
}

func (u *projectUnpacker) sourceEntry(name string, hdr *tar.Header, r io.Reader) error {
	rel := path.Clean(name)
	if hasDotDot(rel) || path.IsAbs(rel) {
		return fmt.Errorf("archive folder entry %q contains a path traversal", "src/"+name)
	}
	// Each archived folder opens with its own entry, so an entry in none of those before is the next one.
	if !insideAny(u.srcWiped, rel) {
		u.e.log("info", "Wiping the app's folder ./"+rel)
		if err := wipeSourceFolder(u.srcDir, rel); err != nil {
			return fmt.Errorf("wipe the app's folder %q: %w", rel, err)
		}
		u.srcWiped = append(u.srcWiped, rel)
		u.snap.sourceFolders = true
	}
	if u.dropsLink(rel, hdr) {
		return nil
	}
	if err := extractToDir(u.srcDir, rel, hdr, r); err != nil {
		return fmt.Errorf("extract the app's folder: %w", err)
	}
	return nil
}

func (u *projectUnpacker) snapshotEntry(name string, r io.Reader) error {
	mount, isMount := strings.CutPrefix(name, "mounts/")
	if !isMount && name != "compose.yml" && name != "env.json" && name != "env" {
		return nil
	}
	b, err := readSnapshotEntry(r, "snapshot/"+name)
	if err != nil {
		return err
	}
	switch {
	case isMount:
		u.snap.mounts = append(u.snap.mounts, &pb.MountFile{Path: mount, Content: string(b)})
	case name == "compose.yml":
		u.snap.compose = string(b)
	case name == "env.json":
		if err := json.Unmarshal(b, &u.snap.env); err != nil {
			return fmt.Errorf("read the backed-up variables: %w", err)
		}
	// An archive from before env.json: its values lost their line breaks when they were written.
	case name == "env":
		u.snap.env = parseEnvFile(string(b))
	}
	return nil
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
		value := strings.Trim(strings.TrimSpace(strings.TrimPrefix(trimmed, "name:")), `"'`)
		if !dockercli.IsTenantNetwork(value) || value == network {
			continue
		}
		indent := line[:len(line)-len(strings.TrimLeft(line, " \t"))]
		lines[i] = indent + "name: " + network
	}
	return strings.Join(lines, "\n")
}
