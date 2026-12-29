package server

import (
	"archive/tar"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// holdBudget is the longest a backup keeps its App paused for a whole copy (deplo c44), and holdLongest for the pass
// over what changed since the copy made while it ran: usually well under a second, but one of many files or of a big
// database never fits one, and an App whose every backup fails has none.
var (
	holdBudget  = time.Second
	holdLongest = 30 * time.Second
)

// The panel matches this text word for word to skip, not fail, a live App with no data yet.
var errNoVolumeFiles = errors.New("the App's data holds no file on this server, so its archive is not a backup")

func (s *Service) backupProject(ctx context.Context, p *pb.ProjectDescriptor, dest *artifactDestination, e *bkEmitter) {
	if p == nil || p.GetSlug() == "" {
		e.fail("project backup request missing descriptor / slug")
		return
	}
	if err := validateSlug(p.GetSlug()); err != nil {
		e.fail(err.Error())
		return
	}
	e.log("info", fmt.Sprintf("Backing up project %q (%d volume(s), files=%v)", p.GetSlug(), len(p.GetVolumeNames()), p.GetIncludeFiles()))

	produce := func(w io.Writer) error {
		tw := tar.NewWriter(w)
		err := s.writeProjectArchive(ctx, p, tw, e, dest.store != nil)
		// c43: a stopped copy on a stale server archived its empty volume, kept as a 398 B backup.
		if err == nil && e.volumeFiles == 0 && slices.ContainsFunc(p.GetVolumeNames(), func(v string) bool { return v != "" }) {
			err = errNoVolumeFiles
		}
		if cerr := tw.Close(); err == nil {
			err = cerr
		}
		return err
	}

	written, werr := s.writeArtifact(ctx, dest, produce)
	if werr != nil {
		e.fail(statusMessage(werr))
		return
	}
	e.log("info", fmt.Sprintf("Wrote %s (%d bytes)", dest.label, written.size))
	e.done(dest.key, written)
}

// writeProjectArchive writes the App's stack, volumes and files; archiveHere says the archive lands on this server's
// disk too.
func (s *Service) writeProjectArchive(ctx context.Context, p *pb.ProjectDescriptor, tw *tar.Writer, e *bkEmitter, archiveHere bool) error {
	// First in the archive: a restore reads the stack before it touches any data.
	if err := writeSnapshot(p, tw, e); err != nil {
		return err
	}
	copier := startCopier(ctx, p.GetVolumeNames(), s.newStage(ctx))
	defer copier.remove()
	skip := ""
	if copier != nil {
		skip = copier.id
		select {
		case <-ctx.Done():
		case <-time.After(copierSettle):
		}
	}
	// Copied once while the App runs: the pause then lasts only for what changed meanwhile.
	why := copier.roomToStage(ctx, archiveHere)
	first, copied := int64(0), false
	since := time.Now().Add(-ctimeLag)
	if running, _ := runningOn(ctx, p.GetVolumeNames(), skip); why == "" && len(running) > 0 {
		if n, err := copier.copyToStage(ctx, time.Time{}); err != nil {
			why = "copying the data on the server's own disk failed: " + err.Error()
		} else {
			first, copied = n, true
		}
	}
	if copied {
		copier.readyPass(ctx, since)
	}
	hold, herr := s.holdVolumes(ctx, p.GetSlug(), p.GetVolumeNames(), func(text string) { e.log("info", text) }, skip)
	if herr != nil {
		return herr
	}
	if hold != nil && why == "" && !copied {
		why = "it started while its data was being copied, so nothing was copied on the server's own disk first"
	}
	// c44: fise was paused 4.1 s and lab-kit-a 21.5 s for a whole copy. Past its budget the App runs again, and the
	// copy made while it was paused is no backup.
	budget := holdBudget
	if why == "" {
		budget = holdLongest
	}
	heldCtx, cancelHeld := context.WithCancel(ctx)
	defer cancelHeld()
	var overran atomic.Bool
	var watchdog *time.Timer
	if hold != nil {
		e.holding = true
		e.log("info", "Paused the app while its data is copied")
		watchdog = time.AfterFunc(budget-time.Since(hold.start), func() {
			overran.Store(true)
			cancelHeld()
			hold.release()
		})
	}
	overBudget := func() error {
		msg := fmt.Sprintf("its data could not be copied within %s of pausing it, so it runs again and this backup was not kept", spoken(budget))
		if why != "" {
			msg += ": " + why
		}
		return errors.New(msg)
	}
	// Also on a panic: an App left paused stays so until the agent restarts.
	ended := false
	end := func() {
		if !ended {
			ended = true
			if watchdog != nil {
				watchdog.Stop()
			}
			s.endHold(hold, e)
			if copier != nil {
				copier.lower()
			}
			if copier == nil || !copier.staged {
				copier.remove()
			}
		}
	}
	defer end()
	if hold != nil && why == "" {
		copyPaused := func() (int64, error) { return copier.copyToStage(heldCtx, since) }
		if copier.told {
			copyPaused = func() (int64, error) {
				files, n, took, err := copier.tellPass(heldCtx)
				if err == nil {
					e.log("info", fmt.Sprintf("Copied what changed while it was paused: %d files (%s) in %s", files, humanBytes(n), took.Round(time.Millisecond)))
				}
				return n, err
			}
		}
		if n, err := copyPaused(); overran.Load() {
			return overBudget()
		} else if err != nil {
			why = "copying the data on the server's own disk failed: " + err.Error()
			if time.Since(hold.start) >= holdBudget {
				return overBudget()
			}
			// What is left is a whole copy, which holdBudget bounds.
			budget = holdBudget
			watchdog.Reset(budget - time.Since(hold.start))
		} else {
			copier.staged = true
			end()
			e.staged = true
			if first > 0 && n >= first {
				e.heldWhy = fmt.Sprintf("its data changed as fast as it was copied: the copy made while it was paused (%s) was no smaller than the first", humanBytes(n))
				e.log("warn", "The second copy was not smaller than the first: "+e.heldWhy)
			}
		}
	}
	if hold != nil && why != "" {
		e.heldWhy = why
		e.log("warn", "The app stays paused for the whole copy: "+why)
	}
	for _, vol := range p.GetVolumeNames() {
		if vol == "" {
			continue
		}
		e.log("info", "Archiving volume "+vol)
		err := s.archiveVolume(heldCtx, copier.tarArgs(heldCtx, vol), vol, tw, e)
		if overran.Load() {
			return overBudget()
		}
		if err != nil {
			return fmt.Errorf("archive volume %q: %w", vol, err)
		}
	}
	end()
	if overran.Load() {
		return overBudget()
	}

	if p.GetIncludeFiles() {
		return s.archiveFiles(p, tw, e)
	}
	return nil
}

func (s *Service) archiveFiles(p *pb.ProjectDescriptor, tw *tar.Writer, e *bkEmitter) error {
	root := s.filesRoot(p.GetSlug())
	if st, err := os.Stat(root); err == nil && st.IsDir() {
		e.log("info", "Archiving project files")
		if err := addDirToTar(tw, root, "files"); err != nil {
			return fmt.Errorf("archive files: %w", err)
		}
	}
	if err := s.archiveSourceFolders(p, tw, e); err != nil {
		return fmt.Errorf("archive the app's ./ folders: %w", err)
	}
	return nil
}

func writeSnapshot(p *pb.ProjectDescriptor, tw *tar.Writer, e *bkEmitter) error {
	if y := p.GetComposeYaml(); y != "" {
		if err := addBytesToTar(tw, "snapshot/compose.yml", []byte(y)); err != nil {
			return err
		}
	}
	if len(p.GetEnvSnapshot()) > 0 {
		env, err := json.Marshal(p.GetEnvSnapshot())
		if err != nil {
			return err
		}
		if err := addBytesToTar(tw, "snapshot/env.json", env); err != nil {
			return err
		}
	}
	for _, m := range p.GetMounts() {
		rel, err := normalizeRel(m.GetPath())
		if err != nil || rel == "" {
			e.log("warn", "Skipping unsafe mount path in snapshot: "+m.GetPath())
			continue
		}
		if err := addBytesToTar(tw, "snapshot/mounts/"+rel, []byte(m.GetContent())); err != nil {
			return err
		}
	}
	return nil
}

// endHold resumes the app and records how long it was held.
func (s *Service) endHold(hold *volumeHold, e *bkEmitter) {
	if hold == nil {
		return
	}
	held := hold.release()
	e.mu.Lock()
	e.holding = false
	e.held = held
	e.mu.Unlock()
	if hold.err != nil {
		e.log("warn", fmt.Sprintf("The app was paused for %s and could not be resumed (%v). The server keeps trying every %s",
			held.Round(time.Millisecond), hold.err, spoken(holdRetry)))
		return
	}
	e.log("info", fmt.Sprintf("The app was paused for %s and is running again", held.Round(time.Millisecond)))
}

func (s *Service) archiveVolume(ctx context.Context, argv []string, vol string, tw *tar.Writer, e *bkEmitter) error {
	if err := validateVolumeName(vol); err != nil {
		return err
	}
	pr, pw := io.Pipe()
	done := make(chan error, 1)
	// A reader that gives up stops the copy: its helper would otherwise run on, and the App stay paused behind it.
	cctx, stop := context.WithCancel(ctx)
	defer stop()
	go func() {
		code, err := dockercli.PipeOut(cctx, backupStepTimeout, pw, nil, argv...)
		if err == nil && code != 0 {
			err = fmt.Errorf("volume tar exited %d", code)
		}
		pw.CloseWithError(err)
		done <- err
	}()
	giveUp := func(err error) error {
		_ = pr.CloseWithError(err)
		stop()
		<-done
		return err
	}
	tr := tar.NewReader(pr)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			_, _ = io.Copy(io.Discard, pr)
			// tar says when a file could not be read whole: an archive it complained about is no backup.
			return <-done
		}
		if err != nil {
			return giveUp(err)
		}
		hdr.Name = "volumes/" + vol + "/" + strings.TrimPrefix(filepath.ToSlash(hdr.Name), "./")
		if hdr.Typeflag == tar.TypeDir {
			hdr.Name = strings.TrimRight(hdr.Name, "/") + "/"
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return giveUp(err)
		}
		if hdr.Typeflag == tar.TypeReg {
			e.volumeFiles++
			if _, err := io.Copy(tw, tr); err != nil {
				return giveUp(err)
			}
		}
	}
}
