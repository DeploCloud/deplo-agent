package server

import (
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/room"
	"golang.org/x/sys/unix"
)

// StageSync is `deplo-agent stage-sync [--since <unix ns>] <from> <to>`, run inside a backup's copier: it makes <to>
// a copy of <from> and prints the files and bytes it copied.
func StageSync(args []string, stdout, stderr io.Writer) int {
	var since int64
	if len(args) >= 5 && args[0] == "--wait" && len(args)%2 == 1 {
		n, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil {
			fmt.Fprintln(stderr, "stage-sync: --wait takes unix nanoseconds")
			return 2
		}
		return stageSyncWhenTold(args[1], n, args[3:], stderr)
	}
	if len(args) == 4 && args[0] == "--since" {
		n, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil {
			fmt.Fprintln(stderr, "stage-sync: --since takes unix nanoseconds")
			return 2
		}
		since, args = n, args[2:]
	}
	if len(args) != 2 {
		fmt.Fprintln(stderr, "usage: deplo-agent stage-sync [--since <unix ns>] <from> <to>")
		return 2
	}
	var from time.Time
	if since > 0 {
		from = time.Unix(0, since)
	} else {
		// The first copy runs beside the App and the agent: it yields the CPU and the disk to them.
		_ = syscall.Setpriority(syscall.PRIO_PROCESS, 0, 19)
		_, _, _ = unix.Syscall(unix.SYS_IOPRIO_SET, 1, 0, 3<<13)
	}
	files, bytes, err := syncTree(args[0], args[1], from)
	if err != nil {
		fmt.Fprintln(stderr, "stage-sync:", err)
		return 1
	}
	fmt.Fprintf(stdout, "%d %d\n", files, bytes)
	return 0
}

// stageWaitFor is how long a pass started before its App's pause waits to be told to run: past any deploy the pause
// waits for.
const stageWaitFor = 15 * time.Minute

// ctimeLag is how long a page already waiting for the disk takes writes through a memory map without a new change
// time (30 s by default): a pass looks this far back before the one it follows.
const ctimeLag = 40 * time.Second

// The passes made while the App still runs stop once one is this quick, the pause then lasts about as long, or once
// one had over half as much to write as the one before: the App writes as fast as it is copied.
const (
	livePasses   = 3
	liveQuick    = 500 * time.Millisecond
	bigFile      = 16 << 20
	bigFileStep  = 256 << 10
	bigFileQuiet = time.Hour
)

// stageSyncWhenTold is `stage-sync --wait <ctl> <since> <from> <to>...`: the pass an App is paused for, started before
// the pause. It first catches up with the running App and keeps in memory what it saw, so the last pass reads only
// the volume. It says it is ready in <ctl>/.ready, waits for <ctl>/.go, and writes "files bytes ns" to <ctl>/.done.
func stageSyncWhenTold(ctl string, since int64, pairs []string, stderr io.Writer) int {
	s := &syncer{since: time.Unix(0, since), gentle: true, seen: map[string]stamp{}, sums: map[string][]uint64{}, seed: maphash.MakeSeed()}
	pass := func() (took time.Duration, err error) {
		start := time.Now()
		s.files, s.bytes = 0, 0
		for i := 0; i < len(pairs) && err == nil; i += 2 {
			err = s.tree(pairs[i], pairs[i+1])
		}
		s.since = start.Add(-ctimeLag)
		return time.Since(start), err
	}
	for i, before := 0, int64(0); i < livePasses; i++ {
		live, err := pass()
		if err != nil {
			fmt.Fprintln(stderr, "stage-sync:", err)
			return 1
		}
		if live < liveQuick || i > 0 && s.bytes > before/2 {
			break
		}
		before = s.bytes
	}
	s.gentle = false
	if err := renameInto(filepath.Join(ctl, ".ready"), "ready"); err != nil {
		fmt.Fprintln(stderr, "stage-sync:", err)
		return 1
	}
	for end := time.Now().Add(stageWaitFor); ; time.Sleep(2 * time.Millisecond) {
		if _, err := os.Stat(filepath.Join(ctl, ".go")); err == nil {
			break
		}
		if time.Now().After(end) {
			return 1
		}
	}
	took, err := pass()
	out := fmt.Sprintf("%d %d %d", s.files, s.bytes, took.Nanoseconds())
	if err != nil {
		out = "error " + strings.ReplaceAll(err.Error(), "\n", " ")
	}
	if err := renameInto(filepath.Join(ctl, ".done"), out); err != nil {
		fmt.Fprintln(stderr, "stage-sync:", err)
		return 1
	}
	return 0
}

// renameInto writes body whole or not at all, without waiting for the disk: the App is paused meanwhile. Readable
// by all, inside its 0700 stage: the copier writes as its root.
func renameInto(path, body string) error {
	if err := os.WriteFile(path+".tmp", []byte(body), 0o644); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}

// syncTree makes dst a copy of src: an entry whose type, size, time, mode or owner differ is copied, as is one
// changed at or after since, and what src no longer has goes. A second pass copies only what changed meanwhile.
// ponytail: hard links are copied as separate files, track inodes if a volume ever relies on them.
func syncTree(src, dst string, since time.Time) (files int, bytes int64, err error) {
	s := &syncer{since: since, gentle: since.IsZero()}
	err = s.tree(src, dst)
	return s.files, s.bytes, err
}

func (s *syncer) tree(src, dst string) error {
	root, err := os.Stat(src)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dst, 0o700); err != nil {
		return err
	}
	// The volume's own folder too: a restore gives it these again, and a database refuses a data folder others read.
	if err := s.dir(src, dst, false); err != nil {
		return err
	}
	return copyMeta(dst, root)
}

type syncer struct {
	since time.Time
	// gentle writes in synced steps: a first copy of 2 GB at page-cache speed stalled every server on the same disk
	// for 20 s (eu, 24 Nov 2026).
	gentle bool
	files  int
	bytes  int64
	// seen is every entry whose copy is up to date, as the volume had it; sums is what the copy of a big file holds,
	// a hash per bigFileStep. Both nil for a pass of its own.
	seen map[string]stamp
	sums map[string][]uint64
	seed maphash.Seed
}

// stamp changes with any change to an entry: its content, owner, mode or, for a folder, its names.
type stamp struct {
	ino   uint64
	ctime int64
}

// dir brings dst up to date; known says no name came or went in src since the last pass.
func (s *syncer) dir(src, dst string, known bool) error {
	ents, err := os.ReadDir(src)
	if err != nil {
		return err
	}
	if !known {
		have := map[string]bool{}
		for _, e := range ents {
			have[e.Name()] = true
		}
		if old, err := os.ReadDir(dst); err == nil {
			for _, o := range old {
				if !have[o.Name()] {
					if err := os.RemoveAll(filepath.Join(dst, o.Name())); err != nil {
						return err
					}
				}
			}
		}
	}
	for _, e := range ents {
		if err := s.entry(filepath.Join(src, e.Name()), filepath.Join(dst, e.Name())); err != nil {
			return err
		}
	}
	return nil
}

func (s *syncer) entry(sp, dp string) error {
	si, err := os.Lstat(sp)
	if errors.Is(err, fs.ErrNotExist) {
		// Gone while the App runs: the pass made while it is paused settles it.
		return nil
	} else if err != nil {
		return err
	}
	st := si.Sys().(*syscall.Stat_t)
	now := stamp{ino: uint64(st.Ino), ctime: st.Ctim.Nano()}
	if was, ok := s.seen[sp]; ok && was == now && now.ctime < s.since.UnixNano() {
		if si.IsDir() {
			return s.dir(sp, dp, true)
		}
		return nil
	}
	di, derr := os.Lstat(dp)
	if derr == nil && di.Mode().Type() != si.Mode().Type() {
		if err := os.RemoveAll(dp); err != nil {
			return err
		}
		derr = fs.ErrNotExist
	}
	switch {
	case si.IsDir():
		if derr != nil {
			if err := os.Mkdir(dp, 0o700); err != nil {
				return err
			}
		}
		if err := s.dir(sp, dp, false); err != nil {
			return err
		}
	case si.Mode().IsRegular():
		big := s.sums != nil && derr == nil && si.Size() >= bigFile
		if derr == nil && s.same(si, di) {
			// One the App wrote lately may change again before the pause: its sums are ready then.
			if big && s.sums[sp] == nil && time.Since(si.ModTime()) < bigFileQuiet {
				if s.sums[sp], err = s.sumFile(dp); err != nil {
					return err
				}
			}
			s.keep(sp, now)
			return nil
		}
		n := si.Size()
		if big {
			n, err = s.copyChanged(sp, dp, n)
		} else {
			delete(s.sums, sp)
			err = copyRegular(sp, dp, s.gentle)
		}
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		s.files++
		s.bytes += n
	case si.Mode()&fs.ModeSymlink != 0:
		to, err := os.Readlink(sp)
		if err != nil {
			return err
		}
		if was, err := os.Readlink(dp); derr != nil || err != nil || was != to {
			_ = os.Remove(dp)
			if err := os.Symlink(to, dp); err != nil {
				return err
			}
		}
	default:
		if derr == nil && s.same(si, di) {
			s.keep(sp, now)
			return nil
		}
		_ = os.Remove(dp)
		// A socket is made by whoever listens on it again, so a copy has none.
		if si.Mode()&fs.ModeSocket != 0 {
			return nil
		}
		if err := syscall.Mknod(dp, st.Mode, int(st.Rdev)); err != nil {
			return err
		}
	}
	if err := copyMeta(dp, si); err != nil {
		return err
	}
	s.keep(sp, now)
	return nil
}

func (s *syncer) keep(sp string, now stamp) {
	if s.seen != nil {
		s.seen[sp] = now
	}
}

// sumFile hashes what a copy holds, a sum per bigFileStep.
func (s *syncer) sumFile(dp string) ([]uint64, error) {
	f, err := os.Open(dp)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	sums, buf := []uint64{}, make([]byte, bigFileStep)
	for {
		n, err := io.ReadFull(f, buf)
		if n > 0 {
			sums = append(sums, maphash.Bytes(s.seed, buf[:n]))
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return sums, nil
		}
		if err != nil {
			return nil, err
		}
	}
}

// copyChanged writes to dp only the steps of sp it does not hold yet, and says how many bytes that was: a database
// that changed a page is not copied whole while its App is paused. With the App paused it gives up as soon as size
// bytes would clearly outlast holdLongest: no long pause for nothing.
func (s *syncer) copyChanged(sp, dp string, size int64) (written int64, err error) {
	start := time.Now()
	sums := s.sums[sp]
	// Known again only once the whole file went through.
	delete(s.sums, sp)
	if sums == nil {
		if sums, err = s.sumFile(dp); err != nil {
			return 0, err
		}
	}
	in, err := os.Open(sp)
	if err != nil {
		return 0, err
	}
	defer in.Close()
	out, err := os.OpenFile(dp, os.O_WRONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return 0, err
	}
	defer out.Close()
	buf := make([]byte, bigFileStep)
	var off, checked int64
	i := 0
	for ; ; i++ {
		n, rerr := io.ReadFull(in, buf)
		if n > 0 {
			sum := maphash.Bytes(s.seed, buf[:n])
			if i >= len(sums) || sums[i] != sum {
				if written == 0 || written-checked >= room.Step {
					checked = written
					if err := room.Left(out); err != nil {
						return written, err
					}
				}
				if _, err := out.WriteAt(buf[:n], off); err != nil {
					return written, err
				}
				if s.gentle {
					flushRange(out, off, int64(n))
				}
				written += int64(n)
				if i < len(sums) {
					sums[i] = sum
				} else {
					sums = append(sums, sum)
				}
			}
			off += int64(n)
			if took := time.Since(start); !s.gentle && took > holdLongest/6 && took.Seconds()*float64(size) > holdLongest.Seconds()*float64(off) {
				return written, fmt.Errorf("only %s of a %s file was read in %s", humanBytes(off), humanBytes(size), took.Round(time.Millisecond))
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr == io.ErrUnexpectedEOF {
			i++
			break
		}
		if rerr != nil {
			return written, rerr
		}
	}
	if err := out.Truncate(off); err != nil {
		return written, err
	}
	s.sums[sp] = sums[:i]
	return written, out.Close()
}

// same says the copy still matches: what a quick look at both tells, and no change since the pass began.
func (s *syncer) same(si, di fs.FileInfo) bool {
	a, b := si.Sys().(*syscall.Stat_t), di.Sys().(*syscall.Stat_t)
	return si.Size() == di.Size() && si.ModTime().Equal(di.ModTime()) && si.Mode() == di.Mode() &&
		a.Uid == b.Uid && a.Gid == b.Gid && (s.since.IsZero() || time.Unix(a.Ctim.Sec, a.Ctim.Nsec).Before(s.since))
}

// gentleStep is how much a gentle copy writes before it waits for the disk and lets the pages go.
const gentleStep = 8 << 20

// flushRange waits until a written range is on disk and drops it from memory; a var so tests can count.
var flushRange = func(f *os.File, off, n int64) {
	fd := int(f.Fd())
	_ = unix.SyncFileRange(fd, off, n, unix.SYNC_FILE_RANGE_WAIT_BEFORE|unix.SYNC_FILE_RANGE_WRITE|unix.SYNC_FILE_RANGE_WAIT_AFTER)
	_ = unix.Fadvise(fd, off, n, unix.FADV_DONTNEED)
}

func copyRegular(sp, dp string, gentle bool) error {
	in, err := os.Open(sp)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return err
	}
	w := &room.Writer{F: out}
	if !gentle {
		if _, err := io.Copy(w, in); err != nil {
			out.Close()
			return err
		}
		return out.Close()
	}
	buf := make([]byte, 1<<20)
	var off, flushed int64
	for {
		n, rerr := in.Read(buf)
		if n > 0 {
			if _, err := w.Write(buf[:n]); err != nil {
				out.Close()
				return err
			}
			if off += int64(n); off-flushed >= gentleStep {
				flushRange(out, flushed, off-flushed)
				flushed = off
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			out.Close()
			return rerr
		}
	}
	if off > flushed {
		flushRange(out, flushed, off-flushed)
	}
	return out.Close()
}

func copyMeta(dp string, si fs.FileInfo) error {
	st := si.Sys().(*syscall.Stat_t)
	if err := os.Lchown(dp, int(st.Uid), int(st.Gid)); err != nil {
		return err
	}
	if si.Mode()&fs.ModeSymlink != 0 {
		return nil
	}
	if err := os.Chmod(dp, si.Mode()&(fs.ModePerm|fs.ModeSetuid|fs.ModeSetgid|fs.ModeSticky)); err != nil {
		return err
	}
	return os.Chtimes(dp, si.ModTime(), si.ModTime())
}
