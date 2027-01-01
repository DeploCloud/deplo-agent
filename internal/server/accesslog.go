package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// The proxy writes its access log as JSON into <traefik dir>/access-log, which the panel's Traefik configuration
// mounts; the agent moves each request into its own log, without the query string, and rotates the proxy's file.
const (
	accessLogFile = "access.log"
	// The proxy's file holds query strings: it is rotated at this size, or this old, and removed once read.
	accessRotateBytes = 32 << 20
	accessRotateAge   = time.Hour
)

var accessEvery = 5 * time.Second

type accessRow struct {
	T      int64  `json:"t"`
	Host   string `json:"h"`
	Method string `json:"m"`
	Path   string `json:"p"`
	Status int32  `json:"s"`
	Client string `json:"c"`
	Bytes  int64  `json:"b"`
	DurMs  int64  `json:"d"`
	Router string `json:"r,omitempty"`
	Svc    string `json:"v,omitempty"`
}

func (r accessRow) pb() *pb.AccessRow {
	// Cut again for rows from before they were cut as they came in.
	return &pb.AccessRow{UnixMs: r.T, Host: cut(r.Host, maxHost), Method: cut(r.Method, maxMethod), Path: cut(r.Path, maxPath), Status: r.Status, ClientIp: r.Client,
		Bytes: r.Bytes, DurationMs: r.DurMs, Router: r.Router, Service: r.Svc}
}

func (r accessRow) matches(ip netip.Addr, host string) bool {
	return (!ip.IsValid() || sameAddr(r.Client, ip)) && (host == "" || strings.EqualFold(r.Host, host))
}

// A visitor chooses all three: rows too long to answer with would hide the whole log.
const (
	maxMethod = 32
	maxHost   = 253
	maxPath   = 2000
)

// cut keeps the first max bytes of s, and no half of a letter.
func cut(s string, max int) string {
	if len(s) <= max {
		return s
	}
	for max > 0 && !utf8.RuneStart(s[max]) {
		max--
	}
	return s[:max]
}

// parseAccessLine reads one line of the proxy's JSON access log.
func parseAccessLine(line []byte) (accessRow, bool) {
	var l struct {
		StartUTC              string
		RequestHost           string
		RequestMethod         string
		RequestPath           string
		DownstreamStatus      int32
		ClientHost            string
		DownstreamContentSize int64
		Duration              int64
		RouterName            string
		ServiceName           string
	}
	if json.Unmarshal(line, &l) != nil || l.RequestMethod == "" {
		return accessRow{}, false
	}
	at, err := time.Parse(time.RFC3339Nano, l.StartUTC)
	if err != nil {
		at = time.Now()
	}
	path, _, _ := strings.Cut(l.RequestPath, "?")
	return accessRow{T: at.UnixMilli(), Host: cut(strings.TrimSuffix(l.RequestHost, "."), maxHost), Method: cut(l.RequestMethod, maxMethod),
		Path: cut(path, maxPath), Status: l.DownstreamStatus,
		Client: l.ClientHost, Bytes: l.DownstreamContentSize, DurMs: l.Duration / int64(time.Millisecond),
		Router: l.RouterName, Svc: l.ServiceName}, true
}

func (s *Service) accessLogDir() string { return filepath.Join(s.traefikDir(), "access-log") }

// prepareAccessLogDir makes the folder the proxy writes into, owned by the proxy's root when Docker remaps it.
func (s *Service) prepareAccessLogDir(ctx context.Context) error {
	if s.traefikDir() == "" {
		return errors.New("this agent manages no proxy")
	}
	dir := s.accessLogDir()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	uid, gid, _ := usernsRoot(ctx)
	return os.Chown(dir, uid, gid)
}

type accessPos struct {
	Inode     uint64    `json:"inode"`
	Offset    int64     `json:"offset"`
	RotatedAt time.Time `json:"rotated_at"`
}

func (s *Service) runAccessLog(ctx context.Context) {
	posPath := filepath.Join(s.dataBase, "logs", "access-offset.json")
	var pos accessPos
	loadJSON(posPath, &pos)
	if pos.RotatedAt.IsZero() {
		pos.RotatedAt = time.Now()
	}
	every(ctx, accessEvery, func() {
		s.ingestAccessLog(ctx, &pos)
		_ = saveJSON(posPath, pos)
	})
}

// ingestAccessLog moves the proxy's new lines into the access log, and rotates its file once it is big or old.
func (s *Service) ingestAccessLog(ctx context.Context, pos *accessPos) {
	j := s.serverLogs().access
	path := filepath.Join(s.accessLogDir(), accessLogFile)
	old := path + ".1"
	// An old file still there is a rotation not finished: the proxy may be writing it.
	if _, err := os.Stat(old); err != nil {
		size, err := readAccessFrom(path, pos, j)
		if err != nil {
			return
		}
		j.mark(time.Now())
		if size == 0 || (size < accessRotateBytes && time.Since(pos.RotatedAt) < accessRotateAge) || os.Rename(path, old) != nil {
			return
		}
	} else if _, err := readAccessFrom(old, pos, j); err != nil {
		return
	} else {
		j.mark(time.Now())
	}
	// The proxy reopens its file on USR1; until it was told it writes the old one, which stays.
	// Not `docker kill`: with any signal Docker notes a manual stop, and the proxy stays down after a reboot.
	res, err := dockercli.Run(ctx, 15*time.Second, "exec", traefikContainer, "kill", "-USR1", "1")
	if err != nil || res.Code != 0 {
		return
	}
	sleepCtx(ctx, 2*time.Second)
	if ctx.Err() != nil {
		return
	}
	if _, err := readAccessFrom(old, pos, j); err != nil {
		return
	}
	_ = os.Remove(old)
	*pos = accessPos{RotatedAt: time.Now()}
}

// readAccessFrom adds the whole lines of path past pos, starting again at 0 on a new file, and returns its size.
func readAccessFrom(path string, pos *accessPos, j *journal) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	var ino uint64
	if sys, ok := st.Sys().(*syscall.Stat_t); ok {
		ino = sys.Ino
	}
	if ino != pos.Inode || st.Size() < pos.Offset {
		pos.Inode, pos.Offset = ino, 0
	}
	if _, err := f.Seek(pos.Offset, io.SeekStart); err != nil {
		return 0, err
	}
	r := bufio.NewReaderSize(f, 64<<10)
	for {
		line, n, err := readRow(r)
		if err != nil {
			break
		}
		pos.Offset += n
		if line == nil {
			j.lose(time.Now(), 1)
		} else if row, ok := parseAccessLine(line); ok {
			_ = j.add(time.UnixMilli(row.T), row)
		}
	}
	j.flush()
	return st.Size(), nil
}
