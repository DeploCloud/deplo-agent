package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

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
	return &pb.AccessRow{UnixMs: r.T, Host: r.Host, Method: r.Method, Path: r.Path, Status: r.Status, ClientIp: r.Client,
		Bytes: r.Bytes, DurationMs: r.DurMs, Router: r.Router, Service: r.Svc}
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
	return accessRow{T: at.UnixMilli(), Host: l.RequestHost, Method: l.RequestMethod, Path: path, Status: l.DownstreamStatus,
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
	size, _, err := readAccessFrom(path, pos, j)
	if err != nil {
		return
	}
	if size == 0 || (size < accessRotateBytes && time.Since(pos.RotatedAt) < accessRotateAge) {
		return
	}
	old := path + ".1"
	if os.Rename(path, old) != nil {
		return
	}
	// The proxy reopens its file on USR1; what it wrote meanwhile went to the old one, read below.
	_, _ = dockercli.Run(ctx, 15*time.Second, "kill", "--signal", "USR1", traefikContainer)
	sleepCtx(ctx, 2*time.Second)
	_, _, _ = readAccessFrom(old, pos, j)
	_ = os.Remove(old)
	*pos = accessPos{RotatedAt: time.Now()}
	j.flush()
}

// readAccessFrom adds the whole lines of path past pos, starting again at 0 on a new file.
func readAccessFrom(path string, pos *accessPos, j *journal) (int64, uint64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return 0, 0, err
	}
	var ino uint64
	if sys, ok := st.Sys().(*syscall.Stat_t); ok {
		ino = sys.Ino
	}
	if ino != pos.Inode || st.Size() < pos.Offset {
		pos.Inode, pos.Offset = ino, 0
	}
	if _, err := f.Seek(pos.Offset, io.SeekStart); err != nil {
		return 0, 0, err
	}
	r := bufio.NewReaderSize(f, 64<<10)
	for {
		line, err := r.ReadBytes('\n')
		if err != nil {
			break
		}
		pos.Offset += int64(len(line))
		if row, ok := parseAccessLine(line); ok {
			_ = j.add(time.UnixMilli(row.T), row)
		}
	}
	j.flush()
	return st.Size(), ino, nil
}

// usernsRoot is the host uid and gid of a container's root when Docker remaps users; 0, 0 otherwise. Docker keeps
// a remapped daemon's data in <root>/<uid>.<gid>.
func usernsRoot(ctx context.Context) (uid, gid int, remapped bool) {
	res, err := dockercli.Run(ctx, 10*time.Second, "info", "--format", "{{json .SecurityOptions}}|{{.DockerRootDir}}")
	if err != nil || res.Code != 0 {
		return 0, 0, false
	}
	opts, root, _ := strings.Cut(strings.TrimSpace(res.Stdout), "|")
	if !strings.Contains(opts, "name=userns") {
		return 0, 0, false
	}
	u, g, ok := strings.Cut(filepath.Base(root), ".")
	uid, e1 := strconv.Atoi(u)
	gid, e2 := strconv.Atoi(g)
	if !ok || e1 != nil || e2 != nil {
		return 0, 0, false
	}
	return uid, gid, true
}
