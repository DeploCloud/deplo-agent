package server

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/netip"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// The connection and access logs live on this server's disk until the panel pulls them (hosting-logs-gdpr).
type logSetting struct {
	Enabled  bool  `json:"enabled,omitempty"`
	KeepDays int32 `json:"keep_days,omitempty"`
	MaxMB    int32 `json:"max_mb,omitempty"`
}

type serverLogsConfig struct {
	Connections logSetting `json:"connections"`
	Access      logSetting `json:"access"`
}

type serverLogs struct {
	mu     sync.Mutex
	path   string
	cfg    serverLogsConfig
	conns  *journal
	access *journal
	// The running producers, by log.
	stop map[string]context.CancelFunc
	// lost: connections the log never got, until the next mark counts them in.
	lost atomic.Int64
	once sync.Once
}

func (s *Service) serverLogs() *serverLogs {
	s.logsOnce.Do(func() {
		dir := filepath.Join(s.dataBase, "logs")
		l := &serverLogs{path: filepath.Join(dir, "settings.json"), conns: newJournal(filepath.Join(dir, "connections")),
			access: newJournal(filepath.Join(dir, "access")), stop: map[string]context.CancelFunc{}}
		// A request is filed when it ends but stamped when it began; a connection is stamped as it is read.
		l.conns.inOrder = true
		l.access.filed = accessFiled
		loadJSON(l.path, &l.cfg)
		l.conns.setLimits(l.cfg.Connections.KeepDays, l.cfg.Connections.MaxMB)
		l.access.setLimits(l.cfg.Access.KeepDays, l.cfg.Access.MaxMB)
		s.logs = l
	})
	return s.logs
}

func (s *Service) ApplyServerLogs(ctx context.Context, req *pb.ApplyServerLogsRequest) (*pb.ApplyServerLogsResponse, error) {
	for _, set := range []*pb.ServerLogSetting{req.GetConnections(), req.GetAccess()} {
		if set.GetKeepDays() < 0 || set.GetMaxMb() < 0 {
			return nil, status.Error(codes.InvalidArgument, "a log's keep time and ceiling cannot be negative")
		}
	}
	setting := func(p *pb.ServerLogSetting) logSetting {
		return logSetting{Enabled: p.GetEnabled(), KeepDays: p.GetKeepDays(), MaxMB: p.GetMaxMb()}
	}
	l := s.serverLogs()
	l.mu.Lock()
	l.cfg = serverLogsConfig{Connections: setting(req.GetConnections()), Access: setting(req.GetAccess())}
	err := saveJSON(l.path, l.cfg)
	l.mu.Unlock()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "keep the log settings: %v", err)
	}
	if req.GetAccess().GetEnabled() {
		if err := s.prepareAccessLogDir(ctx); err != nil {
			return nil, status.Errorf(codes.Internal, "make the proxy's log folder: %v", err)
		}
	}
	s.runServerLogs(context.WithoutCancel(ctx))
	return &pb.ApplyServerLogsResponse{}, nil
}

// StartHostNetwork puts back what a restart lost: the bound addresses, the firewall tables and the server logs.
func (s *Service) StartHostNetwork(ctx context.Context) {
	s.keepRARoute()
	s.restoreAddresses(ctx)
	s.startFirewall(ctx)
	s.runServerLogs(ctx)
	every(ctx, time.Minute, func() { s.restoreAddresses(ctx) })
}

// runServerLogs starts and stops each producer to match the settings, and prunes both logs every hour.
func (s *Service) runServerLogs(ctx context.Context) {
	l := s.serverLogs()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.conns.setLimits(l.cfg.Connections.KeepDays, l.cfg.Connections.MaxMB)
	l.access.setLimits(l.cfg.Access.KeepDays, l.cfg.Access.MaxMB)
	for name, p := range map[string]struct {
		on  bool
		run func(context.Context)
	}{
		"connections": {l.cfg.Connections.Enabled, s.runConnectionLog},
		"access":      {l.cfg.Access.Enabled && s.traefikDir() != "", s.runAccessLog},
	} {
		if stop, running := l.stop[name]; running && !p.on {
			stop()
			delete(l.stop, name)
		} else if !running && p.on {
			pctx, cancel := context.WithCancel(ctx)
			l.stop[name] = cancel
			go p.run(pctx)
		}
	}
	l.once.Do(func() {
		go func() {
			tick := time.NewTicker(time.Hour)
			defer tick.Stop()
			for {
				l.conns.prune(time.Now())
				l.access.prune(time.Now())
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
				}
			}
		}()
	})
}

func readLimit(n int32) int {
	switch {
	case n <= 0:
		return 1000
	case n > 5000:
		return 5000
	}
	return int(n)
}

// rowTime is the "t" of a stored row, which both logs keep in unix milliseconds.
func rowTime(raw []byte) (int64, bool) {
	// It is written first: read there, a row outside the window costs no decoding.
	if rest, ok := bytes.CutPrefix(raw, []byte(`{"t":`)); ok {
		if n := bytes.IndexByte(rest, ','); n > 0 {
			if t, err := strconv.ParseInt(string(rest[:n]), 10, 64); err == nil {
				return t, true
			}
		}
	}
	var r struct {
		T int64 `json:"t"`
	}
	return r.T, json.Unmarshal(raw, &r) == nil
}

// accessFiled is when a request ended, which is when the proxy wrote it.
func accessFiled(raw []byte) (int64, bool) {
	var r struct {
		T int64 `json:"t"`
		D int64 `json:"d"`
	}
	err := json.Unmarshal(raw, &r)
	return r.T + r.D, err == nil
}

// A filtered read stops after this many rows, about 1-2 s of decoding, and leaves the rest to the next call.
var filteredScanBudget = 200_000

func scanBudget(req *pb.ReadServerLogRequest) int {
	if req.GetUntilUnixMs() == 0 && req.GetMatchIp() == "" && req.GetMatchHost() == "" && req.GetMatchPort() == 0 {
		return 0
	}
	return filteredScanBudget
}

// filteredTime is rowTime that also refuses a row match turns down: the journal reads past it, as it does one outside
// the window, which is not decoded.
func filteredTime[R any](req *pb.ReadServerLogRequest, match func(R) bool) func([]byte) (int64, bool) {
	filtered := req.GetMatchIp() != "" || req.GetMatchHost() != "" || req.GetMatchPort() != 0
	return func(raw []byte) (int64, bool) {
		t, ok := rowTime(raw)
		if !ok {
			return t, false
		}
		inWindow := t >= req.GetSinceUnixMs() && (req.GetUntilUnixMs() == 0 || t <= req.GetUntilUnixMs())
		if filtered && inWindow {
			var r R
			ok = json.Unmarshal(raw, &r) == nil && match(r)
		}
		return t, ok
	}
}

// matchAddr is match_ip, unmapped; the zero Addr when it is empty.
func matchAddr(req *pb.ReadServerLogRequest) (netip.Addr, error) {
	if req.GetMatchIp() == "" {
		return netip.Addr{}, nil
	}
	a, err := netip.ParseAddr(req.GetMatchIp())
	if err != nil {
		return a, status.Errorf(codes.InvalidArgument, "match_ip %q is not an IP address", req.GetMatchIp())
	}
	return a.Unmap(), nil
}

func sameAddr(raw string, a netip.Addr) bool {
	b, err := netip.ParseAddr(raw)
	return err == nil && b.Unmap() == a
}

func (s *Service) ReadConnectionLog(ctx context.Context, req *pb.ReadServerLogRequest) (*pb.ReadConnectionLogResponse, error) {
	ip, err := matchAddr(req)
	if err != nil {
		return nil, err
	}
	l := s.serverLogs()
	out := &pb.ReadConnectionLogResponse{}
	match := func(r connRow) bool { return r.matches(ip, req.GetMatchPort()) }
	out.NextCursor, out.Gap, out.WindowEnd, err = l.conns.read(ctx, req.GetCursor(), req.GetSinceUnixMs(), req.GetUntilUnixMs(),
		scanBudget(req), readLimit(req.GetLimit()), filteredTime(req, match),
		func(raw []byte) {
			var r connRow
			if json.Unmarshal(raw, &r) == nil {
				out.Rows = append(out.Rows, r.pb())
			}
		})
	if err != nil {
		return nil, err
	}
	out.Gap = out.Gap || l.conns.unkept(req.GetSinceUnixMs(), req.GetUntilUnixMs())
	l.conns.lose(time.Now(), l.lost.Swap(0))
	out.Lost = l.conns.lost(req.GetSinceUnixMs(), req.GetUntilUnixMs())
	out.Trimmed = l.conns.trimmed()
	return out, nil
}

func (s *Service) ReadAccessLog(ctx context.Context, req *pb.ReadServerLogRequest) (*pb.ReadAccessLogResponse, error) {
	ip, err := matchAddr(req)
	if err != nil {
		return nil, err
	}
	l := s.serverLogs()
	out := &pb.ReadAccessLogResponse{}
	match := func(r accessRow) bool { return r.matches(ip, req.GetMatchHost()) }
	out.NextCursor, out.Gap, out.WindowEnd, err = l.access.read(ctx, req.GetCursor(), req.GetSinceUnixMs(), req.GetUntilUnixMs(),
		scanBudget(req), readLimit(req.GetLimit()), filteredTime(req, match),
		func(raw []byte) {
			var r accessRow
			if json.Unmarshal(raw, &r) == nil {
				out.Rows = append(out.Rows, r.pb())
			}
		})
	if err != nil {
		return nil, err
	}
	out.Gap = out.Gap || l.access.unkept(req.GetSinceUnixMs(), req.GetUntilUnixMs())
	out.Lost = l.access.lost(req.GetSinceUnixMs(), req.GetUntilUnixMs())
	out.Trimmed = l.access.trimmed()
	return out, nil
}

// every runs f every period until ctx ends.
func every(ctx context.Context, period time.Duration, f func()) {
	tick := time.NewTicker(period)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			f()
		}
	}
}

func logf(format string, a ...any) { log.Printf("deplo-agent: "+format, a...) }
