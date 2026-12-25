package server

import (
	"context"
	"encoding/json"
	"net/netip"
	"strconv"
	"strings"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/conntrack"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// connRow is a stored connection: short keys, a row a connection.
type connRow struct {
	T      int64  `json:"t"`
	Proto  string `json:"p"`
	Src    string `json:"s"`
	SPort  int32  `json:"sp"`
	Dst    string `json:"d"`
	DPort  int32  `json:"dp"`
	Egress string `json:"e,omitempty"`
	Net    string `json:"n,omitempty"`
	Ctr    string `json:"c,omitempty"`
	App    string `json:"a,omitempty"`
	Slug   string `json:"g,omitempty"`
	Team   string `json:"m,omitempty"`
}

func (r connRow) pb() *pb.ConnectionRow {
	return &pb.ConnectionRow{UnixMs: r.T, Protocol: r.Proto, SourceIp: r.Src, SourcePort: r.SPort, DestinationIp: r.Dst,
		DestinationPort: r.DPort, EgressIp: r.Egress, Network: r.Net, Container: r.Ctr, AppId: r.App, Slug: r.Slug, TeamId: r.Team}
}

func (r connRow) matches(ip netip.Addr, port int32) bool {
	return (!ip.IsValid() || sameAddr(r.Egress, ip) || sameAddr(r.Src, ip)) && (port == 0 || r.DPort == port)
}

var protoNames = map[uint8]string{1: "icmp", 6: "tcp", 17: "udp", 58: "ipv6-icmp", 132: "sctp"}

// runConnectionLog keeps a row per new connection out of a container until ctx ends, opening the kernel's
// events again after a failure.
func (s *Service) runConnectionLog(ctx context.Context) {
	l := s.serverLogs()
	for ctx.Err() == nil {
		fd, err := conntrack.Open()
		if err != nil {
			logf("connection log: %v", err)
			sleepCtx(ctx, time.Minute)
			continue
		}
		flows := make(chan conntrack.Flow, 4096)
		done := make(chan struct{})
		go func() {
			defer close(done)
			idx := &connIndex{}
			l.conns.mark(time.Now())
			flush := time.NewTicker(time.Second)
			defer flush.Stop()
			for {
				select {
				case f, ok := <-flows:
					if !ok {
						l.conns.flush()
						return
					}
					if row, keep := idx.row(ctx, f, time.Now()); keep {
						_ = l.conns.add(time.UnixMilli(row.T), row)
					}
				case <-flush.C:
					l.conns.flush()
					l.conns.mark(time.Now())
				}
			}
		}()
		err = conntrack.Read(ctx, fd, func(f conntrack.Flow) {
			select {
			case flows <- f:
			default:
				l.lost.Add(1)
			}
		}, func() { l.lost.Add(1) })
		close(flows)
		<-done
		if ctx.Err() == nil {
			logf("connection log: %v", err)
			sleepCtx(ctx, 5*time.Second)
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

type ctrInfo struct {
	name, app, slug, team string
	// platform: none of Deplo's labels and no team slice, e.g. the proxy or the DNS cache: not logged.
	platform bool
}

type subnet struct {
	prefix  netip.Prefix
	network string
}

// connIndex is every container address and network subnet, read again at most every 5 seconds on a miss.
type connIndex struct {
	subnets []subnet
	byIP    map[netip.Addr]ctrInfo
	host    map[netip.Addr]bool
	at      time.Time
}

// connHostAddrs is every address of the host's own, bridge gateways included; a var so tests can hand one.
var connHostAddrs = func() map[netip.Addr]bool {
	m := map[netip.Addr]bool{}
	for a := range hostAddrs() {
		m[a.Unmap()] = true
	}
	return m
}

// load is a var so tests can hand the index a host.
var loadConnIndex = func(ctx context.Context) ([]subnet, map[netip.Addr]ctrInfo) {
	res, err := dockercli.Run(ctx, 20*time.Second, "network", "ls", "-q")
	if err != nil || res.Code != 0 {
		return nil, nil
	}
	ids := splitLines(res.Stdout)
	if len(ids) == 0 {
		return nil, nil
	}
	res, _ = dockercli.Run(ctx, 20*time.Second, append([]string{"network", "inspect", "--format", "{{json .}}"}, ids...)...)
	var subnets []subnet
	byIP := map[netip.Addr]ctrInfo{}
	ctrNet := map[string]bool{}
	for _, line := range splitLines(res.Stdout) {
		var n struct {
			Name string
			IPAM struct{ Config []struct{ Subnet string } }
			// Containers: id -> its addresses on this network, as CIDRs.
			Containers map[string]struct{ Name, IPv4Address, IPv6Address string }
		}
		if json.Unmarshal([]byte(line), &n) != nil {
			continue
		}
		for _, c := range n.IPAM.Config {
			if p, err := netip.ParsePrefix(c.Subnet); err == nil {
				subnets = append(subnets, subnet{p.Masked(), n.Name})
			}
		}
		for id, c := range n.Containers {
			ctrNet[id] = true
			for _, cidr := range []string{c.IPv4Address, c.IPv6Address} {
				if p, err := netip.ParsePrefix(cidr); err == nil {
					byIP[p.Addr()] = ctrInfo{name: c.Name, app: id}
				}
			}
		}
	}
	if len(ctrNet) > 0 {
		args := []string{"inspect", "--format",
			`{{.Id}}|{{index .Config.Labels "deplo.project"}}|{{index .Config.Labels "deplo.slug"}}|{{index .Config.Labels "deplo.managed"}}|{{.HostConfig.CgroupParent}}`}
		for id := range ctrNet {
			args = append(args, id)
		}
		res, _ = dockercli.Run(ctx, 20*time.Second, args...)
		labels := map[string][]string{}
		for _, line := range splitLines(res.Stdout) {
			if f := strings.Split(strings.ReplaceAll(line, "<no value>", ""), "|"); len(f) == 5 {
				labels[f[0]] = f[1:]
			}
		}
		for ip, c := range byIP {
			f, ok := labels[c.app]
			info := ctrInfo{name: c.name}
			if ok {
				info.app, info.slug, info.team = f[0], f[1], sliceTeam(f[3])
				info.platform = f[2] != "true" && info.team == ""
			}
			byIP[ip] = info
		}
	}
	return subnets, byIP
}

// sliceTeam is the team of a cgroup parent deplo-t-<team>-<id>.slice, or "".
func sliceTeam(parent string) string {
	rest, ok := strings.CutPrefix(parent, "deplo-t-")
	if !ok {
		return ""
	}
	team, _, _ := strings.Cut(strings.TrimSuffix(rest, ".slice"), "-")
	if !quotaID.MatchString(team) {
		return ""
	}
	return team
}

var broadcast4 = netip.AddrFrom4([4]byte{255, 255, 255, 255})

func (x *connIndex) refresh(ctx context.Context, force bool) {
	if !force && time.Since(x.at) < 5*time.Second {
		return
	}
	x.subnets, x.byIP = loadConnIndex(ctx)
	x.host = connHostAddrs()
	x.at = time.Now()
}

func (x *connIndex) network(a netip.Addr) string {
	for _, s := range x.subnets {
		if s.prefix.Contains(a) {
			return s.network
		}
	}
	return ""
}

// row is the log row of a flow that leaves a container for outside the server's networks; keep is false for
// anything else, and for the platform's own containers.
func (x *connIndex) row(ctx context.Context, f conntrack.Flow, now time.Time) (connRow, bool) {
	if time.Since(x.at) > 30*time.Second {
		x.refresh(ctx, true)
	}
	src, dst, back := f.Src.Unmap(), f.Dst.Unmap(), f.ReplySrc.Unmap()
	// The host itself on a bridge, or a flow that never leaves the server (metadata, multicast, the host's own).
	if x.host[src] || x.host[dst] || dst.IsMulticast() || dst.IsLinkLocalUnicast() || dst == broadcast4 {
		return connRow{}, false
	}
	n := x.network(src)
	if n == "" {
		x.refresh(ctx, false)
		if n = x.network(src); n == "" {
			return connRow{}, false
		}
	}
	// To another container, or to a port the host publishes for one: not out of the server.
	if x.network(dst) != "" || (back.IsValid() && x.network(back) != "") {
		return connRow{}, false
	}
	c, known := x.byIP[src]
	if !known {
		x.refresh(ctx, false)
		c, known = x.byIP[src]
	}
	// An unnamed container on Docker's default network is one of the server agent's short-lived helpers.
	if !known && n == "bridge" {
		return connRow{}, false
	}
	if c.platform {
		return connRow{}, false
	}
	proto, ok := protoNames[f.Proto]
	if !ok {
		proto = strconv.Itoa(int(f.Proto))
	}
	r := connRow{T: now.UnixMilli(), Proto: proto, Src: src.String(), SPort: int32(f.SrcPort), Dst: dst.String(),
		DPort: int32(f.DstPort), Net: n, Ctr: strings.TrimPrefix(c.name, "/"), App: c.app, Slug: c.slug, Team: c.team}
	if e := f.ReplyDst.Unmap(); e.IsValid() {
		r.Egress = e.String()
	}
	return r, true
}
