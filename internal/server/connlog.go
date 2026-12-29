package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"slices"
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
		flows := make(chan seenFlow, 4096)
		done := make(chan struct{})
		go func() {
			defer close(done)
			l.keepConnections(ctx, flows)
		}()
		err = conntrack.Read(ctx, fd, func(f conntrack.Flow) {
			select {
			case flows <- seenFlow{f, time.Now()}:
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

type seenFlow struct {
	conntrack.Flow
	at time.Time
}

const (
	// connReadGap keeps a burst of Docker's events from being a burst of docker processes.
	connReadGap = 250 * time.Millisecond
	connReread  = 30 * time.Second
	// connGiveUp is how long a connection waits for Docker to say whose it is.
	connGiveUp = 10 * time.Second
	maxHeld    = 1 << 16
	// connSettle holds a connection until Docker's events from before it are in.
	connSettle = time.Second
)

// keepConnections files flows until the channel closes, each once it is known who had its address at that moment.
func (l *serverLogs) keepConnections(ctx context.Context, flows <-chan seenFlow) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	changes := make(chan netChange, 256)
	go watchNetworks(ctx, changes)

	idx := &connIndex{}
	reads := make(chan connView, 1)
	var held []seenFlow
	reading, want := false, true
	var nextRead, lastRead time.Time
	read := func() {
		if want && !reading && !time.Now().Before(nextRead) {
			reading, want = true, false
			go func() { reads <- readConnView(ctx) }()
		}
	}
	file := func(end bool) {
		for len(held) > 0 {
			f, age := held[0], time.Since(held[0].at)
			last := end || len(held) >= maxHeld
			if age < connSettle && !last {
				return
			}
			row, keep, wait := idx.row(f, last || age > connGiveUp)
			if wait {
				want = true
				return
			}
			held = held[1:]
			if keep {
				_ = l.conns.add(time.UnixMilli(row.T), row)
			} else if len(idx.views) == 0 {
				l.lost.Add(1)
			}
		}
	}
	l.conns.mark(time.Now())
	tick := time.NewTicker(connReadGap)
	defer tick.Stop()
	for {
		read()
		select {
		case f, ok := <-flows:
			if !ok {
				file(true)
				l.conns.flush()
				l.markConnections()
				return
			}
			held = append(held, f)
			if len(held) >= maxHeld {
				file(false)
			}
		case c := <-changes:
			idx.changes = append(idx.changes, c.at)
			// A container that lives a moment has to be read now; the rest waits for a connection that needs it.
			want = want || c.joined
		case v := <-reads:
			reading, nextRead = false, time.Now().Add(connReadGap)
			if v.subnets == nil {
				want, nextRead = true, time.Now().Add(5*time.Second)
				continue
			}
			lastRead = v.end
			idx.add(v)
		case <-tick.C:
			// The host's own addresses change with no event of Docker's.
			want = want || (len(held) > 0 && time.Since(lastRead) > connReread)
			file(false)
			l.conns.flush()
			l.markConnections()
		}
	}
}

func (l *serverLogs) markConnections() {
	now := time.Now()
	l.conns.lose(now, l.lost.Swap(0))
	l.conns.mark(now)
}

type netChange struct {
	at     time.Time
	joined bool
}

// watchNetworks sends every change Docker makes to its networks until ctx ends; a var so tests can make their own.
var watchNetworks = func(ctx context.Context, changes chan<- netChange) {
	send := func(c netChange) {
		select {
		case changes <- c:
		case <-ctx.Done():
		}
	}
	since := time.Now()
	for ctx.Err() == nil {
		cmd := dockercli.Command(ctx, "docker", "events", "--since", fmt.Sprintf("%d.%09d", since.Unix(), since.Nanosecond()),
			"--filter", "type=network", "--format", "{{.TimeNano}} {{.Action}}")
		_ = dockercli.RunLines(ctx, cmd, func(line string) {
			if c, ok := parseNetChange(line, time.Now()); ok {
				send(c)
			}
		})
		// The events of the time between are asked for again; those Docker forgot are covered by a change at each end.
		since = time.Now()
		send(netChange{at: since})
		sleepCtx(ctx, time.Second)
		send(netChange{at: time.Now()})
	}
}

// parseNetChange reads "<unix nanoseconds> <action>", on now's monotonic clock: the wall clock may be set in between.
func parseNetChange(line string, now time.Time) (netChange, bool) {
	stamp, action, _ := strings.Cut(line, " ")
	ns, err := strconv.ParseInt(stamp, 10, 64)
	if err != nil {
		return netChange{}, false
	}
	return netChange{now.Add(-max(0, now.Round(0).Sub(time.Unix(0, ns)))), action == "connect"}, true
}

func sleepCtx(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

type ctrInfo struct {
	id, name, app, slug, team string
	// platform: none of Deplo's labels and no team slice, e.g. the proxy or the DNS cache: not logged.
	platform bool
}

type subnet struct {
	prefix  netip.Prefix
	network string
}

// connView is every container address and network subnet, as Docker told them between start and end.
type connView struct {
	start, end time.Time
	subnets    []subnet
	byIP       map[netip.Addr]ctrInfo
	host       map[netip.Addr]bool
}

// connIndex is the latest views and changes of the networks: together they say who had an address at a moment.
type connIndex struct {
	views   []connView
	changes []time.Time
}

// connHostAddrs is every address of the host's own, bridge gateways included; a var so tests can hand one.
var connHostAddrs = func() map[netip.Addr]bool {
	m := map[netip.Addr]bool{}
	for a := range hostAddrs() {
		m[a.Unmap()] = true
	}
	return m
}

// loadConnIndex is a var so tests can hand the index a host.
var loadConnIndex = func(ctx context.Context) ([]subnet, map[netip.Addr]ctrInfo) {
	res, err := dockercli.Run(ctx, 20*time.Second, "network", "ls", "-q")
	if err != nil || res.Code != 0 {
		return nil, nil
	}
	ids := splitLines(res.Stdout)
	if len(ids) == 0 {
		return nil, nil
	}
	res, err = dockercli.Run(ctx, 20*time.Second, append([]string{"network", "inspect", "--format", "{{json .}}"}, ids...)...)
	if err != nil {
		return nil, nil
	}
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
					byIP[p.Addr()] = ctrInfo{id: id, name: c.Name}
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
		if res, err = dockercli.Run(ctx, 20*time.Second, args...); err != nil {
			return nil, nil
		}
		labels := map[string][]string{}
		for _, line := range splitLines(res.Stdout) {
			if f := strings.Split(strings.ReplaceAll(line, "<no value>", ""), "|"); len(f) == 5 {
				labels[f[0]] = f[1:]
			}
		}
		if len(labels) == 0 {
			return nil, nil
		}
		for ip, c := range byIP {
			f, ok := labels[c.id]
			info := ctrInfo{id: c.id, name: c.name}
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

func readConnView(ctx context.Context) connView {
	v := connView{start: time.Now(), host: connHostAddrs()}
	v.subnets, v.byIP = loadConnIndex(ctx)
	v.end = time.Now()
	return v
}

// add keeps v, and of what came before only what a connection still held can need.
func (x *connIndex) add(v connView) {
	x.views = append(x.views, v)
	old := v.end.Add(-connGiveUp - 5*time.Second)
	for len(x.views) > 1 && x.views[1].start.Before(old) {
		x.views = x.views[1:]
	}
	if x.views[0].start.Before(old) {
		old = x.views[0].start
	}
	x.changes = slices.DeleteFunc(x.changes, func(c time.Time) bool { return c.Before(old) })
}

// changed: a network changed after from, up to to.
func (x *connIndex) changed(from, to time.Time) bool {
	return slices.ContainsFunc(x.changes, func(c time.Time) bool { return c.After(from) && !c.After(to) })
}

// viewAt is the view that holds at t. sure is false when a change lies between t and the views around it, given
// as v and before; wait says a later read may settle it.
func (x *connIndex) viewAt(t time.Time) (v, before *connView, sure, wait bool) {
	for i := range x.views {
		if w := &x.views[i]; !w.start.After(t) {
			before = w
			continue
		}
		v = &x.views[i]
		break
	}
	if before != nil {
		end := t
		if before.end.After(t) {
			end = before.end
		}
		if !x.changed(before.start, end) {
			return before, before, true, false
		}
	}
	if v == nil {
		return before, before, false, true
	}
	return v, before, !x.changed(t, v.end), false
}

func (v *connView) network(a netip.Addr) string {
	for _, s := range v.subnets {
		if s.prefix.Contains(a) {
			return s.network
		}
	}
	return ""
}

// row is the log row of a flow that leaves a container for outside the server's networks; keep is false for
// anything else, and for the platform's own containers. One whose address changed hands around then names nobody.
// wait: ask again after the next read, unless last.
func (x *connIndex) row(f seenFlow, last bool) (r connRow, keep, wait bool) {
	src, dst, back := f.Src.Unmap(), f.Dst.Unmap(), f.ReplySrc.Unmap()
	// A flow that never leaves the server: metadata, multicast.
	if dst.IsMulticast() || dst.IsLinkLocalUnicast() || dst == broadcast4 {
		return connRow{}, false, false
	}
	v, before, sure, wait := x.viewAt(f.at)
	if wait && !last {
		return connRow{}, false, true
	}
	// The host itself on a bridge, or its own; to another container, or to a port the host publishes for one.
	if v == nil || v.host[src] || v.host[dst] || v.network(dst) != "" || (back.IsValid() && v.network(back) != "") {
		return connRow{}, false, false
	}
	n := v.network(src)
	c, known := v.byIP[src]
	if !sure {
		if wait || before == nil || before.network(src) != n {
			n = ""
		}
		if n == "" || before.byIP[src] != c {
			c, known = ctrInfo{}, false
		}
	} else if n == "" {
		return connRow{}, false, false
	}
	// An unnamed container on Docker's default network is one of the server agent's short-lived helpers.
	if !known && n == "bridge" {
		return connRow{}, false, false
	}
	if c.platform {
		return connRow{}, false, false
	}
	proto, ok := protoNames[f.Proto]
	if !ok {
		proto = strconv.Itoa(int(f.Proto))
	}
	r = connRow{T: f.at.UnixMilli(), Proto: proto, Src: src.String(), SPort: int32(f.SrcPort), Dst: dst.String(),
		DPort: int32(f.DstPort), Net: n, Ctr: strings.TrimPrefix(c.name, "/"), App: c.app, Slug: c.slug, Team: c.team}
	if e := f.ReplyDst.Unmap(); e.IsValid() {
		r.Egress = e.String()
	}
	return r, true, false
}
