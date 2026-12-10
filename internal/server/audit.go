package server

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// The audit runs this binary in a container on a tenant network (DEP-287): it dials every port the host, the
// proxy and the other containers listen on, and the cloud metadata address.

type reachTarget struct {
	what     string
	addr     netip.AddrPort
	expected bool
}

type sock struct {
	addr  netip.Addr
	port  uint16
	inode string
}

// listenSockets reads the LISTEN rows of a /proc/net/tcp or tcp6 table, with their inodes.
func listenSockets(table string) []sock {
	var out []sock
	for _, line := range strings.Split(table, "\n") {
		f := strings.Fields(line)
		if len(f) < 10 || f[3] != "0A" {
			continue
		}
		hexIP, hexPort, _ := strings.Cut(f[1], ":")
		port, err := strconv.ParseUint(hexPort, 16, 16)
		a, ok := netip.AddrFromSlice(procIP(hexIP))
		if err != nil || !ok || port == 0 {
			continue
		}
		out = append(out, sock{a.Unmap(), uint16(port), f[9]})
	}
	return out
}

func socketsOf(pid string) []sock {
	var out []sock
	for _, f := range []string{"tcp", "tcp6"} {
		if b, err := os.ReadFile(filepath.Join(procRoot, pid, "net", f)); err == nil {
			out = append(out, listenSockets(string(b))...)
		}
	}
	return out
}

// socketOwners is the command holding each socket inode of the host.
func socketOwners() map[string]string {
	out := map[string]string{}
	procs, _ := os.ReadDir(procRoot)
	for _, p := range procs {
		if _, err := strconv.Atoi(p.Name()); err != nil {
			continue
		}
		fds, _ := os.ReadDir(filepath.Join(procRoot, p.Name(), "fd"))
		comm := ""
		for _, fd := range fds {
			l, err := os.Readlink(filepath.Join(procRoot, p.Name(), "fd", fd.Name()))
			if ino, ok := strings.CutPrefix(l, "socket:["); err == nil && ok {
				if comm == "" {
					c, _ := os.ReadFile(filepath.Join(procRoot, p.Name(), "comm"))
					comm = strings.TrimSpace(string(c))
				}
				out[strings.TrimSuffix(ino, "]")] = comm
			}
		}
	}
	return out
}

// hostAddressesForProbe are the host's own addresses a container could dial: every one but loopback, link-local
// and the container interfaces, whose gateways come from the network itself.
func hostAddressesForProbe() []netip.Addr {
	var out []netip.Addr
	for a, iface := range hostAddrs() {
		if a.IsLoopback() || a.IsLinkLocalUnicast() || strings.HasPrefix(iface, "br-") ||
			strings.HasPrefix(iface, "veth") || strings.HasPrefix(iface, "docker") {
			continue
		}
		out = append(out, a)
	}
	slices.SortFunc(out, func(a, b netip.Addr) int { return a.Compare(b) })
	return out
}

type auditContainer struct {
	name, pid, image string
	addrs            map[string][]netip.Addr // network -> addresses
}

func auditInspect(ctx context.Context, ids []string) []auditContainer {
	if len(ids) == 0 {
		return nil
	}
	res, _ := dockercli.Run(ctx, 20*time.Second, append([]string{"inspect", "--format",
		`{{.Name}}|{{.State.Pid}}|{{.Config.Image}}|{{json .NetworkSettings.Networks}}`}, ids...)...)
	var out []auditContainer
	for _, line := range splitLines(res.Stdout) {
		f := strings.SplitN(line, "|", 4)
		if len(f) != 4 {
			continue
		}
		c := auditContainer{name: strings.TrimPrefix(f[0], "/"), pid: f[1], image: f[2], addrs: map[string][]netip.Addr{}}
		var nets map[string]struct{ IPAddress, GlobalIPv6Address string }
		_ = json.Unmarshal([]byte(f[3]), &nets)
		for n, a := range nets {
			for _, raw := range []string{a.IPAddress, a.GlobalIPv6Address} {
				if ip, err := netip.ParseAddr(raw); err == nil {
					c.addrs[n] = append(c.addrs[n], ip)
				}
			}
		}
		out = append(out, c)
	}
	return out
}

// reachTargets is what a container on network should never reach, and the few things it should.
func reachTargets(ctx context.Context, network string, gateways []netip.Addr) (targets []reachTarget, image string) {
	seen := map[netip.AddrPort]bool{}
	add := func(what string, a netip.Addr, port uint16, expected bool) {
		ap := netip.AddrPortFrom(a, port)
		if !seen[ap] && len(targets) < 600 {
			seen[ap] = true
			targets = append(targets, reachTarget{what, ap, expected})
		}
	}
	owners := socketOwners()
	hostAddrs := append(slices.Clone(gateways), hostAddressesForProbe()...)
	for _, s := range socketsOf(strconv.Itoa(os.Getpid())) {
		if s.addr.IsLoopback() {
			continue
		}
		owner := owners[s.inode]
		what := "host " + owner
		// A published port answers the whole internet anyway.
		expected := owner == "docker-proxy"
		if !s.addr.IsUnspecified() {
			add(what, s.addr, s.port, expected)
			continue
		}
		for _, a := range hostAddrs {
			if a.Is4() || s.addr.Is6() {
				add(what, a, s.port, expected)
			}
		}
	}
	res, _ := dockercli.Run(ctx, 15*time.Second, "ps", "-q")
	for _, c := range auditInspect(ctx, splitLines(res.Stdout)) {
		if c.name == traefikContainer || image == "" {
			image = c.image
		}
		on := c.addrs[network]
		if c.name == traefikContainer {
			for _, a := range on {
				for _, s := range socketsOf(c.pid) {
					if !s.addr.IsLoopback() {
						add("proxy", a, s.port, s.port == 80 || s.port == 443)
					}
				}
			}
			continue
		}
		if len(on) > 0 {
			continue
		}
		socks := socketsOf(c.pid)
		for _, addrs := range c.addrs {
			for _, a := range addrs {
				for i, s := range socks {
					if i < 4 && !s.addr.IsLoopback() {
						add("container "+c.name, a, s.port, false)
					}
				}
			}
		}
	}
	add("cloud metadata", netip.MustParseAddr("169.254.169.254"), 80, false)
	return targets, image
}

func (s *Service) AuditHostReach(ctx context.Context, req *pb.AuditHostReachRequest) (*pb.AuditHostReachResponse, error) {
	network := req.GetNetwork()
	if network == "" {
		b := make([]byte, 4)
		_, _ = rand.Read(b)
		network = "deplo-env-audit-" + hex.EncodeToString(b)
		// Both families where the daemon has IPv6, so the host's IPv6 addresses are tried too.
		if err := dockercli.EnsureNetwork(ctx, network, "--ipv6"); err != nil {
			if err := dockercli.EnsureNetwork(ctx, network); err != nil {
				return nil, status.Errorf(codes.Internal, "make the network to check from: %v", err)
			}
		}
		if err := s.ensureTenantNetwork(ctx, network); err != nil {
			return nil, status.Errorf(codes.Internal, "make the network to check from: %v", err)
		}
		defer func() {
			cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			_, _ = dockercli.Run(cctx, 15*time.Second, "network", "disconnect", "-f", network, traefikContainer)
			_, _ = dockercli.Run(cctx, 15*time.Second, "network", "rm", network)
		}()
	} else if !dockercli.IsTenantNetwork(network) {
		return nil, status.Errorf(codes.InvalidArgument, "%q is not a tenant network", network)
	}
	res, err := dockercli.Run(ctx, 15*time.Second, "network", "inspect", "--format",
		"{{range .IPAM.Config}}{{.Gateway}} {{end}}", network)
	if err != nil || res.Code != 0 {
		return nil, status.Errorf(codes.NotFound, "network %s: %v %s", network, err, res.Stderr)
	}
	var gateways []netip.Addr
	for _, g := range strings.Fields(res.Stdout) {
		if a, err := netip.ParseAddr(g); err == nil {
			gateways = append(gateways, a)
		}
	}
	targets, image := reachTargets(ctx, network, gateways)
	if image == "" {
		return nil, status.Error(codes.FailedPrecondition, "no running container on this server has an image to run the check in")
	}
	if err := s.PlaceProbe(); err != nil {
		return nil, status.Errorf(codes.Internal, "place the probe: %v", err)
	}
	args := []string{"run", "--rm", "--network", network, "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
		"--read-only", "--log-driver", "none", "-v", filepath.Join(s.stackDir, filepath.Base(probeDir)) + ":" + probeDir + ":ro",
		"--entrypoint", probeDir + "/" + probeFile, image, "reach"}
	for _, t := range targets {
		args = append(args, t.addr.String())
	}
	res, err = dockercli.Run(ctx, 3*time.Minute, args...)
	if err != nil || res.Code != 0 {
		return nil, status.Errorf(codes.Internal, "run the check: %v %s", err, strings.TrimSpace(res.Stderr))
	}
	reached := map[string]bool{}
	for _, l := range splitLines(res.Stdout) {
		if a, ok := strings.CutSuffix(l, " ok"); ok {
			reached[a] = true
		}
	}
	out := &pb.AuditHostReachResponse{}
	for _, t := range targets {
		p := &pb.ReachProbe{Target: t.what, Address: t.addr.Addr().String(), Port: int32(t.addr.Port()),
			Reachable: reached[t.addr.String()], Expected: t.expected}
		if p.Reachable && !p.Expected {
			out.Findings++
		}
		out.Probes = append(out.Probes, p)
	}
	return out, nil
}

// Reach is `deplo-agent reach <addr:port>...`, inside the audit's container: a line "<addr:port> ok" or "... no"
// for each, after one TCP connect.
func Reach(args []string, out io.Writer) int {
	w := bufio.NewWriter(out)
	defer w.Flush()
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, 64)
	for _, a := range args {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			verdict := "no"
			if c, err := net.DialTimeout("tcp", a, 1500*time.Millisecond); err == nil {
				c.Close()
				verdict = "ok"
			}
			mu.Lock()
			fmt.Fprintf(w, "%s %s\n", a, verdict)
			mu.Unlock()
		}()
	}
	wg.Wait()
	return 0
}
