package server

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// Docker's bridge options for the source address of a network's traffic out of the server.
const (
	hostIPv4Opt = "com.docker.network.host_ipv4"
	hostIPv6Opt = "com.docker.network.host_ipv6"
)

type egressAddrs struct {
	IPv4 string `json:"ipv4,omitempty"`
	IPv6 string `json:"ipv6,omitempty"`
}

// createArgs is what `docker network create` takes before the name to leave from these addresses.
func (e egressAddrs) createArgs() []string {
	var args []string
	if e.IPv4 != "" {
		args = append(args, "-o", hostIPv4Opt+"="+e.IPv4)
	}
	if e.IPv6 != "" {
		args = append(args, "--ipv6", "-o", hostIPv6Opt+"="+e.IPv6)
	}
	return args
}

// egressState also holds a network still while it is made, so a deploy never makes it without its addresses.
type egressState struct {
	mu   sync.Mutex
	path string
	nets map[string]egressAddrs
}

func (s *Service) networkEgress() *egressState {
	s.egressOnce.Do(func() {
		s.egress = &egressState{path: filepath.Join(s.dataBase, "network", "egress.json"), nets: map[string]egressAddrs{}}
		loadJSON(s.egress.path, &s.egress.nets)
	})
	return s.egress
}

// usedBy is a network leaving from addr, or "".
func (e *egressState) usedBy(addr string) string {
	e.mu.Lock()
	defer e.mu.Unlock()
	for n, a := range e.nets {
		if a.IPv4 == addr || a.IPv6 == addr {
			return n
		}
	}
	return ""
}

// usesIPv6: some network leaves from an IPv6 address, so it was made with IPv6.
func (e *egressState) usesIPv6() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, a := range e.nets {
		if a.IPv6 != "" {
			return true
		}
	}
	return false
}

// ensureTenantNetwork makes the stack's network when it is missing, with its egress addresses, and puts the proxy on it.
func (s *Service) ensureTenantNetwork(ctx context.Context, network string) error {
	if network == "" {
		return fmt.Errorf("no network was sent for this stack")
	}
	if !dockercli.IsTenantNetwork(network) {
		return fmt.Errorf("%q is not a tenant network", network)
	}
	e := s.networkEgress()
	e.mu.Lock()
	err := dockercli.EnsureNetwork(ctx, network, e.nets[network].createArgs()...)
	e.mu.Unlock()
	if err != nil {
		return err
	}
	if exists, _ := dockercli.State(ctx, traefikContainer); !exists {
		return nil
	}
	return dockercli.ConnectNetwork(ctx, network, traefikContainer)
}

func (s *Service) SetNetworkEgress(ctx context.Context, req *pb.SetNetworkEgressRequest) (*pb.SetNetworkEgressResponse, error) {
	name := req.GetNetwork()
	if !dockercli.IsTenantNetwork(name) {
		return nil, status.Errorf(codes.InvalidArgument, "%q is not a tenant network", name)
	}
	want := egressAddrs{}
	have := hostAddrs()
	for _, f := range []struct {
		raw  string
		v6   bool
		into *string
	}{{req.GetIpv4(), false, &want.IPv4}, {req.GetIpv6(), true, &want.IPv6}} {
		if f.raw == "" {
			continue
		}
		a, err := parseHostAddress(f.raw)
		if err != nil || a.Is6() != f.v6 {
			return nil, status.Errorf(codes.InvalidArgument, "%q is not an IPv%s address", f.raw, map[bool]string{false: "4", true: "6"}[f.v6])
		}
		if _, ok := have[a]; !ok {
			return nil, status.Errorf(codes.FailedPrecondition, "%s is not on this server: bind it first", a)
		}
		*f.into = a.String()
	}
	if want.IPv6 != "" {
		// Before docker makes the IPv6 network, which turns forwarding on.
		keepRARouteNow()
	}
	e := s.networkEgress()
	e.mu.Lock()
	defer e.mu.Unlock()
	if want == (egressAddrs{}) {
		delete(e.nets, name)
	} else {
		e.nets[name] = want
	}
	if err := saveJSON(e.path, e.nets); err != nil {
		return nil, status.Errorf(codes.Internal, "keep the network's egress: %v", err)
	}
	cur, exists, err := inspectEgress(ctx, name)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if !exists {
		if err := dockercli.EnsureNetwork(ctx, name, want.createArgs()...); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		return &pb.SetNetworkEgressResponse{}, nil
	}
	if cur.addrs == want && (want.IPv6 == "" || cur.ipv6) {
		return &pb.SetNetworkEgressResponse{}, nil
	}
	out, err := recreateNetwork(ctx, name, cur.addrs, want)
	s.bandwidth().kick()
	s.firewall().kick()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return out, nil
}

type networkEgressNow struct {
	addrs egressAddrs
	ipv6  bool
}

func inspectEgress(ctx context.Context, name string) (networkEgressNow, bool, error) {
	res, err := dockercli.Run(ctx, 15*time.Second, "network", "inspect", "--format", "{{json .Options}}|{{.EnableIPv6}}", name)
	if err != nil {
		return networkEgressNow{}, false, err
	}
	if res.Code != 0 {
		if strings.Contains(strings.ToLower(res.Stderr), "not found") {
			return networkEgressNow{}, false, nil
		}
		return networkEgressNow{}, false, fmt.Errorf("docker network inspect %s: %s", name, strings.TrimSpace(res.Stderr))
	}
	opts, ipv6, _ := strings.Cut(strings.TrimSpace(res.Stdout), "|")
	var o map[string]string
	_ = json.Unmarshal([]byte(opts), &o)
	return networkEgressNow{addrs: egressAddrs{IPv4: o[hostIPv4Opt], IPv6: o[hostIPv6Opt]}, ipv6: ipv6 == "true"}, true, nil
}

// recreateNetwork takes every container off the network, makes it again with the new addresses and puts them back
// with their aliases. They keep running; only this network is gone for that moment. A refused create puts it back.
func recreateNetwork(ctx context.Context, name string, from, to egressAddrs) (*pb.SetNetworkEgressResponse, error) {
	res, err := dockercli.Run(ctx, 15*time.Second, "ps", "-a", "--filter", "network="+name, "--format", "{{.Names}}")
	if err != nil || res.Code != 0 {
		return nil, fmt.Errorf("list the containers on %s: %v %s", name, err, res.Stderr)
	}
	type member struct {
		name    string
		aliases []string
	}
	var members []member
	for _, c := range splitLines(res.Stdout) {
		m := member{name: c}
		r, _ := dockercli.Run(ctx, 10*time.Second, "inspect", "--format",
			fmt.Sprintf("{{json (index .NetworkSettings.Networks %q).Aliases}}", name), c)
		_ = json.Unmarshal([]byte(strings.TrimSpace(r.Stdout)), &m.aliases)
		members = append(members, m)
	}
	for _, m := range members {
		if r, err := dockercli.Run(ctx, 30*time.Second, "network", "disconnect", "-f", name, m.name); err != nil || r.Code != 0 {
			return nil, fmt.Errorf("take %s off %s: %v %s", m.name, name, err, r.Stderr)
		}
	}
	if r, err := dockercli.Run(ctx, 30*time.Second, "network", "rm", name); err != nil || r.Code != 0 {
		return nil, fmt.Errorf("remove %s: %v %s", name, err, r.Stderr)
	}
	created := createNetwork(ctx, name, to)
	if created != nil {
		if err := createNetwork(ctx, name, from); err != nil {
			return nil, fmt.Errorf("%v, and the network could not be made again as it was: %v", created, err)
		}
	}
	out := &pb.SetNetworkEgressResponse{Recreated: created == nil}
	for _, m := range members {
		args := []string{"network", "connect"}
		for _, a := range m.aliases {
			args = append(args, "--alias", a)
		}
		if r, err := dockercli.Run(ctx, 30*time.Second, append(args, name, m.name)...); err != nil || r.Code != 0 {
			out.Failed = append(out.Failed, m.name)
		} else {
			out.Reconnected = append(out.Reconnected, m.name)
		}
	}
	if created != nil {
		return nil, fmt.Errorf("make %s with its new addresses: %v; it is back as it was", name, created)
	}
	return out, nil
}

func createNetwork(ctx context.Context, name string, e egressAddrs) error {
	res, err := dockercli.Run(ctx, 30*time.Second, append(append([]string{"network", "create"}, e.createArgs()...), name)...)
	if err == nil && res.Code != 0 {
		err = fmt.Errorf("%s", strings.TrimSpace(res.Stderr))
	}
	return err
}
