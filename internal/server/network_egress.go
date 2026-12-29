package server

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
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

// freeEgressOf takes addr off the networks nobody is on: gone from Docker, or left with the proxy alone, which go too.
// A network with containers still leaves from it, so the address stays.
func (s *Service) freeEgressOf(ctx context.Context, addr string) error {
	e := s.networkEgress()
	e.mu.Lock()
	defer e.mu.Unlock()
	empty := map[string][]string{}
	for n, a := range e.nets {
		if a.IPv4 != addr && a.IPv6 != addr {
			continue
		}
		// Stopped ones count: without their network they could not start again.
		on, err := containersOn(ctx, n)
		if err != nil {
			return status.Error(codes.Internal, err.Error())
		}
		if slices.ContainsFunc(on, func(c string) bool { return c != traefikContainer }) {
			return status.Errorf(codes.FailedPrecondition, "network %s leaves from %s: set its egress first", n, addr)
		}
		empty[n] = on
	}
	if len(empty) == 0 {
		return nil
	}
	defer s.bandwidth().kick()
	defer s.firewall().kick()
	ctx = context.WithoutCancel(ctx)
	for n, on := range empty {
		_, exists, err := inspectEgress(ctx, n)
		if err == nil && exists {
			var members []networkMember
			if members, err = membersOf(ctx, n, on); err == nil {
				err = removeNetwork(ctx, n, members)
			}
		}
		if err != nil {
			return status.Error(codes.Internal, err.Error())
		}
		delete(e.nets, n)
	}
	if err := saveJSON(e.path, e.nets); err != nil {
		return status.Errorf(codes.Internal, "forget the network's egress: %v", err)
	}
	return nil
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
		if want == (egressAddrs{}) {
			return &pb.SetNetworkEgressResponse{}, nil
		}
		if err := dockercli.EnsureNetwork(ctx, name, want.createArgs()...); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		return &pb.SetNetworkEgressResponse{}, nil
	}
	if cur.addrs == want && (want.IPv6 == "" || cur.ipv6) {
		return &pb.SetNetworkEgressResponse{}, nil
	}
	// Not cut short with the panel's call: halfway, the containers are on no network.
	out, err := recreateNetwork(context.WithoutCancel(ctx), name, cur.addrs, want)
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
	on, err := containersOn(ctx, name)
	if err != nil {
		return nil, err
	}
	members, err := membersOf(ctx, name, on)
	if err != nil {
		return nil, err
	}
	if err := removeNetwork(ctx, name, members); err != nil {
		return nil, err
	}
	created := createNetwork(ctx, name, to)
	if created != nil {
		if err := createNetwork(ctx, name, from); err != nil {
			return nil, fmt.Errorf("%v, and the network could not be made again as it was: %v", created, err)
		}
	}
	out := &pb.SetNetworkEgressResponse{Recreated: created == nil}
	out.Reconnected, out.Failed = connectMembers(ctx, name, members)
	if created != nil {
		return nil, fmt.Errorf("make %s with its new addresses: %v; it is back as it was", name, created)
	}
	return out, nil
}

// containersOn is every container on the network, stopped ones too.
func containersOn(ctx context.Context, name string) ([]string, error) {
	res, err := dockercli.Run(ctx, 15*time.Second, "ps", "-a", "--filter", "network="+name, "--format", "{{.Names}}")
	if err != nil || res.Code != 0 {
		return nil, fmt.Errorf("list the containers on %s: %s", name, combineErr(err, res.Stderr))
	}
	return splitLines(res.Stdout), nil
}

type networkMember struct {
	name    string
	aliases []string
}

// membersOf fails when Docker does not say a container's aliases: put back without them, nothing reaches it by name.
func membersOf(ctx context.Context, network string, on []string) ([]networkMember, error) {
	var members []networkMember
	for _, c := range on {
		m := networkMember{name: c}
		r, err := dockercli.Run(ctx, 10*time.Second, "inspect", "--format",
			fmt.Sprintf("{{json (index .NetworkSettings.Networks %q).Aliases}}", network), c)
		if err != nil || r.Code != 0 && !strings.Contains(strings.ToLower(r.Stderr), "no such") {
			return nil, fmt.Errorf("read the names %s has on %s: %s", c, network, combineErr(err, r.Stderr))
		}
		_ = json.Unmarshal([]byte(strings.TrimSpace(r.Stdout)), &m.aliases)
		members = append(members, m)
	}
	return members, nil
}

func connectMembers(ctx context.Context, network string, members []networkMember) (on, failed []string) {
	for _, m := range members {
		args := []string{"network", "connect"}
		for _, a := range m.aliases {
			args = append(args, "--alias", a)
		}
		if r, err := dockercli.Run(ctx, 30*time.Second, append(args, network, m.name)...); err != nil || r.Code != 0 {
			failed = append(failed, m.name)
		} else {
			on = append(on, m.name)
		}
	}
	return on, failed
}

// removeNetwork leaves the members as they were when the network cannot go: a deploy may have just joined it.
func removeNetwork(ctx context.Context, name string, members []networkMember) error {
	for _, m := range members {
		// One that is gone fails here; one still on it makes the rm fail.
		_, _ = dockercli.Run(ctx, 30*time.Second, "network", "disconnect", "-f", name, m.name)
	}
	if r, err := dockercli.Run(ctx, 30*time.Second, "network", "rm", name); err != nil || r.Code != 0 {
		connectMembers(ctx, name, members)
		return fmt.Errorf("remove %s: %s", name, combineErr(err, r.Stderr))
	}
	return nil
}

func createNetwork(ctx context.Context, name string, e egressAddrs) error {
	res, err := dockercli.Run(ctx, 30*time.Second, append(append([]string{"network", "create"}, e.createArgs()...), name)...)
	if err == nil && res.Code != 0 {
		err = fmt.Errorf("%s", strings.TrimSpace(res.Stderr))
	}
	return err
}
