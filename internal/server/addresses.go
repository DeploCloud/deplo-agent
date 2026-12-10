package server

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/atomicfile"
)

// A dedicated address lives in addresses.json and in a oneshot unit ordered before Docker, which also lets a port
// bind to an address not up yet: at boot the interface can drop it, and Docker gave up on the container (lab1).
const addressUnit = "deplo-addresses.service"

var nonlocalBind = []string{"/proc/sys/net/ipv4/ip_nonlocal_bind", "/proc/sys/net/ipv6/ip_nonlocal_bind"}

// runIP runs the ip command; a var so tests can stand in for the host.
var runIP = func(ctx context.Context, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, "ip", args...).CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("ip %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}

// hostAddrs is every address on the host's interfaces, and the interface holding it.
var hostAddrs = func() map[netip.Addr]string {
	out := map[netip.Addr]string{}
	ifaces, _ := net.Interfaces()
	for _, ifc := range ifaces {
		addrs, _ := ifc.Addrs()
		for _, a := range addrs {
			if n, ok := a.(*net.IPNet); ok {
				if ip, ok := netip.AddrFromSlice(n.IP); ok {
					out[ip.Unmap()] = ifc.Name
				}
			}
		}
	}
	return out
}

type addressState struct {
	mu    sync.Mutex
	path  string
	addrs map[string]string // address -> interface
}

func (s *Service) addresses() *addressState {
	s.addrOnce.Do(func() {
		s.addrs = &addressState{path: filepath.Join(s.dataBase, "network", "addresses.json"), addrs: map[string]string{}}
		loadJSON(s.addrs.path, &s.addrs.addrs)
	})
	return s.addrs
}

func parseHostAddress(raw string) (netip.Addr, error) {
	a, err := netip.ParseAddr(strings.TrimSpace(raw))
	if err != nil || a.Zone() != "" || a.Is4In6() || a.IsUnspecified() || a.IsLoopback() || a.IsMulticast() ||
		a.IsLinkLocalUnicast() {
		return netip.Addr{}, status.Errorf(codes.InvalidArgument, "%q is not an address a server can hand out", raw)
	}
	return a, nil
}

// addrArgs is the `ip addr replace` of one address: never the host's own source for IPv6, and no duplicate
// detection to wait out.
func addrArgs(a netip.Addr, iface string) []string {
	if a.Is4() {
		return []string{"-4", "addr", "replace", a.String() + "/32", "dev", iface}
	}
	return []string{"-6", "addr", "replace", a.String() + "/128", "dev", iface, "nodad", "preferred_lft", "0"}
}

func (s *Service) BindAddress(ctx context.Context, req *pb.BindAddressRequest) (*pb.BindAddressResponse, error) {
	a, err := parseHostAddress(req.GetAddress())
	if err != nil {
		return nil, err
	}
	iface := req.GetInterface()
	if iface != "" && !bridgeName.MatchString(iface) {
		return nil, status.Errorf(codes.InvalidArgument, "%q is not an interface name", iface)
	}
	st := s.addresses()
	st.mu.Lock()
	defer st.mu.Unlock()
	was, ours := st.addrs[a.String()]
	if on, found := hostAddrs()[a]; found && !ours {
		return &pb.BindAddressResponse{Interface: on}, nil
	}
	if iface == "" && ours {
		// Bound already: the host routes it through lo now.
		iface = was
	}
	if iface == "" {
		if iface, err = routeDevice(ctx, a); err != nil {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
	}
	if _, err := runIP(ctx, addrArgs(a, iface)...); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	st.addrs[a.String()] = iface
	if err := st.persist(ctx); err != nil {
		return nil, status.Errorf(codes.Internal, "keep the address across a reboot: %v", err)
	}
	return &pb.BindAddressResponse{Interface: iface, Managed: true}, nil
}

func (s *Service) UnbindAddress(ctx context.Context, req *pb.UnbindAddressRequest) (*pb.UnbindAddressResponse, error) {
	a, err := parseHostAddress(req.GetAddress())
	if err != nil {
		return nil, err
	}
	if n := s.networkEgress().usedBy(a.String()); n != "" {
		return nil, status.Errorf(codes.FailedPrecondition, "network %s leaves from %s: set its egress first", n, a)
	}
	st := s.addresses()
	st.mu.Lock()
	defer st.mu.Unlock()
	iface, ours := st.addrs[a.String()]
	if !ours {
		return &pb.UnbindAddressResponse{}, nil
	}
	if _, found := hostAddrs()[a]; found {
		bits := "/32"
		if a.Is6() {
			bits = "/128"
		}
		if _, err := runIP(ctx, "addr", "del", a.String()+bits, "dev", iface); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	}
	delete(st.addrs, a.String())
	if err := st.persist(ctx); err != nil {
		return nil, status.Errorf(codes.Internal, "forget the address: %v", err)
	}
	return &pb.UnbindAddressResponse{Removed: true}, nil
}

// routeDevice is the interface the host sends traffic for a through: the one its subnet or default route is on.
func routeDevice(ctx context.Context, a netip.Addr) (string, error) {
	out, err := runIP(ctx, "-j", "route", "get", a.String())
	if err != nil {
		return "", fmt.Errorf("no route to %s on this server: name the interface", a)
	}
	var routes []struct{ Dev string }
	if json.Unmarshal([]byte(out), &routes) != nil || len(routes) == 0 || !bridgeName.MatchString(routes[0].Dev) ||
		routes[0].Dev == "lo" {
		return "", fmt.Errorf("no interface routes %s on this server: name the interface", a)
	}
	return routes[0].Dev, nil
}

// persist writes the state and the unit that puts the addresses back at boot; the last one gone takes the unit.
func (st *addressState) persist(ctx context.Context) error {
	if err := saveJSON(st.path, st.addrs); err != nil {
		return err
	}
	unit := filepath.Join(unitDir, addressUnit)
	if len(st.addrs) == 0 {
		_ = systemctl(ctx, "disable", addressUnit)
		if err := os.Remove(unit); err != nil && !os.IsNotExist(err) {
			return err
		}
		return systemctl(ctx, "daemon-reload")
	}
	for _, f := range nonlocalBind {
		_ = os.WriteFile(f, []byte("1"), 0o644)
	}
	ip, err := exec.LookPath("ip")
	if err != nil {
		ip = "/usr/sbin/ip"
	}
	if err := atomicfile.Write(unit, []byte(renderAddressUnit(ip, st.addrs)), 0o644); err != nil {
		return err
	}
	if err := systemctl(ctx, "daemon-reload"); err != nil {
		return err
	}
	return systemctl(ctx, "enable", addressUnit)
}

func renderAddressUnit(ip string, addrs map[string]string) string {
	var w strings.Builder
	w.WriteString("[Unit]\nDescription=Deplo dedicated addresses\nWants=network-online.target\n" +
		"After=network-online.target\nBefore=docker.service\n\n[Service]\nType=oneshot\nRemainAfterExit=yes\n")
	fmt.Fprintf(&w, "ExecStart=-/bin/sh -c 'echo 1 > %s; echo 1 > %s'\n", nonlocalBind[0], nonlocalBind[1])
	keys := make([]string, 0, len(addrs))
	for k := range addrs {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		if a, err := netip.ParseAddr(k); err == nil && bridgeName.MatchString(addrs[k]) {
			// "-": one interface gone at boot never keeps the others off.
			fmt.Fprintf(&w, "ExecStart=-%s %s\n", ip, strings.Join(addrArgs(a, addrs[k]), " "))
		}
	}
	w.WriteString("\n[Install]\nWantedBy=multi-user.target\n")
	return w.String()
}

// restoreAddresses puts back a bound address the host lost: no unit ran, or its interface went down and up.
func (s *Service) restoreAddresses(ctx context.Context) {
	st := s.addresses()
	st.mu.Lock()
	defer st.mu.Unlock()
	if len(st.addrs) == 0 {
		return
	}
	for _, f := range nonlocalBind {
		_ = os.WriteFile(f, []byte("1"), 0o644)
	}
	have := hostAddrs()
	for k, iface := range st.addrs {
		a, err := netip.ParseAddr(k)
		if _, ok := have[a]; ok || err != nil {
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		if _, err := runIP(cctx, addrArgs(a, iface)...); err != nil {
			log.Printf("deplo-agent: put back address %s: %v", k, err)
		}
		cancel()
	}
}
