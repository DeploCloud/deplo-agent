package server

import (
	"context"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// addressHost stands in for the host's interfaces and the ip command; it returns the ip calls.
func addressHost(t *testing.T, have map[netip.Addr]string) *[]string {
	t.Helper()
	quotaHost(t)
	wasIP, wasAddrs, wasNL := runIP, hostAddrs, nonlocalBind
	dir := t.TempDir()
	nonlocalBind = []string{filepath.Join(dir, "4"), filepath.Join(dir, "6")}
	calls := &[]string{}
	runIP = func(_ context.Context, args ...string) (string, error) {
		*calls = append(*calls, strings.Join(args, " "))
		if args[0] == "-j" {
			return `[{"dst":"2001:db8::20","dev":"eth0","prefsrc":"2001:db8::1"}]`, nil
		}
		return "", nil
	}
	hostAddrs = func() map[netip.Addr]string { return have }
	t.Cleanup(func() { runIP, hostAddrs, nonlocalBind = wasIP, wasAddrs, wasNL })
	return calls
}

func TestBindAddress_bindsOnTheRoutedInterfaceAndKeepsItForBoot(t *testing.T) {
	calls := addressHost(t, map[netip.Addr]string{})
	s := &Service{dataBase: t.TempDir()}
	got, err := s.BindAddress(t.Context(), &pb.BindAddressRequest{Address: "2001:db8::20"})
	if err != nil || got.GetInterface() != "eth0" || !got.GetManaged() {
		t.Fatalf("BindAddress = %v, %v", got, err)
	}
	if want := "-6 addr replace 2001:db8::20/128 dev eth0 nodad preferred_lft 0"; (*calls)[1] != want {
		t.Fatalf("ip was asked %q, want %q", *calls, want)
	}
	if _, err := s.BindAddress(t.Context(), &pb.BindAddressRequest{Address: "203.0.113.20", Interface: "eth1"}); err != nil {
		t.Fatal(err)
	}
	unit := readUnit(t, addressUnit)
	for _, want := range []string{
		"Before=docker.service",
		// A port published on it binds even while the address is not up yet.
		"ExecStart=-/bin/sh -c 'echo 1 > " + nonlocalBind[0],
		" -6 addr replace 2001:db8::20/128 dev eth0 nodad preferred_lft 0\n",
		" -4 addr replace 203.0.113.20/32 dev eth1\n",
	} {
		if !strings.Contains(unit, want) {
			t.Fatalf("unit misses %q:\n%s", want, unit)
		}
	}
	// Asked again once it is up, it stays on its interface, not the lo the host routes it through now.
	hostAddrs = func() map[netip.Addr]string {
		return map[netip.Addr]string{netip.MustParseAddr("2001:db8::20"): "eth0"}
	}
	if got, err := s.BindAddress(t.Context(), &pb.BindAddressRequest{Address: "2001:db8::20"}); err != nil || got.GetInterface() != "eth0" {
		t.Fatalf("BindAddress again = %v, %v", got, err)
	}
	// A restart of the agent finds them again.
	again := &Service{dataBase: s.dataBase}
	if again.addresses().addrs["203.0.113.20"] != "eth1" {
		t.Fatalf("state after a restart: %v", again.addresses().addrs)
	}
}

func TestBindAddress_leavesTheOperatorsAddressAlone(t *testing.T) {
	op := netip.MustParseAddr("203.0.113.9")
	calls := addressHost(t, map[netip.Addr]string{op: "ens3"})
	s := &Service{dataBase: t.TempDir()}
	got, err := s.BindAddress(t.Context(), &pb.BindAddressRequest{Address: op.String()})
	if err != nil || got.GetManaged() || got.GetInterface() != "ens3" || len(*calls) != 0 {
		t.Fatalf("BindAddress = %v, %v; ip %q", got, err, *calls)
	}
	un, err := s.UnbindAddress(t.Context(), &pb.UnbindAddressRequest{Address: op.String()})
	if err != nil || un.GetRemoved() || len(*calls) != 0 {
		t.Fatalf("UnbindAddress removed the operator's address: %v %v %q", un, err, *calls)
	}
	for _, bad := range []string{"", "127.0.0.1", "fe80::1", "::", "224.0.0.1", "10.0.0.1/24"} {
		if _, err := s.BindAddress(t.Context(), &pb.BindAddressRequest{Address: bad}); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("BindAddress(%q) = %v", bad, err)
		}
	}
}

func TestUnbindAddress_refusesWhileANetworkLeavesFromIt(t *testing.T) {
	a := netip.MustParseAddr("2001:db8::20")
	calls := addressHost(t, map[netip.Addr]string{})
	// The customer's container is stopped: it needs its network to start again.
	argv := dockerOnPath(t, `case "$1 $2" in "ps -a") printf 'deplo-traefik\ndeplo-web\n';; esac`)
	s := &Service{dataBase: t.TempDir()}
	if _, err := s.BindAddress(t.Context(), &pb.BindAddressRequest{Address: a.String()}); err != nil {
		t.Fatal(err)
	}
	s.networkEgress().nets["deplo-env-x"] = egressAddrs{IPv6: a.String()}
	if _, err := s.UnbindAddress(t.Context(), &pb.UnbindAddressRequest{Address: a.String()}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("unbind under a network: %v", err)
	}
	if log := strings.Join(argv(), "\n"); strings.Contains(log, "network rm") || strings.Contains(log, "disconnect") {
		t.Fatalf("a network in use was touched:\n%s", log)
	}
	delete(s.networkEgress().nets, "deplo-env-x")
	hostAddrs = func() map[netip.Addr]string { return map[netip.Addr]string{a: "eth0"} }
	got, err := s.UnbindAddress(t.Context(), &pb.UnbindAddressRequest{Address: a.String()})
	if err != nil || !got.GetRemoved() || (*calls)[len(*calls)-1] != "addr del 2001:db8::20/128 dev eth0" {
		t.Fatalf("UnbindAddress = %v, %v; ip %q", got, err, *calls)
	}
	// The last one gone takes the unit with it.
	if _, err := os.Stat(filepath.Join(unitDir, addressUnit)); !os.IsNotExist(err) {
		t.Fatalf("the unit stayed: %v", err)
	}
}

// A team's last App gone, or a preview torn down, leaves its network in egress.json: the panel no longer names it.
func TestUnbindAddress_letsGoOfNetworksNobodyIsOn(t *testing.T) {
	a := netip.MustParseAddr("203.0.113.20")
	addressHost(t, map[netip.Addr]string{a: "eth0"})
	argv := dockerOnPath(t, `case "$*" in
"network inspect"*deplo-env-gone) echo "Error: network deplo-env-gone not found" >&2; exit 1;;
"network inspect"*) echo '{"com.docker.network.host_ipv4":"203.0.113.20"}|false';;
"ps -a"*network=deplo-env-empty*) echo deplo-traefik;;
esac`)
	s := &Service{dataBase: t.TempDir()}
	s.addresses().addrs[a.String()] = "eth0"
	nets := s.networkEgress().nets
	nets["deplo-env-gone"] = egressAddrs{IPv4: a.String()}
	nets["deplo-env-empty"] = egressAddrs{IPv4: a.String()}
	nets["deplo-env-other"] = egressAddrs{IPv4: "203.0.113.21"}
	got, err := s.UnbindAddress(t.Context(), &pb.UnbindAddressRequest{Address: a.String()})
	if err != nil || !got.GetRemoved() {
		t.Fatalf("UnbindAddress = %v, %v", got, err)
	}
	log := strings.Join(argv(), "\n")
	off, rm := strings.Index(log, "network disconnect -f deplo-env-empty deplo-traefik"), strings.Index(log, "network rm deplo-env-empty")
	if off < 0 || rm < off || strings.Contains(log, "network rm deplo-env-gone") || strings.Contains(log, "deplo-env-other") {
		t.Fatalf("docker was asked:\n%s", log)
	}
	again := (&Service{dataBase: s.dataBase}).networkEgress().nets
	if len(again) != 1 || again["deplo-env-other"].IPv4 == "" {
		t.Fatalf("egress kept after a restart: %v", again)
	}
}

func TestUnbindAddress_staysWhenDockerDoesNotAnswer(t *testing.T) {
	a := netip.MustParseAddr("203.0.113.20")
	calls := addressHost(t, map[netip.Addr]string{a: "eth0"})
	dockerOnPath(t, `echo "Cannot connect to the Docker daemon" >&2; exit 1`)
	s := &Service{dataBase: t.TempDir()}
	s.addresses().addrs[a.String()] = "eth0"
	s.networkEgress().nets["deplo-env-x"] = egressAddrs{IPv4: a.String()}
	if _, err := s.UnbindAddress(t.Context(), &pb.UnbindAddressRequest{Address: a.String()}); err == nil {
		t.Fatal("unbound an address without knowing who is on its network")
	}
	if len(*calls) != 0 || s.networkEgress().nets["deplo-env-x"].IPv4 == "" {
		t.Fatalf("ip %q, egress %v", *calls, s.networkEgress().nets)
	}
}

func TestCheckPort_testsOneAddressOfTheServer(t *testing.T) {
	addressHost(t, map[netip.Addr]string{netip.MustParseAddr("127.0.0.1"): "lo"})
	s := &Service{}
	got, _ := s.CheckPort(t.Context(), &pb.CheckPortRequest{Port: 8080, Address: "203.0.113.20"})
	if got.GetAvailable() || !strings.Contains(got.GetReason(), "not an address of this server") {
		t.Fatalf("CheckPort on a foreign address = %v", got)
	}
	got, _ = s.CheckPort(t.Context(), &pb.CheckPortRequest{Port: 1, Address: "127.0.0.1"})
	if got.GetReason() == "" && !got.GetAvailable() {
		t.Fatalf("CheckPort = %v", got)
	}
}
