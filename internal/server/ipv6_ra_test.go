package server

import (
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

const ifInet6 = `2a077e87546d0000be2411fffe576564 02 40 00 100 eth0
fe80000000000000be2411fffe576564 02 40 20 80 eth0
2a01000000000000000000000000beef 03 40 00 80 eth1
fd911b36b0a900000000000000000002 04 40 00 80 br-1
00000000000000000000000000000001 01 80 10 80 lo
`

func TestRaDevices_onlyGlobalAddressesFromAdverts(t *testing.T) {
	got := raDevices(strings.NewReader(ifInet6))
	if !reflect.DeepEqual(got, []string{"eth0"}) {
		t.Fatalf("got %v, want [eth0]", got)
	}
}

// raHost is a host whose eth0 takes its IPv6 route from adverts, with egress saved as given.
func raHost(t *testing.T, egress map[string]egressAddrs) *Service {
	t.Helper()
	dir := t.TempDir()
	was := [3]string{procIfInet6, ipv6Conf, sysctlDir}
	t.Cleanup(func() { procIfInet6, ipv6Conf, sysctlDir = was[0], was[1], was[2] })
	procIfInet6, ipv6Conf, sysctlDir = filepath.Join(dir, "if_inet6"), filepath.Join(dir, "conf"), filepath.Join(dir, "sysctl.d")
	for _, d := range []string{filepath.Join(ipv6Conf, "eth0"), sysctlDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	_ = os.WriteFile(procIfInet6, []byte(ifInet6), 0o644)
	_ = os.WriteFile(filepath.Join(ipv6Conf, "eth0", "accept_ra"), []byte("1\n"), 0o644)
	s := &Service{dataBase: filepath.Join(dir, "data")}
	if egress != nil {
		if err := saveJSON(filepath.Join(s.dataBase, "network", "egress.json"), egress); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func TestKeepRARoute_turnsOneIntoTwoAndKeepsIt(t *testing.T) {
	s := raHost(t, map[string]egressAddrs{"deplo-env-a": {IPv6: "2001:db8::20"}})
	s.keepRARoute()
	if b, _ := os.ReadFile(filepath.Join(ipv6Conf, "eth0", "accept_ra")); string(b) != "2\n" {
		t.Fatalf("accept_ra = %q", b)
	}
	if b, _ := os.ReadFile(filepath.Join(sysctlDir, "60-deplo-ipv6-ra-eth0.conf")); !strings.Contains(string(b), "eth0/accept_ra = 2") {
		t.Fatalf("not kept across a reboot: %q", b)
	}
	// An admin's 0 (no adverts at all) is theirs: left alone.
	_ = os.WriteFile(filepath.Join(ipv6Conf, "eth0", "accept_ra"), []byte("0\n"), 0o644)
	s.keepRARoute()
	if b, _ := os.ReadFile(filepath.Join(ipv6Conf, "eth0", "accept_ra")); string(b) != "0\n" {
		t.Fatalf("changed an admin's 0: %q", b)
	}
}

func TestKeepRARoute_leavesAHostWithoutIPv6EgressAlone(t *testing.T) {
	for name, egress := range map[string]map[string]egressAddrs{
		"nothing saved": nil,
		"IPv4 only":     {"deplo-env-a": {IPv4: "203.0.113.20"}},
	} {
		s := raHost(t, egress)
		s.keepRARoute()
		if b, _ := os.ReadFile(filepath.Join(ipv6Conf, "eth0", "accept_ra")); string(b) != "1\n" {
			t.Errorf("%s: accept_ra = %q", name, b)
		}
		if files, _ := os.ReadDir(sysctlDir); len(files) != 0 {
			t.Errorf("%s: wrote %v", name, files)
		}
	}
}

func TestSetNetworkEgress_keepsRouterAdvertsBeforeAnIPv6Network(t *testing.T) {
	addressHost(t, map[netip.Addr]string{netip.MustParseAddr("203.0.113.20"): "eth0", netip.MustParseAddr("2001:db8::20"): "eth0"})
	s := raHost(t, nil)
	acceptRA := filepath.Join(ipv6Conf, "eth0", "accept_ra")
	seen := filepath.Join(t.TempDir(), "seen")
	dockerOnPath(t, `case "$1 $2" in
"network inspect") echo "Error: network not found" >&2; exit 1;;
"network create") cat '`+acceptRA+`' >> '`+seen+`';;
esac`)
	if _, err := s.SetNetworkEgress(t.Context(), &pb.SetNetworkEgressRequest{Network: "deplo-env-a", Ipv4: "203.0.113.20"}); err != nil {
		t.Fatal(err)
	}
	if files, _ := os.ReadDir(sysctlDir); len(files) != 0 {
		t.Fatalf("an IPv4 egress wrote %v", files)
	}
	if _, err := s.SetNetworkEgress(t.Context(), &pb.SetNetworkEgressRequest{Network: "deplo-env-b", Ipv6: "2001:db8::20"}); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(seen); string(b) != "1\n2\n" {
		t.Fatalf("accept_ra as docker made each network: %q, want 1 then 2", b)
	}
	if _, err := os.Stat(filepath.Join(sysctlDir, "60-deplo-ipv6-ra-eth0.conf")); err != nil {
		t.Fatalf("not kept across a reboot: %v", err)
	}
}
