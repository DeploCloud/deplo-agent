package hostinfo

import (
	"net"
	"reflect"
	"slices"
	"testing"

	"github.com/DeploCloud/deplo-agent/internal/hostmetrics"
)

func cidr(t *testing.T, s string) net.Addr {
	t.Helper()
	ip, n, err := net.ParseCIDR(s)
	if err != nil {
		t.Fatal(err)
	}
	n.IP = ip
	return n
}

func TestPublicOf_keepsOnlyAddressesTheInternetCanReach(t *testing.T) {
	in := []net.Addr{
		cidr(t, "203.0.113.10/24"),
		cidr(t, "2001:db8:1::10/64"),
		cidr(t, "10.0.0.5/8"),
		cidr(t, "172.17.0.1/16"),
		cidr(t, "192.168.1.2/24"),
		cidr(t, "100.64.1.1/10"),
		cidr(t, "127.0.0.1/8"),
		cidr(t, "::1/128"),
		cidr(t, "fe80::1/64"),
		cidr(t, "fd00::1/64"),
		cidr(t, "203.0.113.10/32"),
		cidr(t, "192.0.0.1/32"),
	}
	got := publicOf(in)
	want := []string{"203.0.113.10", "2001:db8:1::10"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("publicOf = %v, want %v", got, want)
	}
}

func TestSkipNetIface_skipsBridgesAndVeths(t *testing.T) {
	for _, name := range []string{"lo", "docker0", "br-1a2b3c", "veth12ab"} {
		if !hostmetrics.SkipNetIface(name) {
			t.Errorf("%s should be skipped", name)
		}
	}
	for _, name := range []string{"eth0", "ens3", "enp1s0", "wg0"} {
		if hostmetrics.SkipNetIface(name) {
			t.Errorf("%s should be read", name)
		}
	}
}

func TestOutgoingFirst_putsTheUsualAddressAheadOfItsFamily(t *testing.T) {
	all := publicOf([]net.Addr{
		cidr(t, "203.0.113.10/24"),
		cidr(t, "2001:db8:1::10/64"),
		cidr(t, "203.0.113.11/24"),
		cidr(t, "203.0.113.12/24"),
		cidr(t, "2001:db8:1::11/64"),
	})
	for _, c := range []struct {
		name string
		out  []string
		want []string
	}{
		{"both", []string{"203.0.113.12", "2001:db8:1::11"},
			[]string{"203.0.113.12", "203.0.113.10", "2001:db8:1::11", "2001:db8:1::10", "203.0.113.11"}},
		{"already first", []string{"203.0.113.10", "2001:db8:1::10"}, all},
		{"behind NAT or no way out", []string{"10.0.0.5", ""}, all},
	} {
		if got := outgoingFirst(all, c.out...); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

func TestOutgoing_isAnAddressOfThisHost(t *testing.T) {
	out := outgoing("udp4", "127.0.0.1:53")
	if out != "127.0.0.1" {
		t.Fatalf("outgoing = %q", out)
	}
	if out := outgoing("udp4", "not an address"); out != "" {
		t.Fatalf("outgoing = %q, want none", out)
	}
}

func TestReachable_keepsAPrivateWayOut(t *testing.T) {
	for _, c := range []struct{ in, want []string }{
		{[]string{"10.0.0.5", "2001:db8:1::10"}, []string{"10.0.0.5", "2001:db8:1::10"}},
		{[]string{"192.0.0.1", ""}, []string{}},
	} {
		if got := reachable(slices.Clone(c.in)...); !slices.Equal(got, c.want) {
			t.Errorf("reachable(%v) = %v, want %v", c.in, got, c.want)
		}
	}
}
