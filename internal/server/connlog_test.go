package server

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/conntrack"
)

func TestConnIndex_attributesAFlowOutOfAContainerOnly(t *testing.T) {
	was := loadConnIndex
	loadConnIndex = func(context.Context) ([]subnet, map[netip.Addr]ctrInfo) {
		return []subnet{
				{netip.MustParsePrefix("172.18.0.0/16"), "deplo-env-a"},
				{netip.MustParsePrefix("172.19.0.0/16"), "proxy_default"},
				{netip.MustParsePrefix("172.17.0.0/16"), "bridge"},
			}, map[netip.Addr]ctrInfo{
				netip.MustParseAddr("172.18.0.2"): {name: "/deplo-web", app: testApp, slug: "web", team: testTeam},
				netip.MustParseAddr("172.19.0.2"): {name: "/deplo-dns-cache", platform: true},
			}
	}
	wasHost := connHostAddrs
	connHostAddrs = func() map[netip.Addr]bool {
		return map[netip.Addr]bool{netip.MustParseAddr("203.0.113.1"): true, netip.MustParseAddr("172.18.0.1"): true}
	}
	t.Cleanup(func() { loadConnIndex, connHostAddrs = was, wasHost })
	ip := netip.MustParseAddr
	now := time.UnixMilli(1765400000000)
	x := &connIndex{}
	row, ok := x.row(t.Context(), conntrack.Flow{Proto: 6, Src: ip("172.18.0.2"), Dst: ip("198.51.100.7"), SrcPort: 40000, DstPort: 25,
		ReplySrc: ip("198.51.100.7"), ReplyDst: ip("203.0.113.20")}, now)
	want := connRow{T: now.UnixMilli(), Proto: "tcp", Src: "172.18.0.2", SPort: 40000, Dst: "198.51.100.7", DPort: 25,
		Egress: "203.0.113.20", Net: "deplo-env-a", Ctr: "deplo-web", App: testApp, Slug: "web", Team: testTeam}
	if !ok || row != want {
		t.Fatalf("row = %+v, %v; want %+v", row, ok, want)
	}
	for name, f := range map[string]conntrack.Flow{
		"the host's own":         {Proto: 6, Src: ip("203.0.113.1"), Dst: ip("198.51.100.7")},
		"to another container":   {Proto: 6, Src: ip("172.18.0.2"), Dst: ip("172.18.0.3")},
		"to a port it publishes": {Proto: 6, Src: ip("172.18.0.2"), Dst: ip("203.0.113.1"), ReplySrc: ip("172.18.0.9")},
		"from the platform":      {Proto: 17, Src: ip("172.19.0.2"), Dst: ip("1.1.1.1")},
		"igmp from the gateway":  {Proto: 2, Src: ip("172.18.0.1"), Dst: ip("224.0.0.22")},
		"to the host's address":  {Proto: 6, Src: ip("172.18.0.2"), Dst: ip("203.0.113.1"), DstPort: 22},
		"to cloud metadata":      {Proto: 6, Src: ip("172.18.0.2"), Dst: ip("169.254.169.254"), DstPort: 80},
		"to multicast":           {Proto: 17, Src: ip("172.18.0.2"), Dst: ip("ff02::fb"), DstPort: 5353},
		"a helper on the bridge": {Proto: 6, Src: ip("172.17.0.5"), Dst: ip("198.51.100.7"), DstPort: 443},
		"to broadcast":           {Proto: 17, Src: ip("172.18.0.2"), Dst: ip("255.255.255.255"), DstPort: 67},
	} {
		if _, ok := x.row(t.Context(), f, now); ok {
			t.Fatalf("%s was logged", name)
		}
	}
}

func TestSliceTeam_readsTheTeamOfACgroupParent(t *testing.T) {
	for in, want := range map[string]string{
		"deplo-t-" + testTeam + "-" + testApp + ".slice": testTeam,
		"deplo-t-" + testTeam + "-build.slice":           testTeam,
		"":                                               "",
		"deplo-t-../x.slice":                             "",
	} {
		if got := sliceTeam(in); got != want {
			t.Fatalf("sliceTeam(%q) = %q, want %q", in, got, want)
		}
	}
}
