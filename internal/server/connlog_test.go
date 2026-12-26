package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/conntrack"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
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
	x := &connIndex{}
	x.add(readConnView(t.Context()))
	now := time.Now()
	row, ok, _ := x.row(seenFlow{conntrack.Flow{Proto: 6, Src: ip("172.18.0.2"), Dst: ip("198.51.100.7"), SrcPort: 40000, DstPort: 25,
		ReplySrc: ip("198.51.100.7"), ReplyDst: ip("203.0.113.20")}, now}, false)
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
		if _, ok, _ := x.row(seenFlow{f, now}, false); ok {
			t.Fatalf("%s was logged", name)
		}
	}
}

// Docker hands a freed address to the next container: a row names who had it at that moment, or nobody.
func TestKeepConnections_namesWhoHadTheAddressThen(t *testing.T) {
	const ms = time.Millisecond
	type step struct {
		at      time.Duration
		who     string // the address is this team's from now; "-" for nobody's
		late    time.Duration
		connect bool
	}
	for name, c := range map[string]struct {
		steps    []step
		readTime time.Duration
		want     []string
	}{
		"the network of another team, 29 s after a read": {
			[]step{{at: 0, who: "alpha"}, {at: 5000 * ms, connect: true}, {at: 6000 * ms, who: "-"}, {at: 6010 * ms, who: "beta"},
				{at: 29_000 * ms, connect: true}}, 50 * ms, []string{"alpha", "beta"}},
		"the first moments of the new one": {
			[]step{{at: 0, who: "alpha"}, {at: 5000 * ms, connect: true}, {at: 5010 * ms, who: "-"}, {at: 5020 * ms, who: "beta"},
				{at: 5025 * ms, connect: true}}, 50 * ms, []string{"alpha", "beta"}},
		"an event that comes in late": {
			[]step{{at: 0, who: "alpha"}, {at: 5000 * ms, who: "-", late: 400 * ms}, {at: 5010 * ms, who: "beta", late: 400 * ms},
				{at: 5020 * ms, connect: true}}, 50 * ms, []string{"beta"}},
		"a container that lives half a second": {
			[]step{{at: 0, who: "-"}, {at: 5000 * ms, who: "beta"}, {at: 5200 * ms, connect: true}, {at: 5500 * ms, who: "-"}},
			50 * ms, []string{"beta"}},
		"changed again before Docker was read": {
			[]step{{at: 0, who: "alpha"}, {at: 5000 * ms, who: "beta"}, {at: 5100 * ms, connect: true}, {at: 5200 * ms, who: "gamma"}},
			300 * ms, []string{""}},
		"Docker does not answer": {
			[]step{{at: 0, who: "alpha"}, {at: 5000 * ms, who: "beta"}, {at: 5100 * ms, connect: true}}, time.Hour, []string{""}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				wasLoad, wasHost, wasWatch := loadConnIndex, connHostAddrs, watchNetworks
				t.Cleanup(func() { loadConnIndex, connHostAddrs, watchNetworks = wasLoad, wasHost, wasWatch })
				ip := netip.MustParseAddr
				var mu sync.Mutex
				who := c.steps[0].who
				first := true
				connHostAddrs = func() map[netip.Addr]bool { return nil }
				loadConnIndex = func(ctx context.Context) ([]subnet, map[netip.Addr]ctrInfo) {
					mu.Lock()
					now, wait := who, c.readTime
					if first {
						first, wait = false, ms
					}
					mu.Unlock()
					sleepCtx(ctx, wait)
					if ctx.Err() != nil {
						return nil, nil
					}
					if now == "-" {
						return []subnet{{netip.MustParsePrefix("10.9.0.0/16"), "other"}}, nil
					}
					return []subnet{{netip.MustParsePrefix("172.20.0.0/16"), "deplo-team-" + now}},
						map[netip.Addr]ctrInfo{ip("172.20.0.2"): {id: now, name: now, app: now, team: now}}
				}
				events := make(chan netChange, 16)
				watchNetworks = func(ctx context.Context, changes chan<- netChange) {
					for {
						select {
						case e := <-events:
							changes <- e
						case <-ctx.Done():
							return
						}
					}
				}
				l := (&Service{dataBase: t.TempDir()}).serverLogs()
				flows := make(chan seenFlow, 16)
				done := make(chan struct{})
				go func() { defer close(done); l.keepConnections(t.Context(), flows) }()
				start := time.Now()
				for _, st := range c.steps[1:] {
					time.Sleep(time.Until(start.Add(st.at)))
					if st.connect {
						flows <- seenFlow{conntrack.Flow{Proto: 6, Src: ip("172.20.0.2"), Dst: ip("198.51.100.7"), DstPort: 25}, time.Now()}
						continue
					}
					mu.Lock()
					who = st.who
					mu.Unlock()
					e := netChange{time.Now(), st.who != "-"}
					time.AfterFunc(st.late, func() { events <- e })
				}
				time.Sleep(15 * time.Second)
				close(flows)
				<-done
				got := []string{}
				_, _, _, _ = l.conns.read(t.Context(), "", 0, 0, 0, 10, rowTime, func(raw []byte) {
					var r connRow
					_ = json.Unmarshal(raw, &r)
					if r.App != r.Team || r.Ctr != r.Team || (r.Net != "" && r.Net != "deplo-team-"+r.Team) {
						t.Errorf("a row of two owners: %+v", r)
					}
					got = append(got, r.Team)
				})
				if !slices.Equal(got, c.want) {
					t.Fatalf("rows of %q, want %q", got, c.want)
				}
			})
		})
	}
}

func TestParseNetChange_putsTheEventBackWhenItHappened(t *testing.T) {
	now := time.Now()
	c, ok := parseNetChange(fmt.Sprintf("%d connect", now.Add(-300*time.Millisecond).UnixNano()), now)
	if !ok || !c.joined || now.Sub(c.at) != 300*time.Millisecond {
		t.Fatalf("got %+v, %v, %v ago", c, ok, now.Sub(c.at))
	}
	if c, ok := parseNetChange(fmt.Sprintf("%d destroy", now.Add(time.Hour).UnixNano()), now); !ok || c.joined || !c.at.Equal(now) {
		t.Fatalf("an event from a clock set back: %+v, %v", c, ok)
	}
	if _, ok := parseNetChange("Error response from daemon", now); ok {
		t.Fatal("an error read as a change")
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

func TestE2E_watchNetworksHearsDocker(t *testing.T) {
	needsRealDocker(t)
	name := fmt.Sprintf("deplo-agent-test-watch-%d", time.Now().UnixNano())
	changes := make(chan netChange, 256)
	go watchNetworks(t.Context(), changes)
	start := time.Now()
	for _, args := range [][]string{{"network", "create", name}, {"network", "rm", name}} {
		if res, err := dockercli.Run(t.Context(), 20*time.Second, args...); err != nil || res.Code != 0 {
			t.Fatalf("docker %v: %v %s", args, err, res.Stderr)
		}
	}
	for range 2 {
		select {
		case c := <-changes:
			if c.at.Before(start) || c.at.After(time.Now()) {
				t.Fatalf("a change at %v, started at %v", c.at, start)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Docker's change was not heard")
		}
	}
}

// A read Docker answers by half is no read: every container would lose its App.
func TestLoadConnIndex_isNothingWhenDockerFailsHalfway(t *testing.T) {
	bin := t.TempDir()
	mode := filepath.Join(bin, "mode")
	script := `#!/bin/sh
case "$1 $2" in
"network ls") echo n1 ;;
"network inspect") echo '{"Name":"deplo-team-a","IPAM":{"Config":[{"Subnet":"172.20.0.0/16"}]},"Containers":{"c1":{"Name":"web","IPv4Address":"172.20.0.2/16"}}}' ;;
*) [ "$(cat ` + mode + `)" = up ] || exit 1; echo 'c1|app|web|true|' ;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	mustWrite(t, mode, "up")
	subnets, byIP := loadConnIndex(t.Context())
	want := ctrInfo{id: "c1", name: "web", app: "app", slug: "web"}
	if len(subnets) != 1 || byIP[netip.MustParseAddr("172.20.0.2")] != want {
		t.Fatalf("read %v, %+v", subnets, byIP)
	}
	mustWrite(t, mode, "down")
	if subnets, byIP := loadConnIndex(t.Context()); subnets != nil {
		t.Fatalf("half an answer was taken: %v, %+v", subnets, byIP)
	}
}

func TestKeepConnections_countsWhatDockerNeverNamed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wasLoad, wasHost, wasWatch := loadConnIndex, connHostAddrs, watchNetworks
		t.Cleanup(func() { loadConnIndex, connHostAddrs, watchNetworks = wasLoad, wasHost, wasWatch })
		ip := netip.MustParseAddr
		var up atomic.Bool
		connHostAddrs = func() map[netip.Addr]bool { return nil }
		loadConnIndex = func(context.Context) ([]subnet, map[netip.Addr]ctrInfo) {
			if !up.Load() {
				return nil, nil
			}
			return []subnet{{netip.MustParsePrefix("172.20.0.0/16"), "deplo-team-a"}},
				map[netip.Addr]ctrInfo{ip("172.20.0.2"): {id: "a", app: "a", team: "a"}}
		}
		watchNetworks = func(context.Context, chan<- netChange) {}
		l := (&Service{dataBase: t.TempDir()}).serverLogs()
		flows := make(chan seenFlow, 16)
		done := make(chan struct{})
		go func() { defer close(done); l.keepConnections(t.Context(), flows) }()
		send := func() {
			flows <- seenFlow{conntrack.Flow{Proto: 6, Src: ip("172.20.0.2"), Dst: ip("198.51.100.7"), DstPort: 25}, time.Now()}
			time.Sleep(20 * time.Second)
		}
		state := func() [2]int {
			got, _, _ := readAll(l.conns, "", 0, 10)
			return [2]int{len(got), int(l.conns.refused())}
		}
		send()
		if got := state(); got != [2]int{0, 1} {
			t.Fatalf("Docker never answered: %v rows and lost, want one lost", got)
		}
		up.Store(true)
		send()
		up.Store(false)
		time.Sleep(time.Minute)
		send()
		if got := state(); got != [2]int{2, 1} {
			t.Fatalf("Docker stopped answering after a read: %v rows and lost, want 2 and 1", got)
		}
		if l.conns.unkept(time.Now().Add(-30*time.Second).UnixMilli(), time.Now().UnixMilli()) {
			t.Fatal("not marked as kept")
		}
		close(flows)
		<-done
	})
}
