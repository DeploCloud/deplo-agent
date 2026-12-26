package server

import (
	"context"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

func TestRenderBandwidth_oneCeilingForEveryBridgeOfTheTeam(t *testing.T) {
	rules := map[string]bandwidthRule{testTeam: {Mbit: 50, Networks: []string{"deplo-env-a", "deplo-env-b", "deplo-env-c"}}}
	bridges := map[string]string{"deplo-env-a": "br-aaaaaaaaaaaa", "deplo-env-b": "dpl-b"}
	proxy := map[string][]netip.Addr{"deplo-env-a": {netip.MustParseAddr("172.18.0.2"), netip.MustParseAddr("fd00::2")}}
	got := renderBandwidth(rules, bridges, proxy, nil, nil)
	set := `{ "br-aaaaaaaaaaaa", "dpl-b" }`
	for _, want := range []string{
		"add limit inet deplo_bw " + testTeam + "_up_6250000 { rate over 6250000 bytes/second burst 625000 bytes; }",
		"add counter inet deplo_bw " + testTeam + "_in",
		// Proxy to App is counted and policed as traffic into the team.
		"add rule inet deplo_bw " + testTeam + " iifname " + set + " oifname " + set + " ip saddr { 172.18.0.2 } limit name \"" + testTeam + "_down_6250000\" drop",
		"ip6 daddr { fd00::2 } counter name \"" + testTeam + "_out\" accept",
		// App to database, inside the team: neither.
		"add rule inet deplo_bw " + testTeam + " iifname " + set + " oifname " + set + " accept",
		"add rule inet deplo_bw forward iifname " + set + " jump " + testTeam,
		"add rule inet deplo_bw forward oifname " + set + " jump " + testTeam,
	} {
		if !strings.Contains(got, want+"\n") {
			t.Fatalf("missing %q in:\n%s", want, got)
		}
	}
	// Policing comes before counting: a dropped packet is not traffic the team had.
	if strings.Index(got, `ip saddr { 172.18.0.2 } limit`) > strings.Index(got, `ip saddr { 172.18.0.2 } counter`) {
		t.Fatalf("counted before policed:\n%s", got)
	}
}

func TestRenderBandwidth_countsWithoutACeilingAndDropsWhatNoRuleWants(t *testing.T) {
	rules := map[string]bandwidthRule{testTeam: {Networks: []string{"deplo-team-x"}}}
	have := []nftObject{
		{kind: "chain", name: "forward"}, {kind: "chain", name: testTeam}, {kind: "chain", name: "team_ffffffffffffffff"},
		{kind: "counter", name: testTeam + "_in"}, {kind: "counter", name: "team_ffffffffffffffff_in"},
		{kind: "limit", name: testTeam + "_up_6250000"},
	}
	got := renderBandwidth(rules, map[string]string{"deplo-team-x": "br-x"}, nil, nil, have)
	if strings.Contains(got, "limit name") || strings.Contains(got, "add limit") {
		t.Fatalf("a team without a ceiling is policed:\n%s", got)
	}
	for _, want := range []string{
		"flush chain inet deplo_bw " + testTeam,
		"delete chain inet deplo_bw team_ffffffffffffffff",
		"delete counter inet deplo_bw team_ffffffffffffffff_in",
		"delete limit inet deplo_bw " + testTeam + "_up_6250000",
	} {
		if !strings.Contains(got, want+"\n") {
			t.Fatalf("missing %q in:\n%s", want, got)
		}
	}
	// Its own counter stays: add on an existing counter keeps its bytes.
	if strings.Contains(got, "delete counter inet deplo_bw "+testTeam+"_in") || strings.Contains(got, "delete chain inet deplo_bw forward") {
		t.Fatalf("deletes what it keeps:\n%s", got)
	}
	// Last: what it deletes is no longer referenced by then.
	if strings.LastIndex(got, "add rule") > strings.Index(got, "delete ") {
		t.Fatalf("deletes before the rules are in:\n%s", got)
	}
}

const listedTable = `table inet deplo_bw { # handle 8
	counter team_0123456789abcdef_in { # handle 2
		packets 10 bytes 4096
	}

	counter team_0123456789abcdef_out { # handle 3
		packets 4 bytes 512
	}

	limit team_0123456789abcdef_up_6250000 { # handle 4
		rate over 6250000 bytes/second burst 625000 bytes
	}
	chain forward { # handle 1
		type filter hook forward priority -10; policy accept;
	}
}
`

// fakeNft answers a list with what it was last given as the table, and records every script.
func fakeNft(t *testing.T, list string) *[]string {
	t.Helper()
	was := runNft
	scripts := &[]string{}
	runNft = func(_ context.Context, script string, args ...string) (string, error) {
		if len(args) > 0 && args[len(args)-1] == "deplo_bw" {
			if list == "" {
				return "", status.Error(codes.NotFound, "no table")
			}
			return list, nil
		}
		*scripts = append(*scripts, script)
		return "", nil
	}
	t.Cleanup(func() { runNft = was })
	return scripts
}

func bandwidthHost(t *testing.T) {
	t.Helper()
	wasNF, wasBoot := bridgeNF, bootIDFile
	dir := t.TempDir()
	bridgeNF, bootIDFile = filepath.Join(dir, "bridge-nf-call-iptables"), filepath.Join(dir, "boot_id")
	mustWrite(t, bridgeNF, "0\n")
	mustWrite(t, bootIDFile, "b00t\n")
	t.Cleanup(func() { bridgeNF, bootIDFile = wasNF, wasBoot })
}

func TestApplyTeamBandwidth_appliesKeepsAndCounts(t *testing.T) {
	bandwidthHost(t)
	scripts := fakeNft(t, listedTable)
	dockerOnPath(t, `case "$1" in
network) echo 'deplo-env-a|aaaaaaaaaaaa1234|'; echo 'deplo-team-b|bbbbbbbbbbbbbbbb|dpl-b'; exit 1;;
inspect) echo '{"deplo-env-a":{"IPAddress":"172.18.0.2","GlobalIPv6Address":""}}';;
esac`)
	base := t.TempDir()
	s := New(t.TempDir(), t.TempDir(), "/", base)
	res, err := s.ApplyTeamBandwidth(t.Context(), &pb.ApplyTeamBandwidthRequest{TeamId: testTeam, BandwidthMbit: 50,
		Networks: []string{"deplo-team-b", "deplo-env-a", "deplo-preview-c"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.GetMissingNetworks()) != 1 || res.GetMissingNetworks()[0] != "deplo-preview-c" {
		t.Fatalf("missing %v", res.GetMissingNetworks())
	}
	if len(*scripts) == 0 || !strings.Contains((*scripts)[0], `iifname { "br-aaaaaaaaaaaa", "dpl-b" }`) {
		t.Fatalf("scripts %q", *scripts)
	}
	if v, _ := readFileTrimmed(bridgeNF); v != "1" {
		t.Fatalf("bridge netfilter is %q", v)
	}
	if raw, err := os.ReadFile(filepath.Join(base, "quota", "bandwidth.json")); err != nil || !strings.Contains(string(raw), "deplo-preview-c") {
		t.Fatalf("not kept across a restart: %s %v", raw, err)
	}
	// A new agent run reads the rule back.
	again := New(t.TempDir(), t.TempDir(), "/", base)
	if got := again.bandwidth().teams(); len(got) != 1 || got[0] != testTeam {
		t.Fatalf("after a restart: %v", got)
	}
	usage, err := again.TeamUsage(t.Context(), &pb.TeamUsageRequest{TeamIds: []string{testTeam}})
	if err != nil {
		t.Fatal(err)
	}
	tr := usage.GetTeams()[0].GetTraffic()
	if tr.GetBytesIn() != 4096 || tr.GetBytesOut() != 512 || tr.GetCounterId() != "b00t:2:3" {
		t.Fatalf("traffic %v", tr)
	}
}

func TestBandwidth_aDockerThatRestartsLiftsNoCeiling(t *testing.T) {
	bandwidthHost(t)
	scripts := fakeNft(t, listedTable)
	dockerOnPath(t, `case "$1" in network) echo 'deplo-env-a|aaaaaaaaaaaa1234|';; esac`)
	s := New(t.TempDir(), t.TempDir(), "/", t.TempDir())
	if _, err := s.ApplyTeamBandwidth(t.Context(), &pb.ApplyTeamBandwidthRequest{TeamId: testTeam, BandwidthMbit: 50,
		Networks: []string{"deplo-env-a"}}); err != nil {
		t.Fatal(err)
	}
	*scripts = nil
	dockerOnPath(t, "echo 'Cannot connect to the Docker daemon' >&2; exit 1")
	if err := s.bandwidth().apply(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.Join(*scripts, ""), "br-aaaaaaaaaaaa") {
		t.Fatalf("the team has no ceiling: %q", *scripts)
	}
}

func TestApplyTeamBandwidth_refusesWhatIsNotATeamNetwork(t *testing.T) {
	bandwidthHost(t)
	scripts := fakeNft(t, "")
	s := New(t.TempDir(), t.TempDir(), "/", t.TempDir())
	for _, req := range []*pb.ApplyTeamBandwidthRequest{
		{TeamId: testTeam, Networks: []string{"deplo"}},
		{TeamId: testTeam, Networks: []string{"bridge"}},
		{TeamId: "team_x", Networks: []string{"deplo-env-a"}},
		{TeamId: testTeam, BandwidthMbit: -1},
	} {
		if _, err := s.ApplyTeamBandwidth(t.Context(), req); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("%v: %v", req, err)
		}
	}
	if len(*scripts) != 0 {
		t.Fatalf("applied %q", *scripts)
	}
}

func TestRemoveTeamBandwidth_theLastRuleTakesTheTableWithIt(t *testing.T) {
	bandwidthHost(t)
	scripts := fakeNft(t, listedTable)
	dockerOnPath(t, "exit 1")
	s := New(t.TempDir(), t.TempDir(), "/", t.TempDir())
	if _, err := s.ApplyTeamBandwidth(t.Context(), &pb.ApplyTeamBandwidthRequest{TeamId: testTeam, Networks: []string{"deplo-env-a"}}); err != nil {
		t.Fatal(err)
	}
	*scripts = nil
	if _, err := s.RemoveTeamBandwidth(t.Context(), &pb.RemoveTeamBandwidthRequest{TeamId: testTeam}); err != nil {
		t.Fatal(err)
	}
	if len(*scripts) != 1 || (*scripts)[0] != "delete table inet deplo_bw\n" {
		t.Fatalf("scripts %q", *scripts)
	}
}

func TestListBwTable_readsHandlesAndBytes(t *testing.T) {
	fakeNft(t, listedTable)
	objs := listBwTable(t.Context())
	if len(objs) != 4 || objs[0] != (nftObject{kind: "counter", name: testTeam + "_in", handle: "2", bytes: 4096}) ||
		objs[2].kind != "limit" || objs[3].name != "forward" {
		t.Fatalf("%+v", objs)
	}
}

func TestRenderBandwidth_countsEachAppBesideItsTeam(t *testing.T) {
	bridges := map[string]string{"deplo-env-a": "br-a"}
	proxy := map[string][]netip.Addr{"deplo-env-a": {netip.MustParseAddr("172.18.0.2")}}
	addrs := map[string]map[netip.Addr]string{
		"deplo-env-a": {
			netip.MustParseAddr("172.18.0.5"): testApp, netip.MustParseAddr("172.18.0.6"): testApp,
			netip.MustParseAddr("fd00::5"): testApp, netip.MustParseAddr("172.18.0.7"): testDB,
			// Another team's, or one the panel did not name.
			netip.MustParseAddr("172.18.0.9"): "prj_00000000000000ff",
		},
		"deplo-env-other": {netip.MustParseAddr("172.19.0.5"): testApp},
	}
	plain := map[string]bandwidthRule{testTeam: {Networks: []string{"deplo-env-a"}}}
	named := map[string]bandwidthRule{testTeam: {Networks: []string{"deplo-env-a"}, Workloads: []string{testApp, testDB}}}
	got := renderBandwidth(named, bridges, proxy, addrs, nil)
	both := `iifname { "br-a" } oifname { "br-a" } `
	to := `counter name ip daddr map { 172.18.0.5 : "` + testApp + `_in", 172.18.0.6 : "` + testApp + `_in", 172.18.0.7 : "` + testDB + `_in" }`
	from := strings.ReplaceAll(strings.Replace(to, "daddr", "saddr", 1), "_in", "_out")
	chain := "add rule inet deplo_bw " + testTeam + " "
	for _, pair := range [][2]string{
		{both + "ip saddr { 172.18.0.2 } " + to, both + "ip saddr { 172.18.0.2 } counter name \"" + testTeam + "_in\" accept"},
		{both + "ip daddr { 172.18.0.2 } " + from, both + "ip daddr { 172.18.0.2 } counter name \"" + testTeam + "_out\" accept"},
		{`iifname { "br-a" } ` + from, `iifname { "br-a" } counter name "` + testTeam + `_out" accept`},
		{`iifname { "br-a" } counter name ip6 saddr map { fd00::5 : "` + testApp + `_out" }`, `iifname { "br-a" } counter name "` + testTeam + `_out" accept`},
		{to, `counter name "` + testTeam + `_in" accept`},
	} {
		app, team := strings.Index(got, chain+pair[0]+"\n"), strings.Index(got, chain+pair[1]+"\n")
		// The team's counter accepts, so an App counted after it never is.
		if app < 0 || team < 0 || app > team {
			t.Fatalf("%d %d for %q in:\n%s", app, team, pair[0], got)
		}
	}
	if strings.Contains(got, "172.18.0.9") || strings.Contains(got, "172.19.0.5") {
		t.Fatalf("counts what is not named or not on the team's networks:\n%s", got)
	}
	// Without the App lines it is the script an older panel gets.
	var kept []string
	for _, l := range strings.Split(got, "\n") {
		if !strings.Contains(l, testApp) && !strings.Contains(l, testDB) {
			kept = append(kept, l)
		}
	}
	if was := renderBandwidth(plain, bridges, proxy, addrs, nil); strings.Join(kept, "\n") != was {
		t.Fatalf("the team's rules changed:\n%s\nwas:\n%s", got, was)
	}
}

func TestRenderBandwidth_keepsTheCounterOfAStoppedApp(t *testing.T) {
	have := []nftObject{{kind: "counter", name: testApp + "_in"}, {kind: "counter", name: testDB + "_in"}}
	rules := map[string]bandwidthRule{testTeam: {Networks: []string{"deplo-env-a"}, Workloads: []string{testApp}}}
	got := renderBandwidth(rules, map[string]string{"deplo-env-a": "br-a"}, nil, nil, have)
	if strings.Contains(got, "delete counter inet deplo_bw "+testApp) || strings.Contains(got, " map ") {
		t.Fatalf("a stopped App loses its counter:\n%s", got)
	}
	if !strings.Contains(got, "delete counter inet deplo_bw "+testDB+"_in\n") {
		t.Fatalf("an App nobody names keeps its counter:\n%s", got)
	}
}

const appDocker = `case "$1" in
network) echo 'deplo-env-a|aaaaaaaaaaaa1234|';;
ps) echo c1; echo c2; echo c3;;
inspect) case "$*" in
*traefik*) echo '{"deplo-env-a":{"IPAddress":"172.18.0.2"}}';;
*) echo '` + testApp + `||{"deplo-env-a":{"IPAddress":"172.18.0.5","GlobalIPv6Address":""}}'
   echo 'prv_00000000000000cc|` + testApp + `|{"deplo-env-a":{"IPAddress":"172.18.0.6","GlobalIPv6Address":"fd00::6"}}'
   echo '<no value>|<no value>|{"deplo-env-a":{"IPAddress":"172.18.0.8"}}'; exit 1;;
esac;;
esac`

func TestApplyTeamBandwidth_countsAppsAndTheirPreviews(t *testing.T) {
	bandwidthHost(t)
	table := strings.Replace(listedTable, "\tlimit", "\tcounter "+testApp+"_in { # handle 9\n\t\tpackets 1 bytes 70\n\t}\n\n\tcounter "+
		testApp+"_out { # handle 10\n\t\tpackets 1 bytes 7\n\t}\n\n\tlimit", 1)
	scripts := fakeNft(t, table)
	dockerOnPath(t, appDocker)
	base := t.TempDir()
	s := New(t.TempDir(), t.TempDir(), "/", base)
	req := &pb.ApplyTeamBandwidthRequest{TeamId: testTeam, Networks: []string{"deplo-env-a"}, Workloads: []string{testDB, testApp, testApp}}
	if _, err := s.ApplyTeamBandwidth(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	want := `counter name ip daddr map { 172.18.0.5 : "` + testApp + `_in", 172.18.0.6 : "` + testApp + `_in" }`
	if !strings.Contains((*scripts)[0], want) || strings.Contains((*scripts)[0], "172.18.0.8") {
		t.Fatalf("scripts %q", *scripts)
	}
	// A new agent run counts them on, and the team's counter id is the one an older agent gave.
	res, err := New(t.TempDir(), t.TempDir(), "/", base).TeamUsage(t.Context(), &pb.TeamUsageRequest{TeamIds: []string{testTeam}})
	if err != nil {
		t.Fatal(err)
	}
	team := res.GetTeams()[0]
	if team.GetTraffic().GetCounterId() != "b00t:2:3" || team.GetTraffic().GetBytesIn() != 4096 {
		t.Fatalf("team %v", team.GetTraffic())
	}
	// The database has no counter in the kernel: left out, never 0.
	apps := team.GetWorkloadTraffic()
	if len(apps) != 1 || apps[0].GetId() != testApp || apps[0].GetTraffic().GetBytesIn() != 70 ||
		apps[0].GetTraffic().GetBytesOut() != 7 || apps[0].GetTraffic().GetCounterId() != "b00t:9:10" {
		t.Fatalf("apps %v", apps)
	}
	if _, err := s.ApplyTeamBandwidth(t.Context(), &pb.ApplyTeamBandwidthRequest{TeamId: testTeam, Workloads: []string{"web"}}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("a bad id: %v", err)
	}
}

func TestApplyTeamBandwidth_appRulesTheKernelRefusesNeverRestartTheTeam(t *testing.T) {
	bandwidthHost(t)
	fakeNft(t, listedTable)
	var ran []string
	listed := runNft
	runNft = func(ctx context.Context, script string, args ...string) (string, error) {
		if script == "" {
			return listed(ctx, script, args...)
		}
		ran = append(ran, script)
		if strings.Contains(script, " map ") {
			return "", errors.New("nft: not supported")
		}
		return "", nil
	}
	dockerOnPath(t, appDocker)
	s := New(t.TempDir(), t.TempDir(), "/", t.TempDir())
	if _, err := s.ApplyTeamBandwidth(t.Context(), &pb.ApplyTeamBandwidthRequest{TeamId: testTeam,
		Networks: []string{"deplo-env-a"}, Workloads: []string{testApp}}); err != nil {
		t.Fatal(err)
	}
	if len(ran) != 2 || strings.Contains(ran[1], "delete table") || !strings.Contains(ran[1], testTeam+"_in\" accept") {
		t.Fatalf("ran %q", ran)
	}
}

func TestBandwidth_aStartedContainerIsCountedAtOnce(t *testing.T) {
	bandwidthHost(t)
	fakeNft(t, listedTable)
	was := bandwidthSoon
	bandwidthSoon = 0
	t.Cleanup(func() { bandwidthSoon = was })
	s := New(t.TempDir(), t.TempDir(), "/", t.TempDir())
	b := s.bandwidth()
	kicked := func() bool {
		select {
		case <-b.kicks:
			return true
		case <-time.After(200 * time.Millisecond):
			return false
		}
	}
	b.rules[testTeam] = bandwidthRule{Networks: []string{"deplo-env-a"}}
	if b.containerStarted(); kicked() {
		t.Fatal("a server that counts teams alone applies again at every start")
	}
	b.rules[testTeam] = bandwidthRule{Networks: []string{"deplo-env-a"}, Workloads: []string{testApp}}
	if b.containerStarted(); !kicked() {
		t.Fatal("the new container waits for the next minute")
	}
}
