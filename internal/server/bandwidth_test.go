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

func TestRenderBandwidth_oneCeilingForEveryBridgeOfTheTeam(t *testing.T) {
	rules := map[string]bandwidthRule{testTeam: {Mbit: 50, Networks: []string{"deplo-env-a", "deplo-env-b", "deplo-env-c"}}}
	bridges := map[string]string{"deplo-env-a": "br-aaaaaaaaaaaa", "deplo-env-b": "dpl-b"}
	proxy := map[string][]netip.Addr{"deplo-env-a": {netip.MustParseAddr("172.18.0.2"), netip.MustParseAddr("fd00::2")}}
	got := renderBandwidth(rules, bridges, proxy, nil)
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
	got := renderBandwidth(rules, map[string]string{"deplo-team-x": "br-x"}, nil, have)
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
