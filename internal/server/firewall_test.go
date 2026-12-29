package server

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

func TestRenderSMTPBlock_refusesPort25OutOfTheServerButForOpenTeams(t *testing.T) {
	got := renderSMTPBlock([]string{"br-aaaaaaaaaaaa", "br-bbbbbbbbbbbb"})
	for _, want := range []string{
		"add chain inet deplo_egress forward { type filter hook forward priority -5; policy accept; }",
		"flush chain inet deplo_egress forward",
		`add rule inet deplo_egress forward iifname { "br-aaaaaaaaaaaa", "br-bbbbbbbbbbbb" } return`,
		`add rule inet deplo_egress forward iifname "br-*" oifname != "br-*" oifname != "docker0" tcp dport 25 counter reject with tcp reset`,
		`add rule inet deplo_egress forward iifname "docker0" oifname != "br-*" oifname != "docker0" tcp dport 25 counter reject with tcp reset`,
	} {
		if !strings.Contains(got, want+"\n") {
			t.Fatalf("missing %q in:\n%s", want, got)
		}
	}
	if strings.Index(got, "return") > strings.Index(got, "reject") {
		t.Fatalf("the open teams come after the block:\n%s", got)
	}
	if strings.Contains(renderSMTPBlock(nil), "return") {
		t.Fatal("no team open, still a return")
	}
}

func TestRenderHostGuard_refusesNewConnectionsToTheHostAndMetadata(t *testing.T) {
	got := renderHostGuard()
	for _, want := range []string{
		`add rule inet deplo_hostguard input iifname "br-*" jump from_containers`,
		`add rule inet deplo_hostguard input iifname "docker0" jump from_containers`,
		`add rule inet deplo_hostguard forward iifname "br-*" ip daddr 169.254.0.0/16 counter reject with icmpx admin-prohibited`,
		"add rule inet deplo_hostguard from_containers ct state established,related accept",
		"add rule inet deplo_hostguard from_containers tcp dport { 80, 443 } accept",
		"add rule inet deplo_hostguard from_containers counter reject with icmpx admin-prohibited",
	} {
		if !strings.Contains(got, want+"\n") {
			t.Fatalf("missing %q in:\n%s", want, got)
		}
	}
	// Replies to the host's own connections pass before anything is refused.
	if strings.Index(got, "established,related") > strings.Index(got, "from_containers counter reject") {
		t.Fatalf("refuses before letting replies through:\n%s", got)
	}
	// The panel dials its own address through the proxy, and must not be refused first.
	if strings.Index(got, "dport { 80, 443 } accept") > strings.Index(got, "from_containers counter reject") {
		t.Fatalf("refuses the proxy's ports:\n%s", got)
	}
}

func TestApplyHostFirewall_keepsTheSwitchesAndDeletesATableTurnedOff(t *testing.T) {
	var scripts []string
	was := runNft
	runNft = func(_ context.Context, script string, args ...string) (string, error) {
		scripts = append(scripts, script)
		return "", nil
	}
	t.Cleanup(func() { runNft = was })
	s := &Service{dataBase: t.TempDir()}
	if _, err := s.ApplyHostFirewall(t.Context(), &pb.ApplyHostFirewallRequest{GuardHost: true}); err != nil {
		t.Fatal(err)
	}
	all := strings.Join(scripts, "")
	if !strings.Contains(all, "delete table inet deplo_egress") || !strings.Contains(all, "add table inet deplo_hostguard") {
		t.Fatalf("nft was asked:\n%s", all)
	}
	if again := (&Service{dataBase: s.dataBase}).firewall().cfg; !again.GuardHost || again.BlockSMTP {
		t.Fatalf("after a restart: %+v", again)
	}
	if _, err := s.ApplyTeamSmtp(t.Context(), &pb.ApplyTeamSmtpRequest{TeamId: testTeam, Open: true, Networks: []string{"deplo"}}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("a platform network was opened: %v", err)
	}
}

func TestFirewall_anOpenTeamStaysOpenWhileDockerDoesNotAnswer(t *testing.T) {
	block := ""
	was := runNft
	runNft = func(_ context.Context, script string, _ ...string) (string, error) {
		if strings.Contains(script, "add table "+smtpTable) {
			block = script
		}
		return "", nil
	}
	t.Cleanup(func() { runNft = was })
	down := filepath.Join(t.TempDir(), "down")
	dockerOnPath(t, `[ -e `+down+` ] && { echo "Cannot connect to the Docker daemon" >&2; exit 1; }
case "$1" in
ps) echo "deplo-team-a,app_private" ;;
network) echo "deplo-team-a|aaaaaaaaaaaaaaaa|"; echo "app_private|bbbbbbbbbbbbbbbb|"; echo "Error response from daemon: network deplo-team-gone not found" >&2; exit 1 ;;
esac`)
	s := &Service{dataBase: t.TempDir()}
	f := s.firewall()
	f.cfg = firewallConfig{BlockSMTP: true, SMTPOpen: map[string][]string{testTeam: {"deplo-team-a", "deplo-team-gone"}}}
	const open = `iifname { "br-aaaaaaaaaaaa", "br-bbbbbbbbbbbb" } return`
	apply := func() {
		t.Helper()
		if err := f.apply(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	apply()
	if !strings.Contains(block, open) {
		t.Fatalf("the team is not open:\n%s", block)
	}
	if err := os.WriteFile(down, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	apply()
	if !strings.Contains(block, open) {
		t.Fatalf("closed while docker did not answer:\n%s", block)
	}
	delete(f.cfg.SMTPOpen, testTeam)
	apply()
	if strings.Contains(block, "return") {
		t.Fatalf("a team closed meanwhile is still open:\n%s", block)
	}
}
