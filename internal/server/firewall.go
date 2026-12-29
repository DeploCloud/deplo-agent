package server

import (
	"context"
	"fmt"
	"log"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// One nftables table per concern: mail out of containers, and what of the host a container reaches.
const (
	smtpTable  = "inet deplo_egress"
	guardTable = "inet deplo_hostguard"
)

type firewallConfig struct {
	BlockSMTP bool `json:"block_smtp,omitempty"`
	GuardHost bool `json:"guard_host,omitempty"`
	// Team -> its networks, port 25 open.
	SMTPOpen map[string][]string `json:"smtp_open,omitempty"`
}

type firewallState struct {
	reapplier
	mu   sync.Mutex
	path string
	cfg  firewallConfig
	// Team -> its open bridges as docker last told them.
	open map[string][]string
}

func (s *Service) firewall() *firewallState {
	s.fwOnce.Do(func() {
		s.fw = &firewallState{reapplier: newReapplier(), path: filepath.Join(s.dataBase, "network", "firewall.json")}
		loadJSON(s.fw.path, &s.fw.cfg)
	})
	return s.fw
}

func (s *Service) ApplyHostFirewall(ctx context.Context, req *pb.ApplyHostFirewallRequest) (*pb.ApplyHostFirewallResponse, error) {
	err := s.firewall().change(ctx, func(cfg *firewallConfig) {
		cfg.BlockSMTP, cfg.GuardHost = req.GetBlockSmtp(), req.GetGuardHost()
	})
	if err != nil {
		return nil, err
	}
	return &pb.ApplyHostFirewallResponse{}, nil
}

// change keeps the edited rules, applies them and goes on applying them.
func (f *firewallState) change(ctx context.Context, edit func(*firewallConfig)) error {
	f.mu.Lock()
	edit(&f.cfg)
	err := saveJSON(f.path, f.cfg)
	f.mu.Unlock()
	if err != nil {
		return status.Errorf(codes.Internal, "keep the firewall: %v", err)
	}
	f.keep(context.WithoutCancel(ctx), bandwidthEvery, "container firewall", f.apply)
	if err := f.apply(ctx); err != nil {
		return status.Error(codes.Internal, err.Error())
	}
	return nil
}

func (s *Service) ApplyTeamSmtp(ctx context.Context, req *pb.ApplyTeamSmtpRequest) (*pb.ApplyTeamSmtpResponse, error) {
	team := req.GetTeamId()
	if err := validQuotaID("team", team); err != nil {
		return nil, err
	}
	nets := slices.Compact(slices.Sorted(slices.Values(req.GetNetworks())))
	for _, n := range nets {
		if !dockercli.IsTenantNetwork(n) {
			return nil, status.Errorf(codes.InvalidArgument, "%q is not a team network", n)
		}
	}
	err := s.firewall().change(ctx, func(cfg *firewallConfig) {
		if cfg.SMTPOpen == nil {
			cfg.SMTPOpen = map[string][]string{}
		}
		if req.GetOpen() {
			cfg.SMTPOpen[team] = nets
		} else {
			delete(cfg.SMTPOpen, team)
		}
	})
	if err != nil {
		return nil, err
	}
	out := &pb.ApplyTeamSmtpResponse{}
	if req.GetOpen() {
		bridges, _, _ := teamBridges(ctx, nets)
		for _, n := range nets {
			if bridges[n] == "" {
				out.MissingNetworks = append(out.MissingNetworks, n)
			}
		}
	}
	return out, nil
}

// startFirewall puts the tables back after a restart or a reboot.
func (s *Service) startFirewall(ctx context.Context) {
	f := s.firewall()
	f.mu.Lock()
	on := f.cfg.BlockSMTP || f.cfg.GuardHost
	f.mu.Unlock()
	if on {
		if err := f.apply(ctx); err != nil {
			log.Printf("deplo-agent: container firewall: %v", err)
		}
		f.keep(ctx, bandwidthEvery, "container firewall", f.apply)
	}
}

// apply makes both tables match the configuration, each in one transaction; a table switched off is deleted.
func (f *firewallState) apply(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if f.cfg.BlockSMTP {
		f.open = smtpOpenBridges(ctx, f.cfg.SMTPOpen, f.open)
	}
	open := slices.Concat(slices.Collect(maps.Values(f.open))...)
	slices.Sort(open)
	open = slices.Compact(open)
	for _, t := range []struct {
		name   string
		on     bool
		script func() string
	}{
		{smtpTable, f.cfg.BlockSMTP, func() string { return renderSMTPBlock(open) }},
		{guardTable, f.cfg.GuardHost, renderHostGuard},
	} {
		if !t.on {
			// Fails only when the table is not there, which is the point.
			_, _ = runNft(ctx, "delete table "+t.name+"\n")
			continue
		}
		if _, err := runNft(ctx, t.script()); err != nil {
			return err
		}
	}
	return nil
}

// containerBridges matches every container's interface on the host: Docker's own bridge and every network's.
var containerBridges = []string{`"br-*"`, `"docker0"`}

// renderSMTPBlock refuses TCP port 25 from a container bridge out of the server, but from the open teams' bridges.
func renderSMTPBlock(open []string) string {
	var w strings.Builder
	line := func(f string, a ...any) { fmt.Fprintf(&w, f+"\n", a...) }
	line("add table %s", smtpTable)
	line("add chain %s forward { type filter hook forward priority -5; policy accept; }", smtpTable)
	line("flush chain %s forward", smtpTable)
	if len(open) > 0 {
		q := make([]string, len(open))
		for i, b := range open {
			q[i] = strconv.Quote(b)
		}
		line("add rule %s forward iifname { %s } return", smtpTable, strings.Join(q, ", "))
	}
	// Out of the server only: a mail App on this host, reached through its published port, stays reachable.
	for _, br := range containerBridges {
		line(`add rule %s forward iifname %s oifname != "br-*" oifname != "docker0" tcp dport 25 counter reject with tcp reset`,
			smtpTable, br)
	}
	return w.String()
}

// renderHostGuard refuses a container any new connection to the host but the proxy's, and link-local addresses (cloud metadata);
// replies to the host's own connections and ICMP (neighbour discovery) pass.
func renderHostGuard() string {
	var w strings.Builder
	line := func(f string, a ...any) { fmt.Fprintf(&w, f+"\n", a...) }
	line("add table %s", guardTable)
	line("add chain %s input { type filter hook input priority -5; policy accept; }", guardTable)
	line("add chain %s forward { type filter hook forward priority -5; policy accept; }", guardTable)
	line("add chain %s from_containers", guardTable)
	for _, c := range []string{"input", "forward", "from_containers"} {
		line("flush chain %s %s", guardTable, c)
	}
	for _, br := range containerBridges {
		line("add rule %s input iifname %s jump from_containers", guardTable, br)
		line("add rule %s forward iifname %s ip daddr 169.254.0.0/16 counter reject with icmpx admin-prohibited", guardTable, br)
		line("add rule %s forward iifname %s ip6 daddr fd00:ec2::254 counter reject with icmpx admin-prohibited", guardTable, br)
	}
	line("add rule %s from_containers ct state established,related accept", guardTable)
	line("add rule %s from_containers meta l4proto { icmp, ipv6-icmp } accept", guardTable)
	// The proxy's ports answer the whole world: a container on its own network reaches them through the host.
	line("add rule %s from_containers tcp dport { 80, 443 } accept", guardTable)
	line("add rule %s from_containers counter reject with icmpx admin-prohibited", guardTable)
	return w.String()
}

// smtpOpenBridges is, by open team, the bridge of every network of it, and of the private networks of the stacks on
// them: every App service joins its Environment's network. While docker does not answer, a team keeps its last ones.
func smtpOpenBridges(ctx context.Context, open, last map[string][]string) map[string][]string {
	nets, unread := map[string][]string{}, map[string]bool{}
	for team, on := range open {
		nets[team] = slices.Clone(on)
		for _, n := range on {
			res, err := dockercli.Run(ctx, 15*time.Second, "ps", "-a", "--filter", "network="+n,
				"--filter", "label=deplo.managed=true", "--format", "{{.Networks}}")
			if err != nil || res.Code != 0 {
				unread[team] = true
				continue
			}
			for _, l := range splitLines(res.Stdout) {
				for _, other := range strings.Split(l, ",") {
					nets[team] = append(nets[team], strings.TrimSpace(other))
				}
			}
		}
	}
	all := slices.Concat(slices.Collect(maps.Values(nets))...)
	slices.Sort(all)
	bridges, answered := networkBridges(ctx, slices.Compact(all))
	out := map[string][]string{}
	for team, on := range nets {
		for _, n := range on {
			if br := bridges[n]; br != "" {
				out[team] = append(out[team], br)
			}
		}
		if unread[team] || !answered {
			out[team] = append(out[team], last[team]...)
		}
		slices.Sort(out[team])
		out[team] = slices.Compact(out[team])
	}
	return out
}
