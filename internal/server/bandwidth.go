package server

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/atomicfile"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// A team's bandwidth is an nftables policer (deplo ADR-0057): one limit per direction that every bridge of the team
// calls, and two named counters for its traffic.
const bwTable = "inet deplo_bw"

// runNft runs nft with args, and script on its stdin when there is one.
var runNft = func(ctx context.Context, script string, args ...string) (string, error) {
	if script != "" {
		args = append(args, "-f", "-")
	}
	cmd := exec.CommandContext(ctx, "nft", args...)
	cmd.Stdin = strings.NewReader(script)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("nft: %v: %s", err, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}

var bootIDFile = "/proc/sys/kernel/random/boot_id"

var bandwidthEvery = time.Minute

type bandwidthRule struct {
	Mbit     int32    `json:"mbit"`
	Networks []string `json:"networks"`
}

type bandwidthState struct {
	mu    sync.Mutex
	path  string
	rules map[string]bandwidthRule
	kicks chan struct{}
	loop  sync.Once
}

func (s *Service) bandwidth() *bandwidthState {
	s.bwOnce.Do(func() {
		b := &bandwidthState{path: filepath.Join(s.dataBase, "quota", "bandwidth.json"), rules: map[string]bandwidthRule{},
			kicks: make(chan struct{}, 1)}
		if raw, err := os.ReadFile(b.path); err == nil {
			_ = json.Unmarshal(raw, &b.rules)
		}
		s.bw = b
	})
	return s.bw
}

func (b *bandwidthState) teams() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]string, 0, len(b.rules))
	for t := range b.rules {
		out = append(out, t)
	}
	return out
}

func (b *bandwidthState) save() error {
	raw, _ := json.Marshal(b.rules)
	if err := os.MkdirAll(filepath.Dir(b.path), 0o700); err != nil {
		return err
	}
	return atomicfile.Write(b.path, raw, 0o600)
}

// kick re-reads the team's bridges soon: a deploy may have just made one.
func (b *bandwidthState) kick() {
	select {
	case b.kicks <- struct{}{}:
	default:
	}
}

// keepApplied applies the rules again every minute and on a kick: it follows a new network, a proxy that came back
// with another address and a reboot, which empties the kernel's table.
func (b *bandwidthState) keepApplied(ctx context.Context) {
	b.loop.Do(func() {
		go func() {
			tick := time.NewTicker(bandwidthEvery)
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
				case <-b.kicks:
				}
				if err := b.apply(ctx); err != nil {
					log.Printf("deplo-agent: bandwidth rules: %v", err)
				}
			}
		}()
	})
}

// StartQuota puts back what a restart lost: the bandwidth rules, and no team builder left running.
func (s *Service) StartQuota(ctx context.Context) {
	stopTeamBuilders(ctx)
	if b := s.bandwidth(); len(b.teams()) > 0 {
		if err := b.apply(ctx); err != nil {
			log.Printf("deplo-agent: bandwidth rules: %v", err)
		}
		b.keepApplied(ctx)
	}
}

func (s *Service) ApplyTeamBandwidth(ctx context.Context, req *pb.ApplyTeamBandwidthRequest) (*pb.ApplyTeamBandwidthResponse, error) {
	team := req.GetTeamId()
	if err := validQuotaID("team", team); err != nil {
		return nil, err
	}
	if req.GetBandwidthMbit() < 0 {
		return nil, status.Error(codes.InvalidArgument, "bandwidth cannot be negative")
	}
	nets := slices.Sorted(slices.Values(req.GetNetworks()))
	nets = slices.Compact(nets)
	for _, n := range nets {
		if !dockercli.IsTenantNetwork(n) {
			return nil, status.Errorf(codes.InvalidArgument, "%q is not a team network", n)
		}
	}
	if !bridgeNFOn(ctx) {
		return nil, status.Error(codes.FailedPrecondition, "this server cannot see traffic inside a bridge (br_netfilter)")
	}
	b := s.bandwidth()
	b.mu.Lock()
	b.rules[team] = bandwidthRule{Mbit: req.GetBandwidthMbit(), Networks: nets}
	err := b.save()
	b.mu.Unlock()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "save the bandwidth rule: %v", err)
	}
	// Kept and tried again every minute even when this first apply fails.
	b.keepApplied(context.WithoutCancel(ctx))
	if err := b.apply(ctx); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	bridges, _ := teamBridges(ctx, nets)
	out := &pb.ApplyTeamBandwidthResponse{}
	for _, n := range nets {
		if bridges[n] == "" {
			out.MissingNetworks = append(out.MissingNetworks, n)
		}
	}
	return out, nil
}

func (s *Service) RemoveTeamBandwidth(ctx context.Context, req *pb.RemoveTeamBandwidthRequest) (*pb.RemoveTeamBandwidthResponse, error) {
	team := req.GetTeamId()
	if err := validQuotaID("team", team); err != nil {
		return nil, err
	}
	b := s.bandwidth()
	b.mu.Lock()
	delete(b.rules, team)
	err := b.save()
	b.mu.Unlock()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "save the bandwidth rules: %v", err)
	}
	if err := b.apply(ctx); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &pb.RemoveTeamBandwidthResponse{}, nil
}

// bridgeNFOn makes traffic between two containers on one bridge reach nftables: Traefik and an App share theirs.
func bridgeNFOn(ctx context.Context) bool {
	if _, err := os.Stat(bridgeNF); err != nil {
		_ = exec.CommandContext(ctx, "modprobe", "br_netfilter").Run()
	}
	ok := false
	for _, f := range []string{bridgeNF, strings.Replace(bridgeNF, "iptables", "ip6tables", 1)} {
		if v, found := readFileTrimmed(f); found && (v == "1" || os.WriteFile(f, []byte("1"), 0o644) == nil) {
			ok = ok || f == bridgeNF
		}
	}
	return ok
}

// apply makes the kernel's table match the rules in one transaction, keeping the counters it already has.
func (b *bandwidthState) apply(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	have := listBwTable(ctx)
	if len(b.rules) == 0 {
		if have == nil {
			return nil
		}
		_, err := runNft(ctx, "delete table "+bwTable+"\n")
		return err
	}
	var nets []string
	for _, r := range b.rules {
		nets = append(nets, r.Networks...)
	}
	bridges, proxy := teamBridges(ctx, nets)
	bridgeNFOn(ctx)
	script := renderBandwidth(b.rules, bridges, proxy, have)
	if _, err := runNft(ctx, script); err != nil {
		if have == nil {
			return err
		}
		// Something else changed the table: start it again, with counters from 0 (a new counter_id).
		if _, derr := runNft(ctx, "delete table "+bwTable+"\n"); derr != nil {
			return err
		}
		_, err = runNft(ctx, renderBandwidth(b.rules, bridges, proxy, nil))
		return err
	}
	return nil
}

// nftObject is a chain, counter or limit of the table as the kernel lists it.
type nftObject struct {
	kind, name string
	handle     string
	bytes      int64
}

var nftHeader = regexp.MustCompile(`^\s*(chain|counter|limit) (\S+) \{ # handle (\d+)`)
var nftBytes = regexp.MustCompile(`packets \d+ bytes (\d+)`)

// listBwTable is what the kernel holds of the table; nil when it has none.
func listBwTable(ctx context.Context) []nftObject {
	out, err := runNft(ctx, "", "-a", "list", "table", "inet", "deplo_bw")
	if err != nil {
		return nil
	}
	objs := []nftObject{}
	for _, line := range strings.Split(out, "\n") {
		if m := nftHeader.FindStringSubmatch(line); m != nil {
			objs = append(objs, nftObject{kind: m[1], name: m[2], handle: m[3]})
		} else if m := nftBytes.FindStringSubmatch(line); m != nil && len(objs) > 0 {
			objs[len(objs)-1].bytes, _ = strconv.ParseInt(m[1], 10, 64)
		}
	}
	return objs
}

var bridgeName = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,15}$`)

// teamBridges is the Linux bridge of each network that exists, and the proxy's addresses on them.
func teamBridges(ctx context.Context, nets []string) (map[string]string, map[string][]netip.Addr) {
	bridges, proxy := map[string]string{}, map[string][]netip.Addr{}
	if len(nets) == 0 {
		return bridges, proxy
	}
	args := append([]string{"network", "inspect", "--format",
		`{{.Name}}|{{.Id}}|{{index .Options "com.docker.network.bridge.name"}}`}, nets...)
	// A missing network fails the command but the others are still printed.
	res, _ := dockercli.Run(ctx, 20*time.Second, args...)
	for _, line := range strings.Split(res.Stdout, "\n") {
		f := strings.Split(strings.TrimSpace(line), "|")
		if len(f) != 3 || len(f[1]) < 12 {
			continue
		}
		br := f[2]
		if br == "" || br == "<no value>" {
			br = "br-" + f[1][:12]
		}
		if bridgeName.MatchString(br) {
			bridges[f[0]] = br
		}
	}
	res, err := dockercli.Run(ctx, 20*time.Second, "inspect", "--format", "{{json .NetworkSettings.Networks}}", traefikContainer)
	if err != nil || res.Code != 0 {
		return bridges, proxy
	}
	var on map[string]struct{ IPAddress, GlobalIPv6Address string }
	_ = json.Unmarshal([]byte(strings.TrimSpace(res.Stdout)), &on)
	for n, a := range on {
		for _, raw := range []string{a.IPAddress, a.GlobalIPv6Address} {
			if ip, err := netip.ParseAddr(raw); err == nil {
				proxy[n] = append(proxy[n], ip)
			}
		}
	}
	return bridges, proxy
}

// renderBandwidth is one nft transaction: the table, every team's counters, limits and chain, and the removal of
// what the kernel has that no rule wants any more.
func renderBandwidth(rules map[string]bandwidthRule, bridges map[string]string, proxy map[string][]netip.Addr, have []nftObject) string {
	var w strings.Builder
	line := func(f string, a ...any) { fmt.Fprintf(&w, f+"\n", a...) }
	line("add table %s", bwTable)
	line("add chain %s forward { type filter hook forward priority -10; policy accept; }", bwTable)
	line("flush chain %s forward", bwTable)
	for _, o := range have {
		if o.kind == "chain" && o.name != "forward" {
			line("flush chain %s %s", bwTable, o.name)
		}
	}
	want := map[string]bool{"chain forward": true}
	for _, team := range slices.Sorted(maps.Keys(rules)) {
		r := rules[team]
		in, out := team+"_in", team+"_out"
		line("add counter %s %s", bwTable, in)
		line("add counter %s %s", bwTable, out)
		want["counter "+in], want["counter "+out] = true, true
		var brs, p4, p6 []string
		for _, n := range r.Networks {
			if br := bridges[n]; br != "" {
				brs = append(brs, strconv.Quote(br))
				for _, ip := range proxy[n] {
					if ip.Is4() {
						p4 = append(p4, ip.String())
					} else {
						p6 = append(p6, ip.String())
					}
				}
			}
		}
		if len(brs) == 0 {
			continue
		}
		police := func(string) string { return "" }
		if r.Mbit > 0 {
			bps := int64(r.Mbit) * 125000
			for _, dir := range []string{"up", "down"} {
				name := fmt.Sprintf("%s_%s_%d", team, dir, bps)
				line("add limit %s %s { rate over %d bytes/second burst %d bytes; }", bwTable, name, bps, bps/10)
				want["limit "+name] = true
			}
			police = func(dir string) string {
				return fmt.Sprintf("limit name %q drop", fmt.Sprintf("%s_%s_%d", team, dir, bps))
			}
		}
		set := "{ " + strings.Join(brs, ", ") + " }"
		both := "iifname " + set + " oifname " + set
		line("add chain %s %s", bwTable, team)
		want["chain "+team] = true
		rule := func(match, verdict string) {
			if verdict != "" {
				line("add rule %s %s %s", bwTable, team, strings.TrimSpace(match+" "+verdict))
			}
		}
		// Proxy to App is traffic into the team, App to proxy out of it; App to database stays inside.
		for _, fam := range []struct {
			proto string
			addrs []string
		}{{"ip", p4}, {"ip6", p6}} {
			if len(fam.addrs) == 0 {
				continue
			}
			addrs := "{ " + strings.Join(fam.addrs, ", ") + " }"
			rule(both+" "+fam.proto+" saddr "+addrs, police("down"))
			rule(both+" "+fam.proto+" saddr "+addrs, fmt.Sprintf("counter name %q accept", in))
			rule(both+" "+fam.proto+" daddr "+addrs, police("up"))
			rule(both+" "+fam.proto+" daddr "+addrs, fmt.Sprintf("counter name %q accept", out))
		}
		rule(both, "accept")
		rule("iifname "+set, police("up"))
		rule("iifname "+set, fmt.Sprintf("counter name %q accept", out))
		rule("", police("down"))
		rule("", fmt.Sprintf("counter name %q accept", in))
		line("add rule %s forward iifname %s jump %s", bwTable, set, team)
		line("add rule %s forward oifname %s jump %s", bwTable, set, team)
	}
	for _, o := range have {
		if !want[o.kind+" "+o.name] {
			line("delete %s %s %s", o.kind, bwTable, o.name)
		}
	}
	return w.String()
}

// traffic is each team's counters, with an id that changes whenever they restart from 0.
func (b *bandwidthState) traffic(ctx context.Context) map[string]*pb.TeamTraffic {
	out := map[string]*pb.TeamTraffic{}
	if len(b.teams()) == 0 {
		return out
	}
	boot, _ := readFileTrimmed(bootIDFile)
	objs := map[string]nftObject{}
	for _, o := range listBwTable(ctx) {
		if o.kind == "counter" {
			objs[o.name] = o
		}
	}
	for _, t := range b.teams() {
		in, ok1 := objs[t+"_in"]
		out2, ok2 := objs[t+"_out"]
		if ok1 && ok2 {
			out[t] = &pb.TeamTraffic{BytesIn: in.bytes, BytesOut: out2.bytes,
				CounterId: boot + ":" + in.handle + ":" + out2.handle}
		}
	}
	return out
}
