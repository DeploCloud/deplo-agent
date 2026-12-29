package server

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// What the host has for quotas, asked again at most once a minute until it has it (DEP-274 §10).
var quotaProbe struct {
	sync.Mutex
	slice, bandwidth, workloads bool
	at                          time.Time
}

// quotaCapabilities: `quota.team-slice` needs cgroup v2, Docker on the systemd driver and cpu, memory and pids
// delegated; `quota.bandwidth` needs nftables' limit and bridge netfilter, `quota.bandwidth.workloads` its counter
// maps too. A missing one never blocks the other.
func quotaCapabilities(ctx context.Context) []string {
	p := &quotaProbe
	p.Lock()
	defer p.Unlock()
	if !(p.slice && p.bandwidth && p.workloads) && time.Since(p.at) > time.Minute {
		p.at = time.Now()
		p.slice = p.slice || teamSliceReady(ctx)
		p.bandwidth = p.bandwidth || bandwidthReady(ctx)
		p.workloads = p.workloads || p.bandwidth && workloadCountersReady(ctx)
	}
	var caps []string
	if p.slice {
		caps = append(caps, "quota.team-slice")
	}
	if p.bandwidth {
		caps = append(caps, "quota.bandwidth")
	}
	if p.workloads {
		caps = append(caps, "quota.bandwidth.workloads")
	}
	return caps
}

func teamSliceReady(ctx context.Context) bool {
	// What this host's root may hand to its slices; systemd turns each on once a slice asks for it.
	ctl, err := os.ReadFile(filepath.Join(cgroupRoot, "cgroup.controllers"))
	if err != nil || !cgroup2Available() {
		return false
	}
	for _, c := range []string{"cpu", "memory", "pids"} {
		if !slices.Contains(strings.Fields(string(ctl)), c) {
			return false
		}
	}
	_, err = exec.LookPath("systemctl")
	return err == nil && dockerOnSystemd(ctx)
}

func dockerOnSystemd(ctx context.Context) bool {
	res, err := dockercli.Run(ctx, 10*time.Second, "info", "--format", "{{.CgroupDriver}}")
	return err == nil && res.Code == 0 && strings.TrimSpace(res.Stdout) == "systemd"
}

// bridgeNF is the switch that shows traffic between two containers on one bridge to nftables.
var bridgeNF = "/proc/sys/net/bridge/bridge-nf-call-iptables"

const nftProbe = "table inet deplo_bw_probe { limit l { rate over 1 mbytes/second; }; }\n"

func bandwidthReady(ctx context.Context) bool {
	if _, err := exec.LookPath("nft"); err != nil {
		return false
	}
	// --check runs the transaction in the kernel and throws it away: it fails where nft_limit is missing.
	if _, err := runNft(ctx, nftProbe, "-c"); err != nil {
		return false
	}
	// Loaded only once a bandwidth rule asks for it: it sends every bridge of the host through the firewall.
	if _, err := os.Stat(bridgeNF); err == nil {
		return true
	}
	return exec.CommandContext(ctx, "modprobe", "-n", "br_netfilter").Run() == nil
}

const nftMapProbe = `table inet deplo_bw_probe { counter c { }; chain f { counter name ip saddr map { 192.0.2.1 : "c" }; }; }
`

func workloadCountersReady(ctx context.Context) bool {
	_, err := runNft(ctx, nftMapProbe, "-c")
	return err == nil
}

// diskQuota is how a team's disk quota holds on this server: measured on Docker, whose one data-root every team shares.
func diskQuota() (state, reason string) { return "measured", "docker" }
