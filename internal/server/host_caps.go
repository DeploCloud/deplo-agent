package server

import (
	"cmp"
	"context"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/conntrack"
	"golang.org/x/sys/unix"
)

// What the host allows of addresses, firewall and logs, asked again at most once a minute.
var hostProbe struct {
	sync.Mutex
	caps   []string
	at     time.Time
	docker string // the last version it answered
}

// hostCapabilities: each one only where its tool or kernel interface answers, so one missing never hides another.
func (s *Service) hostCapabilities(ctx context.Context, dockerVersion string) []string {
	p := &hostProbe
	p.Lock()
	defer p.Unlock()
	if time.Since(p.at) < time.Minute {
		return p.caps
	}
	// A Docker restarting, or a Hello given up on, says nothing of what the host can do.
	p.docker = cmp.Or(dockerVersion, p.docker)
	ctx = context.WithoutCancel(ctx)
	if p.docker != "" {
		p.at = time.Now()
	}
	p.caps = []string{"host.audit"}
	for _, c := range []struct {
		name string
		ok   func() bool
	}{
		{"ip.bind", func() bool { _, err := exec.LookPath("ip"); return err == nil }},
		// host_ipv6 came with Docker 28.
		{"network.egress-ip", func() bool { return dockerMajor(p.docker) >= 28 }},
		{"egress.smtp-block", func() bool { _, err := runNft(ctx, renderSMTPBlock(nil), "-c"); return err == nil }},
		{"host.guard", func() bool { _, err := runNft(ctx, renderHostGuard(), "-c"); return err == nil }},
		{"egress.log", conntrackOpens},
		{"proxy.access-log", func() bool { return s.traefikDir() != "" }},
		// A hosting profile refuses a server without it (hosting-install).
		{"host.userns-remap", func() bool { return p.docker != "" && usernsRemapped(ctx) }},
	} {
		if c.ok() {
			p.caps = append(p.caps, c.name)
		}
	}
	return p.caps
}

var conntrackOpens = func() bool {
	fd, err := conntrack.Open()
	if err != nil {
		return false
	}
	unix.Close(fd)
	return true
}

func dockerMajor(v string) int {
	n, _ := strconv.Atoi(strings.SplitN(v, ".", 2)[0])
	return n
}
