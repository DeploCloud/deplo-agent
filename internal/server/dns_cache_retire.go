package server

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/atomicfile"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

const dnsCacheIP = "10.201.0.1"

// Paths a test points elsewhere.
var (
	resolvConf      = "/etc/resolv.conf"
	dnsCacheUnits   = "/etc/systemd/system/deplo-dns-*.service"
	dnsCacheScripts = "/usr/local/sbin/deplo-dns-*"
)

// RetireDNSCache takes away the DNS cache older installs set up. A running container keeps the resolver it started
// with, so the cache goes once none of them asks it any more, and nothing is restarted for it.
func (s *Service) RetireDNSCache(ctx context.Context) {
	for {
		gone, err := s.retireDNSCache(ctx)
		if err != nil {
			log.Printf("deplo-agent: retire the DNS cache: %v", err)
		}
		if gone {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Hour):
		}
	}
}

func (s *Service) retireDNSCache(ctx context.Context) (gone bool, err error) {
	units, _ := filepath.Glob(dnsCacheUnits)
	if len(units) == 0 {
		return true, nil
	}
	moved, err := leaveDNSCache()
	if err != nil {
		return false, err
	}
	// Off at boot but still up now: a reboot starts every container on the server's own resolvers.
	for _, u := range units {
		if err := runSystemctl(ctx, "disable", filepath.Base(u)); err != nil {
			return false, err
		}
	}
	// A container starting right now may have read the old file: the next pass sees it.
	if moved {
		log.Printf("deplo-agent: this server left its DNS cache, which goes once no container uses it")
		return false, nil
	}
	caches, used, err := dnsCacheUse(ctx)
	if err != nil || used {
		return false, err
	}
	for _, id := range caches {
		if res, err := dockercli.Run(ctx, time.Minute, "rm", "-f", id); err != nil || res.Code != 0 {
			return false, fmt.Errorf("docker rm: %v %s", err, strings.TrimSpace(res.Stderr))
		}
	}
	for _, u := range units {
		_ = runSystemctl(ctx, "stop", filepath.Base(u))
	}
	_ = exec.CommandContext(ctx, "ip", "link", "del", "deplo-dns0").Run()
	if s.agentDir != "" {
		_ = os.RemoveAll(filepath.Join(s.agentDir, "dns-cache"))
	}
	scripts, _ := filepath.Glob(dnsCacheScripts)
	// The units last: they are what brings an interrupted pass back here.
	for _, p := range append(scripts, units...) {
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			return false, err
		}
	}
	_ = runSystemctl(ctx, "daemon-reload")
	log.Printf("deplo-agent: the DNS cache is gone")
	return true, nil
}

// leaveDNSCache puts back the resolvers the server had before the cache, and says whether it changed them.
func leaveDNSCache() (bool, error) {
	conf, err := os.ReadFile(resolvConf)
	if err != nil {
		return false, err
	}
	if _, asks := withoutDNSCache(string(conf)); !asks {
		return false, nil
	}
	bak := resolvConf + ".deplo-bak"
	if b, err := os.ReadFile(bak); err == nil {
		conf = b
	}
	own, _ := withoutDNSCache(string(conf))
	if err := atomicfile.Write(resolvConf, []byte(own), 0o644); err != nil {
		return false, err
	}
	_ = os.Remove(bak)
	return true, nil
}

// withoutDNSCache drops the cache from a resolv.conf, never leaving it without a resolver, and says if it was there.
func withoutDNSCache(conf string) (own string, asks bool) {
	servers := 0
	for _, l := range strings.Split(strings.TrimRight(conf, "\n"), "\n") {
		f := strings.Fields(l)
		if len(f) > 1 && f[0] == "nameserver" {
			if f[1] == dnsCacheIP {
				asks = true
				continue
			}
			servers++
		}
		own += l + "\n"
	}
	if servers == 0 {
		own += "nameserver 1.1.1.1\nnameserver 8.8.8.8\n"
	}
	return own, asks
}

// dnsCacheUse is the cache's own containers, and whether another running one still resolves through it. Docker
// writes the resolver a container started with, in its resolv.conf, even where its embedded DNS answers first.
func dnsCacheUse(ctx context.Context) (caches []string, used bool, err error) {
	ps, err := dockercli.Run(ctx, 20*time.Second, "ps", "-aq", "--no-trunc")
	if err != nil || ps.Code != 0 {
		return nil, false, fmt.Errorf("docker ps: %v %s", err, strings.TrimSpace(ps.Stderr))
	}
	ids := strings.Fields(ps.Stdout)
	if len(ids) == 0 {
		return nil, false, nil
	}
	res, err := dockercli.Run(ctx, time.Minute, append([]string{"inspect", "--type", "container", "--format",
		"{{.Id}}\t{{.State.Running}}\t{{.ResolvConfPath}}\t{{json .HostConfig.PortBindings}}"}, ids...)...)
	if err != nil || res.Code != 0 {
		return nil, false, fmt.Errorf("docker inspect: %v %s", err, strings.TrimSpace(res.Stderr))
	}
	for _, l := range strings.Split(strings.TrimSpace(res.Stdout), "\n") {
		f := strings.SplitN(l, "\t", 4)
		if len(f) != 4 {
			return nil, false, fmt.Errorf("docker inspect answered %q", l)
		}
		if strings.Contains(f[3], `"HostIp":"`+dnsCacheIP+`"`) {
			caches = append(caches, f[0])
			continue
		}
		if f[1] != "true" || f[2] == "" {
			continue
		}
		conf, err := os.ReadFile(f[2])
		if err != nil {
			return nil, false, err
		}
		used = used || asksDNSCache(string(conf))
	}
	return caches, used, nil
}

// asksDNSCache reads both shapes Docker writes: `nameserver IP` and `# ExtServers: [host(IP)]`.
func asksDNSCache(conf string) bool {
	for _, w := range strings.FieldsFunc(conf, func(r rune) bool { return strings.ContainsRune(" \t\n[]()", r) }) {
		if w == dnsCacheIP {
			return true
		}
	}
	return false
}
