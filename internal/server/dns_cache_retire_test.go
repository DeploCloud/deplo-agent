package server

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// dnsCacheHost is a server that still has the cache, with only fake commands on its PATH.
func dnsCacheHost(t *testing.T, resolv, bak string) (s *Service, dir string, ran func() string) {
	t.Helper()
	dir = t.TempDir()
	write := func(name, body string, mode os.FileMode) string {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), mode); err != nil {
			t.Fatal(err)
		}
		return p
	}
	calls := filepath.Join(dir, "calls")
	write("bin/docker", "#!/bin/sh\necho \"docker $1 $2 $3\" >>"+calls+`
case "$1" in
ps) echo cache; echo app ;;
inspect)
  printf 'cache\ttrue\t/none\t{"53/udp":[{"HostIp":"10.201.0.1","HostPort":"53"}]}\n'
  printf 'app\ttrue\t`+dir+`/app.resolv\t{}\n' ;;
esac
`, 0o755)
	write("bin/ip", "#!/bin/sh\necho \"ip $*\" >>"+calls+"\n", 0o755)
	t.Setenv("PATH", filepath.Join(dir, "bin"))
	write("app.resolv", "nameserver 127.0.0.11\n# ExtServers: [host(10.201.0.1)]\n", 0o644)
	write("units/deplo-dns-iface.service", "", 0o644)
	write("sbin/deplo-dns-iface", "", 0o755)
	write("agent/dns-cache/Corefile", "", 0o644)

	oldConf, oldUnits, oldScripts, oldCtl := resolvConf, dnsCacheUnits, dnsCacheScripts, runSystemctl
	t.Cleanup(func() {
		resolvConf, dnsCacheUnits, dnsCacheScripts, runSystemctl = oldConf, oldUnits, oldScripts, oldCtl
	})
	resolvConf = write("resolv.conf", resolv, 0o644)
	if bak != "" {
		write("resolv.conf.deplo-bak", bak, 0o644)
	}
	dnsCacheUnits = filepath.Join(dir, "units/deplo-dns-*.service")
	dnsCacheScripts = filepath.Join(dir, "sbin/deplo-dns-*")
	ctl := ""
	runSystemctl = func(_ context.Context, args ...string) error {
		ctl += "systemctl " + strings.Join(args, " ") + "\n"
		return nil
	}
	return &Service{agentDir: filepath.Join(dir, "agent")}, dir, func() string {
		b, _ := os.ReadFile(calls)
		return ctl + string(b)
	}
}

func TestRetireDNSCache_waitsForTheLastContainerThatAsksIt(t *testing.T) {
	s, dir, ran := dnsCacheHost(t, "nameserver 10.201.0.1\nnameserver 9.9.9.9\n",
		"search acme.com\nnameserver 9.9.9.9\nnameserver 149.112.112.112\n")
	pass := func(want bool) {
		t.Helper()
		if gone, err := s.retireDNSCache(context.Background()); err != nil || gone != want {
			t.Fatalf("gone=%v err=%v, want gone=%v", gone, err, want)
		}
	}

	pass(false)
	if b, _ := os.ReadFile(resolvConf); string(b) != "search acme.com\nnameserver 9.9.9.9\nnameserver 149.112.112.112\n" {
		t.Fatalf("the server's own resolvers are not back: %q", b)
	}
	if strings.Contains(ran(), "docker") || !strings.Contains(ran(), "systemctl disable deplo-dns-iface.service") {
		t.Fatalf("the first pass only leaves the cache:\n%s", ran())
	}

	pass(false)
	if strings.Contains(ran(), "docker rm") || strings.Contains(ran(), "ip link") {
		t.Fatalf("the cache went while an app still asks it:\n%s", ran())
	}

	// The app was deployed again.
	if err := os.WriteFile(filepath.Join(dir, "app.resolv"), []byte("nameserver 127.0.0.11\n# ExtServers: [host(10.201.0.10)]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	pass(true)
	if !strings.Contains(ran(), "docker rm -f cache") || strings.Contains(ran(), "docker rm -f app") ||
		!strings.Contains(ran(), "ip link del deplo-dns0") {
		t.Fatalf("the cache is not gone:\n%s", ran())
	}
	for _, p := range []string{"units/deplo-dns-iface.service", "sbin/deplo-dns-iface", "agent/dns-cache", "resolv.conf.deplo-bak"} {
		if _, err := os.Stat(filepath.Join(dir, p)); !os.IsNotExist(err) {
			t.Errorf("%s is still there", p)
		}
	}
}

func TestRetireDNSCache_keepsItWhenAContainerCannotBeRead(t *testing.T) {
	s, dir, ran := dnsCacheHost(t, "nameserver 9.9.9.9\n", "")
	if err := os.Remove(filepath.Join(dir, "app.resolv")); err != nil {
		t.Fatal(err)
	}
	if gone, err := s.retireDNSCache(context.Background()); gone || err == nil {
		t.Fatalf("gone=%v err=%v", gone, err)
	}
	if strings.Contains(ran(), "docker rm") {
		t.Fatal("the cache went without knowing who asks it")
	}
}

func TestRetireDNSCache_touchesNothingWhereItNeverWas(t *testing.T) {
	s, dir, ran := dnsCacheHost(t, "nameserver 10.201.0.1\n", "")
	if err := os.Remove(filepath.Join(dir, "units/deplo-dns-iface.service")); err != nil {
		t.Fatal(err)
	}
	if gone, err := s.retireDNSCache(context.Background()); !gone || err != nil || ran() != "" {
		t.Fatalf("gone=%v err=%v ran=%q", gone, err, ran())
	}
}

func TestWithoutDNSCache(t *testing.T) {
	for in, want := range map[string]string{
		"nameserver 10.201.0.1\n":                       "nameserver 1.1.1.1\nnameserver 8.8.8.8\n",
		"nameserver 10.201.0.1\nnameserver 9.9.9.9\n":   "nameserver 9.9.9.9\n",
		"options edns0\nnameserver 10.201.0.10\n":       "options edns0\nnameserver 10.201.0.10\n",
		"search acme.com\nnameserver 10.201.0.1\n# x\n": "search acme.com\n# x\nnameserver 1.1.1.1\nnameserver 8.8.8.8\n",
	} {
		got, asks := withoutDNSCache(in)
		if got != want || asks != strings.Contains(in, "10.201.0.1\n") {
			t.Errorf("%q gave %q, asks=%v", in, got, asks)
		}
	}
}
