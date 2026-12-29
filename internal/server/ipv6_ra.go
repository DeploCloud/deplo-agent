package server

import (
	"bufio"
	"io"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Paths a test points elsewhere.
var (
	procIfInet6 = "/proc/net/if_inet6"
	ipv6Conf    = "/proc/sys/net/ipv6/conf"
	sysctlDir   = "/etc/sysctl.d"
)

// raDevices is every interface with a global address it learned from a router advert (no IFA_F_PERMANENT flag).
func raDevices(ifInet6 io.Reader) []string {
	var devs []string
	seen := map[string]bool{}
	sc := bufio.NewScanner(ifInet6)
	for sc.Scan() {
		f := strings.Fields(sc.Text())
		if len(f) != 6 || f[3] != "00" {
			continue
		}
		flags, err := strconv.ParseUint(f[4], 16, 32)
		if err != nil || flags&0x80 != 0 || seen[f[5]] {
			continue
		}
		seen[f[5]] = true
		devs = append(devs, f[5])
	}
	return devs
}

// keepRARoute keeps router adverts on where IPv6 forwarding, which any IPv6 network turns on, would drop them and
// the default route with them. Only where this agent's saved egress uses IPv6: a standard host stays as it is.
func (s *Service) keepRARoute() {
	if s.networkEgress().usesIPv6() {
		keepRARouteNow()
	}
}

// keepRARouteNow turns accept_ra 1 into 2 on each interface with an advertised address, and keeps it for boot.
func keepRARouteNow() {
	f, err := os.Open(procIfInet6)
	if err != nil {
		return
	}
	defer f.Close()
	for _, dev := range raDevices(f) {
		p := filepath.Join(ipv6Conf, dev, "accept_ra")
		if b, err := os.ReadFile(p); err != nil || strings.TrimSpace(string(b)) != "1" {
			continue
		}
		if err := os.WriteFile(p, []byte("2\n"), 0o644); err != nil {
			log.Printf("deplo-agent: keep router adverts on %s: %v", dev, err)
			continue
		}
		line := "net/ipv6/conf/" + dev + "/accept_ra = 2\n"
		_ = os.WriteFile(filepath.Join(sysctlDir, "60-deplo-ipv6-ra-"+dev+".conf"), []byte(line), 0o644)
		log.Printf("deplo-agent: router adverts kept on %s, so its IPv6 route survives forwarding", dev)
	}
}
