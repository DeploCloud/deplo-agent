package hostinfo

import (
	"net"
	"slices"
	"strings"
)

var (
	cgnat = &net.IPNet{IP: net.IPv4(100, 64, 0, 0), Mask: net.CIDRMask(10, 32)}
	// An IPv6-only server's deplo-clat sits in 192.0.0.0/24: an IPv4 for its own way out, never a way in.
	ietf = &net.IPNet{IP: net.IPv4(192, 0, 0, 0), Mask: net.CIDRMask(24, 32)}
)

// PublicAddresses lists the addresses this host answers on from the internet, read from its own interfaces. The
// first of each family is the one it goes out from, when that is among them.
func PublicAddresses() []string {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	var addrs []net.Addr
	for _, ifc := range ifaces {
		if ifc.Flags&net.FlagUp == 0 || containerIface(ifc.Name) {
			continue
		}
		if a, err := ifc.Addrs(); err == nil {
			addrs = append(addrs, a...)
		}
	}
	return outgoingFirst(publicOf(addrs), OutgoingAddresses()...)
}

// OutgoingAddresses is the address this host leaves from towards the internet, one per family with a way out.
func OutgoingAddresses() []string {
	return reachable(outgoing("udp4", "1.1.1.1:53"), outgoing("udp6", "[2606:4700:4700::1111]:53"))
}

// reachable drops the families with no way out, and deplo-clat's.
func reachable(out ...string) []string {
	return slices.DeleteFunc(out, func(a string) bool { return a == "" || ietf.Contains(net.ParseIP(a)) })
}

// outgoing is the address the kernel would leave from towards to. A UDP dial only picks the route: nothing is sent.
func outgoing(network, to string) string {
	c, err := net.Dial(network, to)
	if err != nil {
		return ""
	}
	defer c.Close()
	host, _, _ := net.SplitHostPort(c.LocalAddr().String())
	return host
}

// outgoingFirst moves each address of out ahead of the others of its family; all the rest keep their order.
func outgoingFirst(all []string, out ...string) []string {
	all = slices.Clone(all)
	for _, o := range out {
		at := slices.Index(all, o)
		if at < 0 {
			continue
		}
		v6 := strings.Contains(o, ":")
		first := slices.IndexFunc(all, func(a string) bool { return strings.Contains(a, ":") == v6 })
		all = slices.Insert(slices.Delete(all, at, at+1), first, o)
	}
	return all
}

// publicOf keeps global unicast only: never private, carrier-grade NAT, IETF-reserved, loopback or link-local.
func publicOf(addrs []net.Addr) []string {
	seen := map[string]bool{}
	var out []string
	for _, a := range addrs {
		ipnet, ok := a.(*net.IPNet)
		if !ok {
			continue
		}
		ip := ipnet.IP
		if !ip.IsGlobalUnicast() || ip.IsPrivate() || cgnat.Contains(ip) || ietf.Contains(ip) {
			continue
		}
		s := ip.String()
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

func containerIface(name string) bool {
	return name == "lo" ||
		strings.HasPrefix(name, "veth") ||
		strings.HasPrefix(name, "docker") ||
		strings.HasPrefix(name, "br-")
}
