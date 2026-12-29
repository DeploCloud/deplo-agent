package dockercli

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"time"
)

// EnsureNetwork creates the named external network if it is missing, with opts before its name.
func EnsureNetwork(ctx context.Context, name string, opts ...string) error {
	if res, err := Run(ctx, 10*time.Second, "network", "inspect", name); err == nil && res.Code == 0 {
		return nil
	}
	res, err := Run(ctx, 15*time.Second, append(append([]string{"network", "create"}, opts...), name)...)
	if err != nil {
		return err
	}
	if res.Code != 0 && !strings.Contains(res.Stderr, "already exists") {
		return fmt.Errorf("docker network create %s failed: %s", name, res.Stderr)
	}
	return nil
}

// ConnectNetwork attaches a container to a network.
func ConnectNetwork(ctx context.Context, network, container string) error {
	res, err := Run(ctx, 15*time.Second, "network", "connect", network, container)
	if err != nil {
		return err
	}
	if res.Code == 0 || strings.Contains(res.Stderr, "already exists in network") {
		return nil
	}
	return fmt.Errorf("docker network connect %s %s failed: %s", network, container, res.Stderr)
}

// ListNetworks names every docker network on this host.
func ListNetworks(ctx context.Context) (names []string, ok bool) {
	res, err := Run(ctx, 10*time.Second, "network", "ls", "--format", "{{.Name}}")
	if err != nil || res.Code != 0 {
		return nil, false
	}
	return nonEmptyLines(res.Stdout), true
}

// TenantNetworksOf keeps the tenant networks out of a listing - the ones a recreated Traefik has to be put back on.
func TenantNetworksOf(names []string) []string {
	var out []string
	for _, n := range names {
		if IsTenantNetwork(n) {
			out = append(out, n)
		}
	}
	return out
}

// DeploNetworks lists the tenant networks Deplo manages on this host.
func DeploNetworks(ctx context.Context) []string {
	names, _ := ListNetworks(ctx)
	return TenantNetworksOf(names)
}

// ContainerNetworks is the set of networks a container is attached to.
func ContainerNetworks(ctx context.Context, name string) (on map[string]bool, exists bool) {
	res, err := Run(ctx, 10*time.Second, "inspect", "-f",
		"{{range $k, $_ := .NetworkSettings.Networks}}{{$k}} {{end}}", name)
	if err != nil || res.Code != 0 {
		return nil, false
	}
	on = map[string]bool{}
	for _, n := range strings.Fields(res.Stdout) {
		on[n] = true
	}
	return on, true
}

// IsTenantNetwork reports whether a network name is one Deplo mints for an Environment, a team or a preview - never the platform's own.
func IsTenantNetwork(name string) bool {
	return strings.HasPrefix(name, "deplo-env-") ||
		strings.HasPrefix(name, "deplo-team-") ||
		strings.HasPrefix(name, "deplo-preview-")
}

// NetworkHeadroomFor warns when a host with count docker networks is close to running out of them, or answers "" while there is room.
func NetworkHeadroomFor(ctx context.Context, count int) string {
	ceiling, widened := addressPoolCapacity(ctx), true
	if ceiling == 0 {
		ceiling, widened = 31, false
	}
	if count < ceiling-8 {
		return ""
	}
	if widened {
		return fmt.Sprintf(
			"this server has %d docker networks and its address pools hold about %d, so it "+
				"is near the ceiling. Widen \"default-address-pools\" in "+
				"/etc/docker/daemon.json and restart docker, or the next deploy that needs a "+
				"new network will fail.", count, ceiling)
	}
	return fmt.Sprintf(
		"this server has %d docker networks and no widened address pool, so it is near "+
			"the built-in ceiling of about 31. Set \"default-address-pools\" in "+
			"/etc/docker/daemon.json and restart docker, or the next deploy that needs a "+
			"new network will fail.", count)
}

func addressPoolCapacity(ctx context.Context) int {
	res, err := Run(ctx, 10*time.Second, "info", "--format", "{{json .DefaultAddressPools}}")
	if err != nil || res.Code != 0 {
		return 0
	}
	return parseAddressPools(res.Stdout)
}

func parseAddressPools(out string) int {
	var pools []struct {
		Base string `json:"Base"`
		Size int    `json:"Size"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &pools); err != nil {
		return 0
	}
	total := 0
	for _, p := range pools {
		_, ipnet, err := net.ParseCIDR(strings.TrimSpace(p.Base))
		if err != nil || ipnet == nil {
			continue
		}
		base, _ := ipnet.Mask.Size()
		bits := p.Size - base
		if bits < 0 || bits > 20 {
			bits = 20
		}
		total += 1 << bits
	}
	return total
}
