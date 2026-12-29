package dockercli

import (
	"context"
	"strings"
	"time"
)

// CountRunning counts EVERY running container on the host, returning ok=false when the read itself failed - a caller keeping a gauge must not publish a 0 it never measured.
func CountRunning(ctx context.Context) (int, bool) {
	res, err := Run(ctx, 10*time.Second, "ps", "-q")
	if err != nil || res.Code != 0 {
		return 0, false
	}
	return len(nonEmptyLines(res.Stdout)), true
}

// RunningContainers is CountRunning for a one-shot reader: 0 on any failure.
func RunningContainers(ctx context.Context) int {
	n, _ := CountRunning(ctx)
	return n
}

func nonEmptyLines(out string) []string {
	var lines []string
	for _, l := range strings.Split(out, "\n") {
		if l = strings.TrimSpace(l); l != "" {
			lines = append(lines, l)
		}
	}
	return lines
}

// TraefikRunning reports whether a Traefik reverse proxy container is running on this host.
func TraefikRunning(ctx context.Context) bool {
	res, err := Run(ctx, 5*time.Second, "ps", "--filter", "status=running",
		"--format", "{{.Image}}\t{{.Names}}")
	if err != nil || res.Code != 0 {
		return false
	}
	for _, line := range strings.Split(strings.TrimSpace(res.Stdout), "\n") {
		low := strings.ToLower(line)
		if strings.Contains(low, "traefik") {
			return true
		}
	}
	return false
}

// IsRunning reports whether a named container is in the running state.
func IsRunning(ctx context.Context, name string) bool {
	res, err := Run(ctx, 5*time.Second, "inspect", "-f", "{{.State.Running}}", name)
	if err != nil || res.Code != 0 {
		return false
	}
	return strings.TrimSpace(res.Stdout) == "true"
}

// State returns (exists, runtimeState) for a container, e.g.
func State(ctx context.Context, name string) (bool, string) {
	res, err := Run(ctx, 5*time.Second, "inspect", "-f", "{{.State.Status}}", name)
	if err != nil || res.Code != 0 {
		return false, ""
	}
	return true, strings.TrimSpace(res.Stdout)
}

// StackRunning reports whether ANY container of a Deplo stack is running, keyed by the deplo.slug label rather than a container name.
func StackRunning(ctx context.Context, slug string) bool {
	res, err := Run(ctx, 5*time.Second, "ps", "-q",
		"--filter", "label=deplo.slug="+slug,
		"--filter", "status=running")
	if err != nil || res.Code != 0 {
		return false
	}
	return strings.TrimSpace(res.Stdout) != ""
}
