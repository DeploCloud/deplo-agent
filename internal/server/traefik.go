package server

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

const traefikContainer = "deplo-traefik"

func (s *Service) ensureTenantNetworkWarned(ctx context.Context, network string) (string, error) {
	if err := s.ensureTenantNetwork(ctx, network); err != nil {
		return "", err
	}
	names, ok := dockercli.ListNetworks(ctx)
	if !ok {
		return "", nil
	}
	reconnectTraefikToTenantNetworks(ctx, dockercli.TenantNetworksOf(names))
	return dockercli.NetworkHeadroomFor(ctx, len(names)), nil
}

func reconnectTraefikToTenantNetworks(ctx context.Context, tenant []string) {
	on, exists := dockercli.ContainerNetworks(ctx, traefikContainer)
	if !exists {
		return
	}
	for _, n := range missingNetworks(on, tenant) {
		_ = dockercli.ConnectNetwork(ctx, n, traefikContainer)
	}
}

func missingNetworks(on map[string]bool, want []string) []string {
	var out []string
	for _, n := range want {
		if !on[n] {
			out = append(out, n)
		}
	}
	return out
}

func (s *Service) traefikDir() string {
	if s.agentDir == "" {
		return ""
	}
	return filepath.Join(s.agentDir, "traefik")
}

func (s *Service) traefikCompose() string {
	dir := s.traefikDir()
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, "docker-compose.yml")
}

// TraefikConfig restarts, or rewrites and restarts, this host's deplo-traefik stack.
func (s *Service) TraefikConfig(ctx context.Context, req *pb.TraefikConfigRequest) (*pb.TraefikConfigResponse, error) {
	// The link may drop because of this very change: the proxy must still come up, or go back.
	ctx = context.WithoutCancel(ctx)
	path := s.traefikCompose()
	if path == "" {
		return &pb.TraefikConfigResponse{
			Ok:    false,
			Error: "this agent has no data directory configured, so it does not manage a Traefik stack",
		}, nil
	}
	if _, err := os.Stat(path); err != nil {
		return &pb.TraefikConfigResponse{
			Ok: false,
			Error: "Deplo did not install Traefik on this host, so it cannot manage it here. " +
				"This server is either behind your own reverse proxy or has no proxy at all.",
		}, nil
	}

	// An update of the agent waits for this, and a restart that cuts it anyway is finished by FinishProxyApply.
	defer s.working()()
	marker := path + proxyApplying
	defer func() { _ = os.Remove(marker) }()

	if !req.GetRestartOnly() {
		yaml := req.GetComposeYaml()
		if strings.TrimSpace(yaml) == "" {
			return &pb.TraefikConfigResponse{Ok: false, Error: "no Traefik configuration was sent"}, nil
		}
		_ = os.Remove(path + ".bak")
		if err := os.Link(path, path+".bak"); err != nil {
			return &pb.TraefikConfigResponse{
				Ok:    false,
				Error: fmt.Sprintf("could not back up the current Traefik config: %v", err),
			}, nil
		}
		if err := writeFileAtomic(path, []byte(yaml), 0o600); err != nil {
			return &pb.TraefikConfigResponse{
				Ok:    false,
				Error: fmt.Sprintf("could not write the Traefik config: %v", err),
			}, nil
		}
		_ = os.Chmod(path+".bak", 0o600)
	}
	_ = os.WriteFile(marker, nil, 0o600)

	if err := s.startProxy(ctx, path, req.GetRestartOnly()); err != nil {
		if !req.GetRestartOnly() {
			if rerr := os.Rename(path+".bak", path); rerr == nil {
				// Like any start: under the start lock, with the store merged.
				fmt.Fprintf(os.Stderr, "deplo-agent: the proxy did not start with its new configuration (%v): the previous one is back\n", err)
				if rerr := s.startProxy(ctx, path, false); rerr != nil {
					fmt.Fprintf(os.Stderr, "deplo-agent: the previous proxy configuration did not start either: %v\n", rerr)
				}
			}
			return &pb.TraefikConfigResponse{
				Ok:          false,
				Error:       fmt.Sprintf("%v - the previous Traefik config was restored", err),
				ComposeYaml: readFileOrEmpty(path),
			}, nil
		}
		return &pb.TraefikConfigResponse{Ok: false, Error: err.Error(), ComposeYaml: readFileOrEmpty(path)}, nil
	}

	return &pb.TraefikConfigResponse{Ok: true, ComposeYaml: readFileOrEmpty(path)}, nil
}

// proxyApplying ends the name of the file that stands beside the proxy's config while it is being applied.
const proxyApplying = ".applying"

// FinishProxyApply brings the proxy up again when the agent, or the server, stopped while applying its config.
func (s *Service) FinishProxyApply(ctx context.Context) {
	path := s.traefikCompose()
	if path == "" {
		return
	}
	marker := path + proxyApplying
	if _, err := os.Stat(marker); err != nil {
		return
	}
	if err := s.startProxy(ctx, path, false); err != nil {
		fmt.Fprintf(os.Stderr, "deplo-agent: the proxy's interrupted change could not be finished: %v\n", err)
		return
	}
	_ = os.Remove(marker)
}

func (s *Service) applyTraefik(ctx context.Context, path string, restartOnly bool) error {
	if s.traefikApply != nil {
		return s.traefikApply(ctx, path, restartOnly)
	}
	return s.bringUpTraefik(ctx, path, restartOnly)
}

func (s *Service) bringUpTraefik(ctx context.Context, path string, restartOnly bool) error {
	if restartOnly {
		res, err := dockercli.Run(ctx, 90*time.Second, "restart", traefikContainer)
		if err != nil {
			return fmt.Errorf("could not restart Traefik: %v", err)
		}
		if res.Code != 0 {
			return fmt.Errorf("could not restart Traefik: %s", firstLine(res.Stderr))
		}
		proxyFirst(ctx, traefikContainer)
		return nil
	}
	// What a cut recreate left stopped would keep the next one from starting every service.
	_, _ = dockercli.Run(ctx, 60*time.Second, "compose", "-f", path, "rm", "-f")
	args := []string{"compose", "-f", path, "up", "-d", "--remove-orphans", "--timeout", "3"}
	// The old proxy refuses every new visitor while it drains: 3 s, not Docker's 10.
	if !sidecarsOnly(path+".bak", path) {
		args = slices.Insert(args, 5, "--force-recreate")
	}
	res, err := dockercli.Run(ctx, 180*time.Second, args...)
	if err != nil {
		return fmt.Errorf("could not apply the Traefik configuration: %v", err)
	}
	if res.Code != 0 {
		return fmt.Errorf("could not apply the Traefik configuration: %s", lastLine(res.Stderr))
	}
	// The new proxy comes level with the agent on the CPU at once (c43: 3.6 s to its routes on one core).
	proxyFirst(ctx, traefikContainer)
	for _, n := range dockercli.DeploNetworks(ctx) {
		if err := dockercli.ConnectNetwork(ctx, n, traefikContainer); err != nil {
			return fmt.Errorf("could not reconnect Traefik to %s: %v", n, err)
		}
	}
	return nil
}

func readFileOrEmpty(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return string(b)
}
