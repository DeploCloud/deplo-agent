package server

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// A link that drops cancels the call: what it was switching must still come up whole.
func TestLinkDrop_leavesNothingHalfSwitched(t *testing.T) {
	cases := map[string]func(context.Context, *Service){
		"reroute": func(ctx context.Context, s *Service) {
			_, _ = s.Reroute(ctx, &pb.RerouteRequest{Slug: "app-x", Network: "deplo-team-x", ComposeYaml: "services:\n  app:\n    image: nginx\n"})
		},
		"start": func(ctx context.Context, s *Service) {
			_, _ = s.StartStack(ctx, &pb.StackRef{Slug: "app-x"})
		},
		"proxy": func(ctx context.Context, s *Service) {
			_, _ = s.TraefikConfig(ctx, &pb.TraefikConfigRequest{ComposeYaml: "services:\n  traefik:\n    image: traefik:v3.7\n"})
		},
	}
	for name, call := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			begun, done := filepath.Join(dir, "begun"), filepath.Join(dir, "done")
			dockerOnPath(t, `case "$*" in *" up "*|*" start"*) touch `+begun+`; sleep 0.5; touch `+done+` ;; esac`)
			s, _ := serviceWithTraefik(t, "services:\n  traefik:\n    image: traefik:v3.6\n")
			ctx, drop := context.WithCancel(context.Background())
			go func() {
				for !isFile(begun) {
					time.Sleep(10 * time.Millisecond)
				}
				drop()
			}()
			call(ctx, s)
			if _, err := os.Stat(done); err != nil {
				t.Fatal("the containers were left half switched")
			}
		})
	}
}
