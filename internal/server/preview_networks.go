package server

import (
	"context"
	"strings"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

func stackPreviewNetworks(ctx context.Context, slug string) []string {
	res, err := dockercli.Run(ctx, 15*time.Second, "ps", "-a",
		"--filter", "label=com.docker.compose.project=deplo-"+slug,
		"--format", "{{.Networks}}")
	if err != nil || res.Code != 0 {
		return nil
	}
	return previewNetworksIn(res.Stdout)
}

func previewNetworksIn(psOut string) []string {
	seen := map[string]bool{}
	var out []string
	for _, n := range strings.FieldsFunc(psOut, func(r rune) bool { return r == ',' || r == '\n' || r == ' ' }) {
		if strings.HasPrefix(n, "deplo-preview-") && !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	return out
}

func removePreviewNetworks(ctx context.Context, names []string) {
	for _, n := range names {
		if !strings.HasPrefix(n, "deplo-preview-") {
			continue
		}
		_, _ = dockercli.Run(ctx, 20*time.Second, "network", "disconnect", "-f", n, traefikContainer)
		_, _ = dockercli.Run(ctx, 20*time.Second, "network", "rm", n)
	}
}
