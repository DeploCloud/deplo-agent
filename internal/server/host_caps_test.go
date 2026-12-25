package server

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

func TestHostCapabilities_dropOnlyWhatTheHostLacks(t *testing.T) {
	wasNft, wasCT := runNft, conntrackOpens
	t.Cleanup(func() { runNft, conntrackOpens = wasNft, wasCT; hostProbe.at = time.Time{} })
	dockerOnPath(t, `echo '["name=seccomp,profile=builtin","name=userns"]|/var/lib/docker/100000.100000'`)
	conntrackOpens = func() bool { return true }
	nftOK := false
	runNft = func(context.Context, string, ...string) (string, error) {
		if nftOK {
			return "", nil
		}
		return "", errors.New("no nf_tables here")
	}

	hostProbe.at = time.Time{}
	got := (&Service{}).hostCapabilities(t.Context(), "27.5.1")
	for _, c := range []string{"network.egress-ip", "egress.smtp-block", "host.guard", "proxy.access-log"} {
		if slices.Contains(got, c) {
			t.Fatalf("%s offered on a host without it: %v", c, got)
		}
	}
	for _, c := range []string{"host.audit", "egress.log", "host.userns-remap"} {
		if !slices.Contains(got, c) {
			t.Fatalf("%s missing: %v", c, got)
		}
	}

	nftOK, hostProbe.at = true, time.Time{}
	got = (&Service{}).hostCapabilities(t.Context(), "29.1.0")
	for _, c := range []string{"network.egress-ip", "egress.smtp-block", "host.guard"} {
		if !slices.Contains(got, c) {
			t.Fatalf("%s missing once the host has it: %v", c, got)
		}
	}
}
