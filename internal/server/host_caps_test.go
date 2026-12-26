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
	t.Cleanup(func() { runNft, conntrackOpens = wasNft, wasCT; hostProbe.at, hostProbe.docker = time.Time{}, "" })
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

// Docker restarts under a running agent: its version is not known, and what it can do is what it could.
func TestHostCapabilities_surviveADockerThatDoesNotAnswer(t *testing.T) {
	wasNft, wasCT := runNft, conntrackOpens
	reset := func() { hostProbe.at, hostProbe.docker = time.Time{}, "" }
	t.Cleanup(func() { runNft, conntrackOpens = wasNft, wasCT; reset() })
	dockerOnPath(t, `echo '["name=userns"]|/var/lib/docker/100000.100000'`)
	conntrackOpens = func() bool { return true }
	runNft = func(ctx context.Context, _ string, _ ...string) (string, error) { return "", ctx.Err() }
	want := []string{"network.egress-ip", "egress.smtp-block", "host.userns-remap"}
	has := func(when string, ctx context.Context, version string) {
		t.Helper()
		got := (&Service{}).hostCapabilities(ctx, version)
		for _, c := range want {
			if !slices.Contains(got, c) {
				t.Fatalf("%s: %s missing: %v", when, c, got)
			}
		}
	}

	reset()
	(&Service{}).hostCapabilities(t.Context(), "")
	has("Docker up right after", t.Context(), "29.1.0")
	hostProbe.at = time.Time{}
	has("Docker down again", t.Context(), "")
	hostProbe.at = time.Time{}
	gone, cancel := context.WithCancel(t.Context())
	cancel()
	has("a Hello given up on", gone, "29.1.0")
}
