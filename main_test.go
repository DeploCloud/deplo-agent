package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/DeploCloud/deplo-agent/internal/link"
	"github.com/DeploCloud/deplo-agent/internal/server"
)

func TestLoopbackAddr(t *testing.T) {
	for addr, want := range map[string]bool{
		"127.0.0.1:9443": true,
		"[::1]:9443":     true,
		"localhost:9443": true,
		":9443":          false,
		"0.0.0.0:9443":   false,
		"10.0.0.5:9443":  false,
		"[::]:9443":      false,
		"127.0.0.1":      false,
	} {
		if got := loopbackAddr(addr); got != want {
			t.Errorf("loopbackAddr(%q) = %v, want %v", addr, got, want)
		}
	}
}

// writeInstallEnv writes bootstrap.env the way the install script does.
func writeInstallEnv(t *testing.T, dir, url string) {
	t.Helper()
	body := "DEPLO_BOOTSTRAP_URL=" + url + "\nDEPLO_BOOTSTRAP_TOKEN=spent\nDEPLO_BOOTSTRAP_FINGERPRINT=aa:bb\n"
	if err := os.WriteFile(filepath.Join(dir, "bootstrap.env"), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestLinkAddresses_anAgentEnrolledBeforeTheLinkKeepsItsInstallURL(t *testing.T) {
	dir := t.TempDir()
	writeInstallEnv(t, dir, "https://panel.example.com")

	got, err := linkAddresses(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got != (link.Addresses{Primary: "https://panel.example.com"}) {
		t.Fatalf("addresses = %+v", got)
	}
	// Saved once: a later restart no longer depends on the install's file.
	if err := os.Remove(filepath.Join(dir, "bootstrap.env")); err != nil {
		t.Fatal(err)
	}
	if again, _ := linkAddresses(dir); again != got {
		t.Fatalf("after a restart without bootstrap.env: %+v, want %+v", again, got)
	}
}

func TestLinkAddresses_theSavedPairWinsOverTheInstallFile(t *testing.T) {
	dir := t.TempDir()
	writeInstallEnv(t, dir, "https://old.example.com")
	if err := link.SaveAddresses(dir, link.Addresses{Primary: "https://new.example.com"}); err != nil {
		t.Fatal(err)
	}
	got, err := linkAddresses(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got.Primary != "https://new.example.com" {
		t.Fatalf("primary = %q, want the saved one", got.Primary)
	}
}

// A pair that will not read left a linking agent with nowhere to link, so it stopped at start.
func TestLinkAddresses_aPairThatWillNotReadFallsBackToTheInstallURL(t *testing.T) {
	dir := t.TempDir()
	writeInstallEnv(t, dir, "https://panel.example.com")
	if err := os.WriteFile(link.AddressesPath(dir), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := linkAddresses(dir)
	if err == nil {
		t.Fatal("an unreadable pair must still be reported")
	}
	if got != (link.Addresses{Primary: "https://panel.example.com"}) {
		t.Fatalf("addresses = %+v, want the install URL", got)
	}
	if again, err := link.LoadAddresses(dir); err != nil || again != got {
		t.Fatalf("saved = %+v, %v; want the install URL in place of the broken file", again, err)
	}
}

func TestLinkAddresses_noAddressAnywhereMeansNoLink(t *testing.T) {
	dir := t.TempDir()
	got, err := linkAddresses(dir)
	if err != nil || got.Primary != "" {
		t.Fatalf("addresses = %+v, %v; want none", got, err)
	}
	if _, err := os.Stat(link.AddressesPath(dir)); !os.IsNotExist(err) {
		t.Fatalf("nothing may be saved when there is no address (stat err = %v)", err)
	}
}

func TestListen_noAddressMeansNoListener(t *testing.T) {
	dir := t.TempDir()
	lis, err := listen("", dir)
	if lis != nil || err != nil {
		t.Fatalf("listen(\"\") = %v, %v; a linking agent opens no port at all", lis, err)
	}
	lis, err = listen("127.0.0.1:0", dir)
	if err != nil || lis == nil {
		t.Fatalf("an explicit --addr still listens: %v, %v", lis, err)
	}
	lis.Close()
}

func TestListen_anAgentThatStoppedListeningOpensNoPortOnItsNextStart(t *testing.T) {
	dir := t.TempDir()
	lis, err := listen("127.0.0.1:0", dir)
	if err != nil || lis == nil {
		t.Fatalf("listen: %v, %v", lis, err)
	}
	if err := lis.Stop(); err != nil {
		t.Fatal(err)
	}
	if again, err := listen("127.0.0.1:0", dir); again != nil || err != nil {
		t.Fatalf("after stopping, --addr still opened %v (%v)", again, err)
	}
	// Without an agent dir there is nowhere to remember it, so nothing overrides --addr.
	if lis, err := listen("127.0.0.1:0", ""); lis == nil || err != nil {
		t.Fatalf("listen with no agent dir: %v, %v", lis, err)
	} else {
		lis.Close()
	}
}

func TestPrintCapabilities_tellsAnInstallerThisAgentLinks(t *testing.T) {
	var out strings.Builder
	printCapabilities(&out)
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if !slices.Contains(lines, "agent-link") {
		t.Fatalf("--capabilities printed %q, want an agent-link line", out.String())
	}
	if len(lines) != len(server.Capabilities) {
		t.Fatalf("--capabilities printed %d lines, Hello advertises %d", len(lines), len(server.Capabilities))
	}
}

func TestLinkConfig_neverLinksWithoutMTLS(t *testing.T) {
	dir := t.TempDir()
	if err := link.SaveAddresses(dir, link.Addresses{Primary: "https://panel.example.com"}); err != nil {
		t.Fatal(err)
	}
	if lc, err := linkConfig(true, dir, "agent.crt"); lc != nil || err != nil {
		t.Fatalf("--insecure linked to %+v (err %v): gRPC would cross the internet in the clear", lc, err)
	}
	lc, err := linkConfig(false, dir, "agent.crt")
	if err != nil || lc == nil || lc.Addresses.Current().Primary != "https://panel.example.com" || lc.CertFile != "agent.crt" {
		t.Fatalf("with mTLS: %+v, %v", lc, err)
	}
}
