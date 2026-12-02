package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

func TestTraefikConfigRefusesWhenDeploDidNotInstallTraefik(t *testing.T) {
	ctx := context.Background()

	t.Run("no agent dir configured", func(t *testing.T) {
		svc := New(t.TempDir(), t.TempDir(), "/", "")
		res, err := svc.TraefikConfig(ctx, &pb.TraefikConfigRequest{RestartOnly: true})
		if err != nil {
			t.Fatalf("the refusal is a result, not an RPC error: %v", err)
		}
		if res.GetOk() {
			t.Fatal("must not claim success with no Traefik stack to manage")
		}
		if res.GetError() == "" {
			t.Error("a refusal must say why")
		}
	})

	t.Run("agent dir with no traefik stack", func(t *testing.T) {
		svc := New(t.TempDir(), t.TempDir(), "/", "")
		svc.SetAgentDir(t.TempDir())
		res, err := svc.TraefikConfig(ctx, &pb.TraefikConfigRequest{
			ComposeYaml: "services:\n  traefik:\n    image: traefik:v3.7\n",
		})
		if err != nil {
			t.Fatalf("unexpected RPC error: %v", err)
		}
		if res.GetOk() {
			t.Fatal("must refuse to install a Traefik stack where there was none")
		}
		if !strings.Contains(res.GetError(), "did not install Traefik") {
			t.Errorf("the message must name the reason, got %q", res.GetError())
		}
	})
}

func TestTraefikConfigRejectsAnEmptyConfig(t *testing.T) {
	svc, path := serviceWithTraefik(t, "services:\n  traefik:\n    image: traefik:v3.7\n")
	original := readFileOrEmpty(path)

	res, err := svc.TraefikConfig(context.Background(), &pb.TraefikConfigRequest{ComposeYaml: "  \n"})
	if err != nil {
		t.Fatalf("unexpected RPC error: %v", err)
	}
	if res.GetOk() {
		t.Fatal("an empty config must be refused, not written")
	}
	if got := readFileOrEmpty(path); got != original {
		t.Errorf("the stack file was modified by a refused request: %q", got)
	}
	if _, err := os.Stat(path + ".bak"); err == nil {
		t.Error("a refused request must not leave a backup behind either")
	}
}

// A rewrite that fails to come up must leave the host running its OLD config, not merely holding a good file it is not running.
func TestTraefikConfigRestoresThePreviousConfigWhenBringUpFails(t *testing.T) {
	const original = "services:\n  traefik:\n    image: traefik:v3.7\n    container_name: deplo-traefik\n"
	svc, path := serviceWithTraefik(t, original)

	var appliedContent []string
	svc.traefikApply = func(_ context.Context, p string, _ bool) error {
		appliedContent = append(appliedContent, readFileOrEmpty(p))
		if len(appliedContent) == 1 {
			return errors.New("traefik exited immediately")
		}
		return nil
	}

	res, err := svc.TraefikConfig(context.Background(), &pb.TraefikConfigRequest{
		ComposeYaml: "services:\n  traefik:\n    image: traefik:v3.7\n    command: [--api.dashboard=true]\n",
	})
	if err != nil {
		t.Fatalf("unexpected RPC error: %v", err)
	}
	if res.GetOk() {
		t.Fatal("a failed bring-up must be reported as a failure")
	}
	if got := readFileOrEmpty(path); got != original {
		t.Errorf("the previous config must be restored on failure, got:\n%s", got)
	}
	if len(appliedContent) != 2 {
		t.Fatalf("expected a failed apply then a rollback apply, got %d", len(appliedContent))
	}
	if appliedContent[1] != original {
		t.Error("the rollback must bring the RESTORED file up, not leave the host down")
	}
	if !strings.Contains(res.GetError(), "restored") {
		t.Errorf("the operator must be told the rollback happened, got %q", res.GetError())
	}
	if res.GetComposeYaml() != original {
		t.Error("the response must carry the config the host ended up with")
	}
}

// The previous file came back up outside the start lock and without the store merge: it could cross another start.
func TestTraefikConfig_bringsThePreviousFileBackAsAnyStart(t *testing.T) {
	svc, _ := serviceWithTraefik(t, "services:\n  traefik:\n    image: traefik:v3.7\n")
	var locked []bool
	svc.traefikApply = func(context.Context, string, bool) error {
		free := proxyStartMu.TryLock()
		if free {
			proxyStartMu.Unlock()
		}
		if locked = append(locked, !free); len(locked) == 1 {
			return errors.New("traefik exited immediately")
		}
		return nil
	}
	_, _ = svc.TraefikConfig(context.Background(), &pb.TraefikConfigRequest{ComposeYaml: "services: {traefik: {image: traefik}}\n"})
	if !reflect.DeepEqual(locked, []bool{true, true}) {
		t.Fatalf("under the start lock: %v, want the new file and the previous one both", locked)
	}
}

// c51: a member's proxy got a file without the routes of the domains it passes on, as Deplo misread its agent as too
// old, and answered 404 to every App for 54 s. While it is a member passing some on, such a file is refused.
func TestTraefikConfig_keepsTheRoutesOfTheDomainsAMemberPassesOn(t *testing.T) {
	const with = "services:\n  traefik:\n    image: traefik\n    volumes: [./answers.yml:/deplo-dynamic/deplo-answers.yml:ro]\n"
	const without = "services:\n  traefik:\n    image: traefik\n"
	svc, path := serviceWithTraefik(t, with)
	applied := 0
	svc.traefikApply = func(context.Context, string, bool) error { applied++; return nil }
	svc.forwarders().st.Answers = []answer{{AppID: "app_1", Routes: &answerRoutes{TCP: &answerTCP{Routers: map[string]answerTCPRouter{
		"r": {Rule: "HostSNI(`a.example.com`)"}}}}}}
	svc.clusterMember().st.Member = true
	res, err := svc.TraefikConfig(context.Background(), &pb.TraefikConfigRequest{ComposeYaml: without})
	if err != nil || res.GetOk() || applied != 0 || readFileOrEmpty(path) != with {
		t.Fatalf("ok %v, %d applied, file now %q: want the current file kept", res.GetOk(), applied, readFileOrEmpty(path))
	}
	if !strings.Contains(res.GetError(), "passes on 1 domains") {
		t.Fatalf("error %q", res.GetError())
	}
	// A server that left its cluster takes the routes out.
	svc.clusterMember().st.Member = false
	if res, _ := svc.TraefikConfig(context.Background(), &pb.TraefikConfigRequest{ComposeYaml: without}); !res.GetOk() || readFileOrEmpty(path) != without {
		t.Fatalf("after leaving: ok %v, file %q", res.GetOk(), readFileOrEmpty(path))
	}
}

// The happy path: the file is replaced, a backup of the outgoing config is kept, and the answer carries what landed on disk.
func TestTraefikConfigWritesAndKeepsABackup(t *testing.T) {
	const original = "services:\n  traefik:\n    image: traefik:v3.7\n"
	const updated = "services:\n  traefik:\n    image: traefik:v3.7\n    command: [--api.dashboard=true]\n"
	svc, path := serviceWithTraefik(t, original)
	svc.traefikApply = func(context.Context, string, bool) error { return nil }

	res, err := svc.TraefikConfig(context.Background(), &pb.TraefikConfigRequest{ComposeYaml: updated})
	if err != nil {
		t.Fatal(err)
	}
	if !res.GetOk() {
		t.Fatalf("expected success, got %q", res.GetError())
	}
	if got := readFileOrEmpty(path); got != updated {
		t.Errorf("the new config must be on disk, got:\n%s", got)
	}
	if res.GetComposeYaml() != updated {
		t.Error("the response must echo what is on disk")
	}
	if got := readFileOrEmpty(path + ".bak"); got != original {
		t.Errorf("the outgoing config must be kept as .bak, got:\n%s", got)
	}
}

// The config can carry the private key of a TLS certificate the operator pasted in, and the .bak is a copy of the same secret.
func TestTraefikConfigIsNotWorldReadable(t *testing.T) {
	svc, path := serviceWithTraefik(t, "services:\n  traefik:\n    image: traefik:v3.7\n")
	svc.traefikApply = func(context.Context, string, bool) error { return nil }

	res, err := svc.TraefikConfig(context.Background(), &pb.TraefikConfigRequest{
		ComposeYaml: "services:\n  traefik:\n    image: traefik:v3.7\n    command: [--api.dashboard=true]\n",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !res.GetOk() {
		t.Fatalf("expected success, got %q", res.GetError())
	}
	for _, p := range []string{path, path + ".bak"} {
		st, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if mode := st.Mode().Perm(); mode != 0o600 {
			t.Errorf("%s must be 0600, got %#o", filepath.Base(p), mode)
		}
	}
}

// restart_only must never look at compose_yaml - the plain "restart Traefik" button must not become a silent config change.
func TestTraefikConfigRestartOnlyLeavesTheFileAlone(t *testing.T) {
	const original = "services:\n  traefik:\n    image: traefik:v3.7\n"
	svc, path := serviceWithTraefik(t, original)
	var sawRestartOnly bool
	svc.traefikApply = func(_ context.Context, _ string, restartOnly bool) error {
		sawRestartOnly = restartOnly
		return nil
	}

	res, err := svc.TraefikConfig(context.Background(), &pb.TraefikConfigRequest{
		RestartOnly: true,
		ComposeYaml: "services:\n  evil:\n    image: nope\n",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !res.GetOk() {
		t.Fatalf("expected success, got %q", res.GetError())
	}
	if !sawRestartOnly {
		t.Error("a restart must be applied as a restart, not a recreate")
	}
	if got := readFileOrEmpty(path); got != original {
		t.Errorf("restart_only must ignore compose_yaml entirely, got:\n%s", got)
	}
}

func TestRestartControlPlaneRefusesAnUnresolvableHint(t *testing.T) {
	svc := New(t.TempDir(), t.TempDir(), "/", "")

	for _, hint := range []string{"", "definitely-not-a-container-abc123"} {
		res, err := svc.RestartControlPlane(context.Background(),
			&pb.RestartControlPlaneRequest{ControlPlaneHint: hint})
		if err != nil {
			t.Fatalf("unexpected RPC error: %v", err)
		}
		if res.GetOk() {
			t.Fatalf("hint %q must not schedule a restart", hint)
		}
		if res.GetError() == "" {
			t.Errorf("hint %q must explain the refusal", hint)
		}
	}
}

func TestHostInfoReportsTheHostAndIsNeverAnError(t *testing.T) {
	svc := New(t.TempDir(), t.TempDir(), "/", "")
	res, err := svc.HostInfo(context.Background(), &pb.HostInfoRequest{})
	if err != nil {
		t.Fatalf("HostInfo must not fail on a half-broken host: %v", err)
	}
	if res.GetTimeUnixMs() <= 0 {
		t.Error("the clock is always readable")
	}
	if res.GetDiskTotalBytes() <= 0 {
		t.Error("statfs on the data dir must report a total")
	}
	if res.GetTraefikComposeYaml() != "" {
		t.Error("an agent with no data dir must report no Traefik stack")
	}
}

func TestHostInfoReportsTheTraefikStackWhenDeploInstalledIt(t *testing.T) {
	const yaml = "services:\n  traefik:\n    image: traefik:v3.7\n"
	svc, _ := serviceWithTraefik(t, yaml)

	res, err := svc.HostInfo(context.Background(), &pb.HostInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if res.GetTraefikComposeYaml() != yaml {
		t.Errorf("the stack file must come back verbatim, got %q", res.GetTraefikComposeYaml())
	}
}

func serviceWithTraefik(t *testing.T, yaml string) (*Service, string) {
	t.Helper()
	agentDir := t.TempDir()
	dir := filepath.Join(agentDir, "traefik")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "docker-compose.yml")
	if err := os.WriteFile(path, []byte(yaml), 0o644); err != nil {
		t.Fatal(err)
	}
	svc := New(t.TempDir(), t.TempDir(), "/", "")
	svc.SetAgentDir(agentDir)
	return svc, path
}

func TestUpdateControlPlaneRefusesAVersionThatIsNotOne(t *testing.T) {
	svc := New(t.TempDir(), t.TempDir(), "/", "")

	for _, version := range []string{"latest", "0.1", "0.1.1; rm -rf /", "$(id)", "0.1.1 --flag", "0.1.1-", "0.1.1-a..b", "0.1.1-$(id)"} {
		res, err := svc.UpdateControlPlane(context.Background(),
			&pb.UpdateControlPlaneRequest{ControlPlaneHint: "deplo", Version: version})
		if err == nil {
			t.Fatalf("version %q must be refused, got %+v", version, res)
		}
	}
}

func TestUpdateControlPlaneTakesACanaryVersion(t *testing.T) {
	svc := New(t.TempDir(), t.TempDir(), "/", "")
	for _, version := range []string{"0.3.0-canary.1", "1.0.0-rc.2"} {
		_, err := svc.UpdateControlPlane(context.Background(),
			&pb.UpdateControlPlaneRequest{ControlPlaneHint: "definitely-not-a-container-abc123", Version: version})
		if err != nil {
			t.Fatalf("version %q must be accepted, got %v", version, err)
		}
	}
}

func TestUpdateControlPlaneRefusesAnUnresolvableHint(t *testing.T) {
	svc := New(t.TempDir(), t.TempDir(), "/", "")

	for _, hint := range []string{"", "definitely-not-a-container-abc123"} {
		res, err := svc.UpdateControlPlane(context.Background(),
			&pb.UpdateControlPlaneRequest{ControlPlaneHint: hint, Version: "0.1.1"})
		if err != nil {
			t.Fatalf("unexpected RPC error: %v", err)
		}
		if res.GetOk() {
			t.Fatalf("hint %q must not start an installer", hint)
		}
		if res.GetError() == "" {
			t.Errorf("hint %q must explain the refusal", hint)
		}
	}
}

func TestInstallerScriptRefusesABodyThatIsNotAScript(t *testing.T) {
	dir := t.TempDir()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("<html>Sign in to this network</html>"))
	}))
	defer srv.Close()
	restore := installerBase
	installerBase = srv.URL + "/"
	defer func() { installerBase = restore }()

	if _, err := installerScript(context.Background(), dir, installerURL("0.5.0")); err == nil {
		t.Fatal("an HTML body must not be accepted as the installer")
	}
	if _, err := os.Stat(filepath.Join(dir, ".deplo-update.sh")); err == nil {
		t.Error("nothing may be written when the download is not a script")
	}
}

func TestInstallerScriptWritesTheDownloadedScript(t *testing.T) {
	dir := t.TempDir()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("#!/usr/bin/env bash\necho deplo\n"))
	}))
	defer srv.Close()
	restore := installerBase
	installerBase = srv.URL + "/"
	defer func() { installerBase = restore }()

	path, err := installerScript(context.Background(), dir, installerURL("0.5.0"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("the installer was not written: %v", err)
	}
	if info.Mode().Perm() != 0o700 {
		t.Errorf("installer mode is %v, want 0700", info.Mode().Perm())
	}
}

func TestInstallerScriptFallsBackToTheCopyOnDisk(t *testing.T) {
	dir := t.TempDir()
	local := filepath.Join(dir, "install.sh")
	if err := os.WriteFile(local, []byte("#!/bin/bash\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	restore := installerBase
	installerBase = "https://127.0.0.1:1/"
	defer func() { installerBase = restore }()

	path, err := installerScript(context.Background(), dir, installerURL("0.5.0"))
	if err != nil {
		t.Fatalf("a host that cannot reach GitHub must still update: %v", err)
	}
	if path != local {
		t.Errorf("path = %q, want the copy on disk %q", path, local)
	}
}

func TestInstallerComesFromTheRequestedReleaseTag(t *testing.T) {
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		w.Write([]byte("#!/usr/bin/env bash\n"))
	}))
	defer srv.Close()
	restore := installerBase
	installerBase = srv.URL + "/"
	defer func() { installerBase = restore }()

	for _, version := range []string{"0.5.0-canary.18", ""} {
		if _, err := installerScript(context.Background(), t.TempDir(), installerURL(version)); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"/v0.5.0-canary.18/install.sh", "/main/install.sh"}
	if !reflect.DeepEqual(paths, want) {
		t.Fatalf("fetched %v, want %v", paths, want)
	}
}

func TestInstallerScriptDoesNotWriteThroughASymlink(t *testing.T) {
	dir := t.TempDir()
	victim := filepath.Join(t.TempDir(), "victim")
	if err := os.WriteFile(victim, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(victim, filepath.Join(dir, ".deplo-update.sh")); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("#!/usr/bin/env bash\necho deplo\n"))
	}))
	defer srv.Close()
	restore := installerBase
	installerBase = srv.URL + "/"
	defer func() { installerBase = restore }()

	if _, err := installerScript(context.Background(), dir, installerURL("0.5.0")); err == nil {
		t.Fatal("a symlink at the installer path must be refused")
	}
	if got, _ := os.ReadFile(victim); string(got) != "keep" {
		t.Fatalf("the symlink target was overwritten: %q", got)
	}
}

// A proxy that does not mount the answers' routes file gets none beside its stack; one that does finds it.
func TestTraefikConfigWritesTheRoutesFileOnlyForAProxyThatMountsIt(t *testing.T) {
	for name, tc := range map[string]struct {
		compose string
		want    bool
	}{
		"a proxy outside the feature": {"services:\n  traefik:\n    image: traefik\n", false},
		"a proxy that answers":        {"services:\n  traefik:\n    volumes:\n      - ./answers.yml:/deplo-dynamic/deplo-answers.yml:ro\n", true},
	} {
		dir := t.TempDir()
		compose := filepath.Join(dir, "docker-compose.yml")
		if err := os.WriteFile(compose, []byte(tc.compose), 0o600); err != nil {
			t.Fatal(err)
		}
		got := mountsAnswerRoutes(compose)
		if got != tc.want {
			t.Errorf("%s: mounts the routes file %v", name, got)
		}
	}
}
