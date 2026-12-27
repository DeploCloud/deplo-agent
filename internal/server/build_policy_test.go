package server

import (
	"encoding/json"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// policyAllows reads a policy file the way BuildKit does: the last rule that matches decides.
func policyAllows(t *testing.T, file, image string) bool {
	t.Helper()
	var p struct {
		Version int
		Rules   []struct {
			Action   string
			Selector struct{ Identifier string }
		}
	}
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &p); err != nil || p.Version != 1 {
		t.Fatalf("policy %s: %v", b, err)
	}
	// path.Match stops a * at a slash, BuildKit's does not.
	flat := func(s string) string { return strings.ReplaceAll(s, "/", "|") }
	allowed := true
	for _, r := range p.Rules {
		if ok, err := path.Match(flat(r.Selector.Identifier), flat("docker-image://"+image)); err != nil {
			t.Fatal(err)
		} else if ok {
			allowed = r.Action == "ALLOW"
		}
	}
	return allowed
}

// A Dockerfile could start from the image Deplo built for another team's App on the same server.
func TestBuildPolicy_noBuildReadsAnotherAppsImage(t *testing.T) {
	t.Setenv(sourcePolicyEnv, "") // put back after the test
	s := New(t.TempDir(), t.TempDir(), "/", t.TempDir())
	if err := s.PlaceBuildPolicy(); err != nil {
		t.Fatal(err)
	}
	file := os.Getenv(sourcePolicyEnv)
	for image, want := range map[string]bool{
		"docker.io/deplo/web:dpl_1":           false,
		"docker.io/deplo/web/api:latest":      false,
		"docker.io/library/node:22":           true,
		"docker.io/deployer/web:1":            true,
		"ghcr.io/deplo/web:1":                 true,
		"docker.io/library/deplo:1@sha256:ab": true,
	} {
		if got := policyAllows(t, file, image); got != want {
			t.Errorf("%s allowed = %v, want %v", image, got, want)
		}
	}

	log := filepath.Join(t.TempDir(), "env")
	dockerOnPath(t, `echo "$`+sourcePolicyEnv+`" >`+log)
	if _, err := dockercli.Run(t.Context(), time.Minute, "build", "."); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(log); strings.TrimSpace(string(b)) != file {
		t.Errorf("docker got the policy %q, want %q", b, file)
	}
}

func TestBuildPolicy_aFolderThatCannotBeWrittenStopsBuilds(t *testing.T) {
	t.Setenv(sourcePolicyEnv, "")
	base := filepath.Join(t.TempDir(), "file")
	mustWrite(t, base, "")
	s := &Service{dataBase: base}
	if err := s.PlaceBuildPolicy(); err == nil || os.Getenv(sourcePolicyEnv) != filepath.Join(base, "build-policy.json") {
		t.Errorf("err %v, policy %q: want the error, and a policy no build can read", err, os.Getenv(sourcePolicyEnv))
	}
}

func TestStackPolicy_aStackBuildsFromItsOwnImages(t *testing.T) {
	s := &Service{buildTmpDir: t.TempDir()}
	req := &pb.DeployRequest{DeployId: "dep_policy", SourceKind: pb.SourceKind_SOURCE_KIND_COMPOSE, ComposeYaml: `services:
  base:
    build: ./base
    image: deplo/web-base:r1
  api:
    build:
      context: ./api
      additional_contexts: {base: "service:base"}
    image: deplo/web/api
  db:
    image: postgres:17
`}
	drop, err := s.writeStackPolicy(req)
	if err != nil {
		t.Fatal(err)
	}
	env := dockerConfigEnv(req)
	if len(env) != 1 || !strings.HasPrefix(env[0], sourcePolicyEnv+"=") {
		t.Fatalf("env = %v", env)
	}
	file := strings.TrimPrefix(env[0], sourcePolicyEnv+"=")
	for image, want := range map[string]bool{
		"docker.io/deplo/web-base:r1":            true,
		"docker.io/deplo/web-base:r1@sha256:abc": true,
		"docker.io/deplo/web/api:latest":         true,
		"docker.io/deplo/web-base:r12":           false,
		"docker.io/deplo/other:r1":               false,
		"docker.io/library/postgres:17":          true,
	} {
		if got := policyAllows(t, file, image); got != want {
			t.Errorf("%s allowed = %v, want %v", image, got, want)
		}
	}
	drop()
	if _, err := os.Stat(file); !os.IsNotExist(err) || dockerConfigEnv(req) != nil {
		t.Errorf("the policy outlived its deploy: %v %v", err, dockerConfigEnv(req))
	}

	for name, yaml := range map[string]string{
		"nothing to build": "services: {a: {image: 'deplo/other:r1'}}",
		"not a plain name": "services: {a: {build: ., image: 'deplo/*'}, b: {build: ., image: 'deplo/$X'}}",
	} {
		if got := stackBuildImages(yaml); len(got) != 0 {
			t.Errorf("%s: %v", name, slices.Sorted(slices.Values(got)))
		}
	}
}
