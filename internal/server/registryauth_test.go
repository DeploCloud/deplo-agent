package server

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

func configDirOf(t *testing.T, req *pb.DeployRequest) string {
	t.Helper()
	env := dockerConfigEnv(req)
	if len(env) != 1 || !strings.HasPrefix(env[0], "DOCKER_CONFIG=") {
		t.Fatalf("dockerConfigEnv = %v, want one DOCKER_CONFIG", env)
	}
	return strings.TrimPrefix(env[0], "DOCKER_CONFIG=")
}

func TestWriteDockerConfigWritesAuthsAndCleansUp(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	req := &pb.DeployRequest{
		DeployId: "dep_abc",
		RegistryAuth: []*pb.RegistryAuth{
			{Host: "ghcr.io", Username: "octocat", Password: "ghp_secret"},
		},
	}
	cleanup, err := writeDockerConfig(req)
	if err != nil {
		t.Fatalf("writeDockerConfig: %v", err)
	}
	dir := configDirOf(t, req)
	path := filepath.Join(dir, "config.json")

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat config.json: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("config.json mode = %v, want 0600 (it holds a plaintext token)", info.Mode().Perm())
	}

	var parsed struct {
		Auths map[string]struct {
			Auth string `json:"auth"`
		} `json:"auths"`
	}
	blob, _ := os.ReadFile(path)
	if err := json.Unmarshal(blob, &parsed); err != nil {
		t.Fatalf("config.json is not valid docker config: %v", err)
	}
	want := base64.StdEncoding.EncodeToString([]byte("octocat:ghp_secret"))
	if got := parsed.Auths["ghcr.io"].Auth; got != want {
		t.Fatalf("auths[ghcr.io].auth = %q, want %q", got, want)
	}

	cleanup()
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("credentials survived the deploy at %s", dir)
	}
	if env := dockerConfigEnv(req); env != nil {
		t.Fatalf("dockerConfigEnv after cleanup = %v, want nil", env)
	}
}

// A team with no registry must not get a DOCKER_CONFIG at all: an empty config dir would MASK the host's own ~/.docker/config.json instead of adding to it.
func TestWriteDockerConfigIsANoOpWithoutCredentials(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	req := &pb.DeployRequest{DeployId: "dep_none"}
	cleanup, err := writeDockerConfig(req)
	if err != nil {
		t.Fatalf("writeDockerConfig: %v", err)
	}
	defer cleanup()
	if left, _ := filepath.Glob(filepath.Join(os.TempDir(), "deplo-dockercfg-*")); len(left) != 0 {
		t.Fatalf("wrote a docker config for a deploy that has no credentials: %v", left)
	}
	if env := dockerConfigEnv(req); env != nil {
		t.Fatalf("dockerConfigEnv = %v, want nil", env)
	}
}

// The credentials go to a fresh private dir: one planted at a name derived from the deploy id is never used.
func TestDockerConfigDirIsFreshAndPrivate(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	for _, id := range []string{"dep_x", "../../etc/deplo"} {
		planted := filepath.Join(os.TempDir(), "deplo-dockercfg-"+safeName(id))
		if err := os.MkdirAll(planted, 0o777); err != nil {
			t.Fatal(err)
		}
		req := &pb.DeployRequest{DeployId: id, RegistryAuth: []*pb.RegistryAuth{{Host: "ghcr.io", Username: "u", Password: "p"}}}
		cleanup, err := writeDockerConfig(req)
		if err != nil {
			t.Fatal(err)
		}
		dir := configDirOf(t, req)
		fi, err := os.Stat(dir)
		if err != nil || dir == planted || filepath.Dir(dir) != os.TempDir() || fi.Mode().Perm() != 0o700 {
			t.Fatalf("%q: config dir %s (%v), want a fresh 0700 dir in %s", id, dir, err, os.TempDir())
		}
		if entries, _ := os.ReadDir(planted); len(entries) != 0 {
			t.Fatalf("%q: credentials were written into the planted dir", id)
		}
		cleanup()
	}
}

func safeName(s string) string { return strings.NewReplacer("/", "-", ".", "-").Replace(s) }
