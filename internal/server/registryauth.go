package server

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// dockerConfigDirs maps a deploy id to its registry config dir: a random one, so nobody can plant it first.
var dockerConfigDirs sync.Map

// dockerConfigEnv is what the docker commands of this deploy alone run with: its registry logins, its build policy.
func dockerConfigEnv(req *pb.DeployRequest) []string {
	var env []string
	if dir, ok := dockerConfigDirs.Load(req.GetDeployId()); ok && len(req.GetRegistryAuth()) > 0 {
		env = append(env, "DOCKER_CONFIG="+dir.(string))
	}
	if file, ok := stackPolicies.Load(req.GetDeployId()); ok {
		env = append(env, sourcePolicyEnv+"="+file.(string))
	}
	return env
}

func writeDockerConfig(req *pb.DeployRequest) (func(), error) {
	auths := req.GetRegistryAuth()
	if len(auths) == 0 {
		return func() {}, nil
	}
	entries := map[string]map[string]string{}
	for _, a := range auths {
		host := strings.TrimSpace(a.GetHost())
		if host == "" {
			continue
		}
		entries[host] = map[string]string{
			"auth": base64.StdEncoding.EncodeToString(
				[]byte(a.GetUsername() + ":" + a.GetPassword()),
			),
		}
	}
	if len(entries) == 0 {
		return func() {}, nil
	}
	blob, err := json.Marshal(map[string]any{"auths": entries})
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "deplo-dockercfg-")
	if err != nil {
		return nil, err
	}
	id := req.GetDeployId()
	cleanup := func() {
		dockerConfigDirs.CompareAndDelete(id, dir)
		_ = os.RemoveAll(dir)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.json"), blob, 0o600); err != nil {
		cleanup()
		return nil, err
	}
	dockerConfigDirs.Store(id, dir)
	return cleanup, nil
}

// sweepTempSecrets removes the credential files a crash left behind: registry auth and cron variables.
func sweepTempSecrets() {
	for _, pattern := range []string{"deplo-dockercfg-*", jobEnvFilePrefix + "*"} {
		matches, _ := filepath.Glob(filepath.Join(os.TempDir(), pattern))
		for _, m := range matches {
			_ = os.RemoveAll(m)
		}
	}
}
