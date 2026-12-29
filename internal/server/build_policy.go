package server

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"go.yaml.in/yaml/v3"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// sourcePolicyEnv names the file buildx reads its source policy from, for every docker, compose and railpack build.
const sourcePolicyEnv = "EXPERIMENTAL_BUILDKIT_SOURCE_POLICY"

// sourcePolicy keeps a build out of deplo/, where the images of every App on this server are, but for the ones in own.
// The last rule that matches decides.
func sourcePolicy(own ...string) []byte {
	type selector struct {
		Identifier string `json:"identifier"`
	}
	type rule struct {
		Action   string   `json:"action"`
		Selector selector `json:"selector"`
	}
	const images = "docker-image://docker.io/"
	rules := []rule{{"DENY", selector{images + "deplo/*"}}}
	for _, ref := range own {
		rules = append(rules, rule{"ALLOW", selector{images + ref}}, rule{"ALLOW", selector{images + ref + "@*"}})
	}
	b, _ := json.Marshal(map[string]any{"version": 1, "rules": rules})
	return b
}

// PlaceBuildPolicy puts the policy every build of this agent runs under in place, once at start.
func (s *Service) PlaceBuildPolicy() error {
	path := filepath.Join(s.dataBase, "build-policy.json")
	err := os.MkdirAll(s.dataBase, 0o755)
	if err == nil {
		err = writeFileAtomic(path, sourcePolicy(), 0o600)
	}
	// Named even when it could not be written: a build then fails, instead of reading another App's image.
	return errors.Join(err, os.Setenv(sourcePolicyEnv, path))
}

// stackPolicies maps a deploy id to the policy file of its stack.
var stackPolicies sync.Map

// writeStackPolicy lets a stack build from the images it builds itself: before bake, compose turned a `service:` build
// context into that service's image name.
func (s *Service) writeStackPolicy(req *pb.DeployRequest) (func(), error) {
	var own []string
	if isStack(req) {
		own = stackBuildImages(req.GetComposeYaml())
	}
	if len(own) == 0 {
		return func() {}, nil
	}
	f, err := os.CreateTemp(s.buildTmpDir, "deplo-build-policy-")
	if err != nil {
		return nil, err
	}
	id, path := req.GetDeployId(), f.Name()
	drop := func() {
		stackPolicies.CompareAndDelete(id, path)
		_ = os.Remove(path)
	}
	_, err = f.Write(sourcePolicy(own...))
	if err = errors.Join(err, f.Close()); err != nil {
		drop()
		return nil, err
	}
	stackPolicies.Store(id, path)
	return drop, nil
}

// stackBuildImages is every image under deplo/ a stack with builds runs, tag included: the control plane names those
// after the stack that builds them, and refuses any other.
func stackBuildImages(stack string) []string {
	var doc struct {
		Services map[string]struct {
			Image string `yaml:"image"`
		} `yaml:"services"`
	}
	if !stackBuilds(stack) || yaml.Unmarshal([]byte(stack), &doc) != nil {
		return nil
	}
	var refs []string
	for _, svc := range doc.Services {
		ref := svc.Image
		if !strings.HasPrefix(ref, "deplo/") || strings.ContainsAny(ref, "*$@") {
			continue
		}
		if !strings.Contains(ref, ":") {
			ref += ":latest"
		}
		refs = append(refs, ref)
	}
	return refs
}
