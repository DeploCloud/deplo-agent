package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
	"github.com/DeploCloud/deplo-agent/internal/safepath"
)

// checkFilesBinds refuses a mount source under the app's files dir that resolves outside it: the
// app's containers can write that dir, and Docker follows a link they planted to anywhere on the host.
func (s *Service) checkFilesBinds(slug string, rels []string) error {
	root, err := resolveHostPath(s.filesRoot(slug))
	if err != nil {
		return err
	}
	for _, rel := range rels {
		p, ok := safepath.Join(s.filesRoot(slug), rel)
		if !ok {
			return fmt.Errorf("%s climbs out of this app's files", rel)
		}
		real, err := resolveHostPath(p)
		if err != nil {
			return fmt.Errorf("%s: %v", rel, err)
		}
		if real != root && !strings.HasPrefix(real, root+string(os.PathSeparator)) {
			return fmt.Errorf("%s in this app's files links outside them, so it is not mounted", rel)
		}
	}
	return nil
}

// checkStackBinds is checkFilesBinds over every source the stack mounts from the app's files, and it refuses
// one inside another a service mounts writable: Docker follows a link swapped in there on every start.
func (s *Service) checkStackBinds(slug, composeYaml string, rels []string) error {
	root := s.filesRoot(slug)
	reads, writable, builds, err := filesMounts(composeYaml, root)
	if err != nil {
		return err
	}
	if msg := swappableUse(reads, writable, root); msg != "" {
		return errors.New(msg)
	}
	for _, b := range builds {
		if bad := specialOnPath(root, b.path); bad != "" {
			return fmt.Errorf("%s (%s) goes through %s, a link or a special file in this app's files that one of "+
				"its containers could have put there, so it is not built", b.what, dotRel(root, b.path), dotRel(root, bad))
		}
	}
	all := slices.Clone(rels)
	for _, u := range reads {
		if r, _ := filepath.Rel(root, u.path); r != "." {
			all = append(all, r)
		}
	}
	return s.checkFilesBinds(slug, all)
}

// checkStoredBinds is checkStackBinds on the stack file a start or a restart mounts again.
func (s *Service) checkStoredBinds(slug string) error {
	stack, err := os.ReadFile(s.stackPath(slug))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return s.checkStackBinds(slug, string(stack), nil)
}

type composeFileRef struct {
	File string `yaml:"file"`
}

// specialOnPath is the first part of p below root that is neither a folder nor a regular file, "" when none is.
func specialOnPath(root, p string) string {
	rel, err := filepath.Rel(root, p)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") {
		return ""
	}
	cur := root
	for _, part := range strings.Split(rel, string(os.PathSeparator)) {
		cur = filepath.Join(cur, part)
		fi, err := os.Lstat(cur)
		if err != nil {
			return ""
		}
		if !fi.IsDir() && !fi.Mode().IsRegular() {
			return cur
		}
	}
	return ""
}

// dotRel names p as the stack writes it, relative to root.
func dotRel(root, p string) string {
	r, err := filepath.Rel(root, p)
	if err != nil || r == "." {
		return "./"
	}
	return "./" + filepath.ToSlash(r)
}

// filesMounts gathers what composeYaml mounts or reads from root, the app's files, and what its builds
// read there. A source with a variable is a host path, which needs its own grant and is left to it.
func filesMounts(composeYaml, root string) (reads, writable, builds []hostUse, err error) {
	var doc struct {
		Services map[string]struct {
			Volumes []any `yaml:"volumes"`
			EnvFile any   `yaml:"env_file"`
			Build   any   `yaml:"build"`
		} `yaml:"services"`
		Secrets map[string]composeFileRef `yaml:"secrets"`
		Configs map[string]composeFileRef `yaml:"configs"`
	}
	if err := yaml.Unmarshal([]byte(composeYaml), &doc); err != nil {
		return nil, nil, nil, fmt.Errorf("read the stack's mounts: %w", err)
	}
	// file: a bare relative name is a path, where in a volume it names a named volume.
	under := func(src string, file bool) (string, bool) {
		src = strings.TrimSpace(src)
		switch {
		case src == "" || strings.Contains(src, "$") || strings.HasPrefix(src, "~") || remoteRef(src):
			return "", false
		case src == "." || strings.HasPrefix(src, "./") || (file && !filepath.IsAbs(src)):
			src = filepath.Join(root, src)
		case !filepath.IsAbs(src):
			return "", false
		}
		p := filepath.Clean(src)
		return p, p == root || strings.HasPrefix(p, root+string(os.PathSeparator))
	}
	for _, name := range slices.Sorted(maps.Keys(doc.Services)) {
		svc := doc.Services[name]
		for _, v := range svc.Volumes {
			src, ro, ok := bindOf(v)
			if p, in := under(src, false); ok && in {
				reads = append(reads, hostUse{"service " + name + "'s volume", p})
				if !ro {
					writable = append(writable, hostUse{"service " + name, p})
				}
			}
		}
		for _, f := range envFilesOf(svc.EnvFile) {
			// The deploy writes .env itself, by a rename, right before compose reads it.
			if p, in := under(f, true); in && p != filepath.Join(root, ".env") {
				reads = append(reads, hostUse{"service " + name + "'s env_file", p})
			}
		}
		// A build inside a writable mount is common (build: . beside .:/app): only what is there now is judged.
		for _, b := range buildReadsOf(svc.Build) {
			if p, in := under(b.path, true); in {
				builds = append(builds, hostUse{"service " + name + "'s " + b.what, p})
			}
		}
	}
	for _, block := range []struct {
		kind string
		refs map[string]composeFileRef
	}{{"secret", doc.Secrets}, {"config", doc.Configs}} {
		for _, k := range slices.Sorted(maps.Keys(block.refs)) {
			if p, in := under(block.refs[k].File, true); in {
				reads = append(reads, hostUse{block.kind + " " + k, p})
			}
		}
	}
	return reads, writable, builds, nil
}

// remoteRef is a build context or file compose fetches rather than reads from disk.
func remoteRef(s string) bool { return strings.Contains(s, "://") || strings.HasPrefix(s, "git@") }

// envFilesOf reads env_file in each compose form: a path, a list of paths, a list of {path, required}.
func envFilesOf(v any) []string {
	list, ok := v.([]any)
	if !ok {
		list = []any{v}
	}
	var out []string
	for _, e := range list {
		switch e := e.(type) {
		case string:
			out = append(out, e)
		case map[string]any:
			if p, ok := e["path"].(string); ok {
				out = append(out, p)
			}
		}
	}
	return out
}

// buildReadsOf names what a service's build reads, as written: its context, its Dockerfile and each
// local additional context.
func buildReadsOf(v any) []hostUse {
	b, ok := v.(map[string]any)
	if s, isStr := v.(string); isStr {
		b, ok = map[string]any{"context": s}, true
	}
	if !ok {
		return nil
	}
	ctx, _ := b["context"].(string)
	if strings.TrimSpace(ctx) == "" {
		ctx = "."
	}
	out := []hostUse{{"build context", ctx}}
	if df, _ := b["dockerfile"].(string); !remoteRef(ctx) {
		df = orDefault(df, "Dockerfile")
		if !filepath.IsAbs(df) {
			df = filepath.Join(ctx, df)
		}
		out = append(out, hostUse{"Dockerfile", df})
	}
	add := func(name, src string) {
		if !strings.HasPrefix(src, "service:") {
			out = append(out, hostUse{"build context " + name, src})
		}
	}
	switch ac := b["additional_contexts"].(type) {
	case map[string]any:
		for _, k := range slices.Sorted(maps.Keys(ac)) {
			if s, ok := ac[k].(string); ok {
				add(k, s)
			}
		}
	case []any:
		for _, e := range ac {
			if s, ok := e.(string); ok {
				k, src, _ := strings.Cut(s, "=")
				add(k, src)
			}
		}
	}
	return out
}

// bindOf reads a service volume in either compose syntax; ok is false for a named, anonymous or tmpfs one.
// A type with a variable may turn out a bind, so it counts as one.
func bindOf(v any) (src string, ro, ok bool) {
	switch v := v.(type) {
	case string:
		parts := strings.Split(v, ":")
		if len(parts) < 2 {
			return "", false, false
		}
		if len(parts) > 2 {
			// compose applies them in order, so the last of ro and rw wins.
			for _, o := range strings.Split(parts[2], ",") {
				if o == "ro" || o == "rw" {
					ro = o == "ro"
				}
			}
		}
		return parts[0], ro, true
	case map[string]any:
		src, _ = v["source"].(string)
		kind, _ := v["type"].(string)
		return src, composeTrue(v["read_only"]), kind == "bind" || kind == "" || strings.Contains(kind, "$")
	}
	return "", false, false
}

// composeTrue reads a compose boolean written as a bool, a number or a string, as the panel does.
func composeTrue(v any) bool {
	switch v := v.(type) {
	case bool:
		return v
	case int:
		return v == 1
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "y", "yes", "true", "on", "1":
			return true
		}
	}
	return false
}

// composeHostPaths is the part of `docker compose config --format json` that names host paths.
type composeHostPaths struct {
	Services map[string]struct {
		Build *struct {
			Context            string            `json:"context"`
			Dockerfile         string            `json:"dockerfile"`
			AdditionalContexts map[string]string `json:"additional_contexts"`
		} `json:"build"`
		Volumes []struct {
			Type     string `json:"type"`
			Source   string `json:"source"`
			ReadOnly bool   `json:"read_only"`
		} `json:"volumes"`
	} `json:"services"`
	Secrets map[string]struct {
		File string `json:"file"`
	} `json:"secrets"`
	Configs map[string]struct {
		File string `json:"file"`
	} `json:"configs"`
}

// swappablePath names a host path compose or Docker opens that lies strictly inside a folder a
// service mounts writable: that container could swap it for a link to anywhere on the server,
// and Docker follows it on the next start. "" when there is none.
func swappablePath(m composeHostPaths, root string) string {
	type use = hostUse
	var reads []use
	var writable []use
	for _, name := range slices.Sorted(maps.Keys(m.Services)) {
		svc := m.Services[name]
		for _, v := range svc.Volumes {
			if v.Type == "bind" && filepath.IsAbs(v.Source) {
				reads = append(reads, use{"service " + name + "'s volume", v.Source})
				if !v.ReadOnly {
					writable = append(writable, use{"service " + name, v.Source})
				}
			}
		}
		if b := svc.Build; b != nil && filepath.IsAbs(b.Context) {
			reads = append(reads, use{"service " + name + "'s build context", b.Context})
			df := orDefault(b.Dockerfile, "Dockerfile")
			if !filepath.IsAbs(df) {
				df = filepath.Join(b.Context, df)
			}
			reads = append(reads, use{"service " + name + "'s Dockerfile folder", filepath.Dir(df)})
			for _, k := range slices.Sorted(maps.Keys(b.AdditionalContexts)) {
				if p := b.AdditionalContexts[k]; filepath.IsAbs(p) {
					reads = append(reads, use{"service " + name + "'s build context " + k, p})
				}
			}
		}
	}
	for _, k := range slices.Sorted(maps.Keys(m.Secrets)) {
		if p := m.Secrets[k].File; p != "" {
			reads = append(reads, use{"secret " + k, p})
		}
	}
	for _, k := range slices.Sorted(maps.Keys(m.Configs)) {
		if p := m.Configs[k].File; p != "" {
			reads = append(reads, use{"config " + k, p})
		}
	}
	return swappableUse(reads, writable, root)
}

// hostUse is a host path the stack reads (what names who), or one a service mounts writable.
type hostUse struct{ what, path string }

// swappableUse is swappablePath's rule over lists already gathered: a read strictly inside a writable path.
func swappableUse(reads, writable []hostUse, root string) string {
	rel := func(p string) string {
		r, err := filepath.Rel(root, p)
		switch {
		case err != nil || strings.HasPrefix(r, ".."):
			return p
		case r == ".":
			return "./"
		}
		return "./" + filepath.ToSlash(r)
	}
	for _, r := range reads {
		for _, w := range writable {
			if r.path != w.path && strings.HasPrefix(r.path, strings.TrimSuffix(w.path, "/")+"/") {
				return fmt.Sprintf("%s (%s) is inside %s, which %s mounts writable: a container could swap it for "+
					"a link to anywhere on the server. Mount %s read-only (:ro), or keep the two apart",
					r.what, rel(r.path), rel(w.path), w.what, rel(w.path))
			}
		}
	}
	return ""
}

// checkSourceStack refuses a source-built stack whose paths a service could swap (see swappablePath).
func checkSourceStack(ctx context.Context, req *pb.DeployRequest, base []string, root string) error {
	res, err := dockercli.RunEnv(ctx, 2*time.Minute, dockerConfigEnv(req), append(append([]string{}, base...), "config", "--format", "json")...)
	if err != nil || res.Code != 0 {
		return fmt.Errorf("docker compose config: %s", strings.TrimSpace(res.Stderr))
	}
	var m composeHostPaths
	if err := json.Unmarshal([]byte(res.Stdout), &m); err != nil {
		return fmt.Errorf("read the stack's compose config: %w", err)
	}
	if msg := swappablePath(m, root); msg != "" {
		return errors.New(msg)
	}
	return nil
}
