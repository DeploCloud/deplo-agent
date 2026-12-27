package server

import (
	"archive/tar"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"path"
	"strings"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// syftDoc is the part of syft's JSON the package list and the dependency graph come from.
type syftDoc struct {
	Artifacts []struct {
		ID, Name, Version, Type, Purl, FoundBy string
		Locations                              []struct {
			Path string `json:"path"`
		} `json:"locations"`
		// bun.lock entries carry their peers here; syft draws no edge for them.
		Metadata struct {
			PeerDependencies map[string]string `json:"peerDependencies"`
		} `json:"metadata"`
	} `json:"artifacts"`
	Relationships []struct {
		Parent, Child, Type string
	} `json:"artifactRelationships"`
	Distro struct {
		ID        string `json:"id"`
		VersionID string `json:"versionID"`
	} `json:"distro"`
	Descriptor struct {
		Version string `json:"version"`
	} `json:"descriptor"`
}

const (
	lockCataloger      = "javascript-lock-cataloger"
	installedCataloger = "javascript-package-cataloger"
)

// depMark is what the manifest and the lockfile say about one installed package.
type depMark struct {
	buildOnly bool
	via       []string
	direct    bool
}

// appManifest is the app's own package.json: the roots of what runs and of what only builds.
type appManifest struct {
	Dependencies         map[string]string `json:"dependencies"`
	OptionalDependencies map[string]string `json:"optionalDependencies"`
	PeerDependencies     map[string]string `json:"peerDependencies"`
	DevDependencies      map[string]string `json:"devDependencies"`
	Workspaces           json.RawMessage   `json:"workspaces"`
}

// markDeps walks the lockfile graph from the app's dependencies. A package reached only from its
// devDependencies is build-only; a reached one carries the chain that pulls it in, and a top-level
// copy the manifest names is direct. Nothing is marked for workspaces, whose roots live elsewhere.
func markDeps(doc *syftDoc, workingDir string, manifest []byte) map[string]depMark {
	wd := strings.TrimSuffix(workingDir, "/")
	if wd == "" || len(manifest) == 0 {
		return nil
	}
	var m appManifest
	if json.Unmarshal(manifest, &m) != nil || len(m.Workspaces) > 0 && string(m.Workspaces) != "null" {
		return nil
	}
	under := func(locs []struct {
		Path string `json:"path"`
	}) bool {
		return len(locs) > 0 && strings.HasPrefix(locs[0].Path, wd+"/")
	}

	prodRoots := map[string]string{}
	for _, set := range []map[string]string{m.Dependencies, m.OptionalDependencies, m.PeerDependencies} {
		for k, v := range set {
			prodRoots[k] = v
		}
	}
	out := map[string]depMark{}
	for _, a := range doc.Artifacts {
		if _, ok := prodRoots[a.Name]; ok && a.FoundBy == installedCataloger && a.Type == "npm" &&
			len(a.Locations) > 0 && a.Locations[0].Path == wd+"/node_modules/"+a.Name+"/package.json" {
			out[a.ID] = depMark{direct: true}
		}
	}

	name := map[string]string{}
	byKey := map[string][]string{}
	byName := map[string][]string{}
	devless := false
	for _, a := range doc.Artifacts {
		if a.FoundBy != lockCataloger || !under(a.Locations) {
			continue
		}
		name[a.ID] = a.Name
		byKey[a.Name+"@"+a.Version] = append(byKey[a.Name+"@"+a.Version], a.ID)
		byName[a.Name] = append(byName[a.Name], a.ID)
		if b := path.Base(a.Locations[0].Path); b == "package-lock.json" || b == "bun.lock" {
			devless = true
		}
	}
	if len(name) == 0 {
		return out
	}
	// A dependency-of B: B needs A. A peer is needed just the same.
	deps := map[string][]string{}
	for _, r := range doc.Relationships {
		if r.Type == "dependency-of" && name[r.Parent] != "" && name[r.Child] != "" {
			deps[r.Child] = append(deps[r.Child], r.Parent)
		}
	}
	for _, a := range doc.Artifacts {
		if name[a.ID] == "" {
			continue
		}
		for peer := range a.Metadata.PeerDependencies {
			deps[a.ID] = append(deps[a.ID], byName[peer]...)
		}
	}
	walk := func(roots map[string]string) map[string]string {
		prev := map[string]string{}
		var queue []string
		for id, n := range name {
			if _, ok := roots[n]; ok {
				prev[id] = ""
				queue = append(queue, id)
			}
		}
		for len(queue) > 0 {
			id := queue[0]
			queue = queue[1:]
			for _, d := range deps[id] {
				if _, seen := prev[d]; !seen {
					prev[d] = id
					queue = append(queue, d)
				}
			}
		}
		return prev
	}
	prod, dev := walk(prodRoots), walk(m.DevDependencies)

	for _, a := range doc.Artifacts {
		if a.FoundBy != installedCataloger || a.Type != "npm" || !under(a.Locations) {
			continue
		}
		ids := byKey[a.Name+"@"+a.Version]
		reached, inDev := "", false
		for _, id := range ids {
			if _, ok := prod[id]; ok && reached == "" {
				reached = id
			}
			if _, ok := dev[id]; ok {
				inDev = true
			}
		}
		switch {
		case reached != "":
			var via []string
			for p := prod[reached]; p != ""; p = prod[p] {
				via = append(via, name[p])
			}
			out[a.ID] = depMark{via: via, direct: out[a.ID].direct}
		case out[a.ID].direct:
		case inDev || (devless && len(ids) == 0 && strings.HasSuffix(a.Locations[0].Path, "/node_modules/"+a.Name+"/package.json")):
			// npm's and bun's lockfiles reach syft without their dev packages: absent there means dev.
			// A copy bundled inside another package (next/dist/compiled/...) is not a dependency.
			out[a.ID] = depMark{buildOnly: true}
		}
	}
	return out
}

// readAppManifest copies <workingDir>/package.json out of an image without running it.
var readAppManifest = func(ctx context.Context, imageID, workingDir string) []byte {
	wd := strings.TrimSuffix(workingDir, "/")
	if wd == "" {
		return nil
	}
	res, err := dockercli.Run(ctx, time.Minute, "create", "--pull=never", imageID, "/deplo-never-runs")
	if err != nil || res.Code != 0 {
		return nil
	}
	ctr := strings.TrimSpace(res.Stdout)
	defer dockercli.Run(context.Background(), time.Minute, "rm", "-f", "-v", ctr)
	// Streamed: the image decides what sits at that path, so only the first entry's 1 MiB is ever held.
	pr, pw := io.Pipe()
	defer pr.Close()
	go func() {
		code, err := dockercli.PipeOut(ctx, time.Minute, pw, nil, "cp", ctr+":"+wd+"/package.json", "-")
		if err == nil && code != 0 {
			err = fmt.Errorf("docker cp exited %d", code)
		}
		_ = pw.CloseWithError(err)
	}()
	tr := tar.NewReader(pr)
	if h, err := tr.Next(); err != nil || h.Size > 1<<20 {
		return nil
	}
	b, err := io.ReadAll(tr)
	if err != nil {
		return nil
	}
	return b
}
