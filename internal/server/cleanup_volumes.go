package server

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

func cleanOrphanBuildkitCache(ctx context.Context, p cleanupParams, idx *containerIndex) *pb.CleanupScopeResult {
	return cleanDanglingVolumes(ctx, p, idx, pb.CleanupScope_CLEANUP_SCOPE_ORPHAN_BUILDKIT_CACHE,
		func(_, mountpoint string) bool {
			return isBuildkitCache(mountpoint)
		})
}

func isBuildkitCache(mountpoint string) bool {
	info, err := os.Lstat(filepath.Join(mountpoint, buildkitSentinel))
	return err == nil && info.Mode().IsRegular()
}

var anonymousVolume = regexp.MustCompile(`^[0-9a-f]{64}$`)

// A build cache is one by its sentinel, whatever its name; any other volume only when named deplo- and empty:
// an anonymous one has nothing on it that says whose data it holds.
func cleanOrphanVolumes(ctx context.Context, p cleanupParams, idx *containerIndex) *pb.CleanupScopeResult {
	return cleanDanglingVolumes(ctx, p, idx, pb.CleanupScope_CLEANUP_SCOPE_ORPHAN_VOLUMES,
		func(name, mountpoint string) bool {
			return isBuildkitCache(mountpoint) ||
				(strings.HasPrefix(name, deploVolumePrefix) && isEmptyDir(mountpoint))
		})
}

const deploVolumePrefix = "deplo-"

// isEmptyDir is the proof that removing a named volume loses nothing.
func isEmptyDir(path string) bool {
	entries, err := os.ReadDir(path)
	return err == nil && len(entries) == 0
}

func cleanDanglingVolumes(ctx context.Context, p cleanupParams, idx *containerIndex, scope pb.CleanupScope, proof func(name, mountpoint string) bool) *pb.CleanupScopeResult {
	r := &pb.CleanupScopeResult{Scope: scope}

	out, err := queryStdout(ctx, "volume ls", "volume", "ls", "--filter", "dangling=true", "--quiet")
	if err != nil {
		r.Error = err.Error()
		return r
	}

	var failures scopeFailures
	for _, name := range uniqueLines(out) {
		if idx.volumes[name] || p.seenVolumes[name] {
			continue
		}
		vres, err := dockerQuery(ctx, cleanupQueryTimeout,
			"volume", "inspect", "--format", "{{.Mountpoint}}|{{.CreatedAt}}", name)
		if err != nil || vres.Code != 0 {
			continue
		}
		mountpoint, created, _ := strings.Cut(strings.TrimSpace(vres.Stdout), "|")
		if mountpoint == "" {
			continue
		}
		if !proof(name, mountpoint) {
			continue
		}
		if !olderThan(created, p.cutoff) {
			continue
		}

		size := dirSize(mountpoint)
		if !p.dryRun && !failures.remove(ctx, name, "volume rm", name) {
			continue
		}
		if p.seenVolumes != nil {
			p.seenVolumes[name] = true
		}
		addItem(r, name, size)
	}

	r.Error = failures.summary()
	return r
}
