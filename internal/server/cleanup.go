package server

import (
	"context"
	"errors"
	"log"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

const (
	cleanupTimeout             = 30 * time.Minute
	cleanupQueryTimeout        = 60 * time.Second
	cleanupBuilderPruneTimeout = 10 * time.Minute
	cleanupRemoveTimeout       = 30 * time.Second

	cleanupMaxItems = 200

	buildkitSentinel = "buildkitd.lock"

	appImageDeployGrace = time.Hour

	leftoverFilesGrace = time.Hour
)

var removeObject = func(ctx context.Context, args ...string) (dockercli.Result, error) {
	return dockercli.Run(ctx, cleanupTimeout, args...)
}

var dockerQuery = func(ctx context.Context, timeout time.Duration, args ...string) (dockercli.Result, error) {
	return dockercli.Run(ctx, timeout, args...)
}

var dockerAvailable = dockercli.Available

// queryStdout is what a docker query printed; an exit code other than 0 is an error, named after what.
func queryStdout(ctx context.Context, what string, args ...string) (string, error) {
	res, err := dockerQuery(ctx, cleanupQueryTimeout, args...)
	if err != nil {
		return "", err
	}
	if res.Code != 0 {
		return "", errors.New(dockerErr(what, res))
	}
	return res.Stdout, nil
}

type cleanupParams struct {
	dryRun           bool
	minAgeHours      int
	keepImagesPerApp int
	keepPerSlug      map[string]int
	dataDir          string
	stackDir         string
	buildTmpDir      string
	liveSlugs        map[string]bool
	liveNetworks     map[string]bool
	seenVolumes      map[string]bool
	cutoff           time.Time
	appImageCutoff   time.Time
	filesCutoff      time.Time
}

func (p cleanupParams) keepImagesFor(slug string) int {
	if n, ok := p.keepPerSlug[slug]; ok {
		return n
	}
	return p.keepImagesPerApp
}

// DockerCleanup reclaims Docker disk on this host within the allow-listed scopes (the RPC contract is in proto/agent.proto).
func (s *Service) DockerCleanup(ctx context.Context, req *pb.DockerCleanupRequest) (*pb.DockerCleanupResponse, error) {
	if !dockerAvailable(ctx) {
		return nil, status.Error(codes.Unavailable, "docker is not reachable on this host")
	}

	ctx, cancel := context.WithTimeout(ctx, cleanupTimeout)
	defer cancel()

	params := cleanupParams{
		dryRun:           req.GetDryRun(),
		minAgeHours:      max(int(req.GetMinAgeHours()), 0),
		keepImagesPerApp: max(int(req.GetKeepImagesPerApp()), 1),
		dataDir:          s.dataDir,
		stackDir:         s.stackDir,
		buildTmpDir:      s.buildTmpDir,
		seenVolumes:      make(map[string]bool),
	}
	if live := req.GetLiveSlugs(); len(live) > 0 {
		params.liveSlugs = make(map[string]bool, len(live))
		for _, slug := range append(live, s.leftSlugs()...) {
			params.liveSlugs[slug] = true
		}
	}
	if live := req.GetLiveNetworks(); len(live) > 0 {
		params.liveNetworks = make(map[string]bool, len(live))
		for _, n := range live {
			params.liveNetworks[n] = true
		}
	}
	if raw := req.GetKeepPerSlug(); len(raw) > 0 {
		params.keepPerSlug = make(map[string]int, len(raw))
		for slug, n := range raw {
			params.keepPerSlug[slug] = int(max(n, 1))
		}
	}
	if params.minAgeHours > 0 {
		params.cutoff = time.Now().Add(-time.Duration(params.minAgeHours) * time.Hour)
	}
	params.appImageCutoff = time.Now().Add(-appImageDeployGrace)
	params.filesCutoff = time.Now().Add(-leftoverFilesGrace)

	var idx *containerIndex
	var idxErr error
	var idxBuilt bool
	withIndex := func(scope pb.CleanupScope, clean func(context.Context, cleanupParams, *containerIndex) *pb.CleanupScopeResult) *pb.CleanupScopeResult {
		if !idxBuilt {
			idx, idxErr = buildContainerIndex(ctx)
			idxBuilt = true
		}
		if idxErr != nil {
			return skippedScope(scope, idxErr)
		}
		return clean(ctx, params, idx)
	}

	resp := &pb.DockerCleanupResponse{Ok: true}
	seen := map[pb.CleanupScope]bool{}
	for _, scope := range req.GetScopes() {
		if seen[scope] {
			continue
		}
		seen[scope] = true

		var r *pb.CleanupScopeResult
		switch scope {
		case pb.CleanupScope_CLEANUP_SCOPE_BUILD_CACHE:
			r = cleanBuildCache(ctx, params)
		case pb.CleanupScope_CLEANUP_SCOPE_DANGLING_IMAGES:
			r = withIndex(scope, cleanDanglingImages)
		case pb.CleanupScope_CLEANUP_SCOPE_ORPHAN_BUILDKIT_CACHE:
			r = withIndex(scope, cleanOrphanBuildkitCache)
		case pb.CleanupScope_CLEANUP_SCOPE_UNUSED_APP_IMAGES:
			r = withIndex(scope, cleanUnusedAppImages)
		case pb.CleanupScope_CLEANUP_SCOPE_LEFTOVER_APP_FILES:
			r = cleanLeftoverAppFiles(params)
		case pb.CleanupScope_CLEANUP_SCOPE_LEFTOVER_NETWORKS:
			r = cleanLeftoverNetworks(ctx, params)
		case pb.CleanupScope_CLEANUP_SCOPE_ORPHAN_VOLUMES:
			r = withIndex(scope, cleanOrphanVolumes)
		case pb.CleanupScope_CLEANUP_SCOPE_UNUSED_PULLED_IMAGES:
			r = withIndex(scope, cleanUnusedPulledImages)
		default:
			return nil, status.Errorf(codes.InvalidArgument,
				"unknown cleanup scope %q (this agent only implements the allow-listed scopes)", scope.String())
		}

		resp.Results = append(resp.Results, r)
		resp.ReclaimedBytes += r.GetReclaimedBytes()
		if message := r.GetError(); message != "" {
			resp.Ok = false
			if resp.Error != "" {
				resp.Error += "; "
			}
			resp.Error += strings.ToLower(strings.TrimPrefix(scope.String(), "CLEANUP_SCOPE_")) + ": " + message
		}
	}

	items := 0
	for _, r := range resp.GetResults() {
		items += int(r.GetItemsRemoved())
	}
	verb := "removed"
	if params.dryRun {
		verb = "would remove (dry run)"
	}
	log.Printf("deplo-agent: docker cleanup %s %d object(s) across %d scope(s), reclaiming %d bytes",
		verb, items, len(resp.GetResults()), resp.GetReclaimedBytes())
	return resp, nil
}

func skippedScope(scope pb.CleanupScope, err error) *pb.CleanupScopeResult {
	return &pb.CleanupScopeResult{
		Scope:   scope,
		Skipped: true,
		Error:   "skipped: " + err.Error(),
	}
}

type containerIndex struct {
	images  map[string]bool
	volumes map[string]bool
}

func buildContainerIndex(ctx context.Context) (*containerIndex, error) {
	out, err := queryStdout(ctx, "ps -aq", "ps", "-aq")
	if err != nil {
		return nil, err
	}

	idx := &containerIndex{images: map[string]bool{}, volumes: map[string]bool{}}
	ids := splitLines(out)
	if len(ids) == 0 {
		return idx, nil
	}

	args := append([]string{"inspect", "--format",
		`{{.Image}}|{{range .Mounts}}{{if eq .Type "volume"}}{{.Name}},{{end}}{{end}}`}, ids...)
	out, err = queryStdout(ctx, "inspect", args...)
	if err != nil {
		return nil, err
	}

	for _, line := range splitLines(out) {
		image, vols, _ := strings.Cut(line, "|")
		if image = strings.TrimSpace(image); image != "" {
			idx.images[image] = true
		}
		for _, v := range strings.Split(vols, ",") {
			if v = strings.TrimSpace(v); v != "" {
				idx.volumes[v] = true
			}
		}
	}
	return idx, nil
}
