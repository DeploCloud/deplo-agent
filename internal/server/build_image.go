package server

import (
	"archive/tar"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
	"github.com/DeploCloud/deplo-agent/internal/safepath"
)

func (s *Service) buildImage(ctx context.Context, req *pb.DeployRequest, buildDir string, e *emitter) bool {
	switch req.GetBuildKind() {
	case pb.BuildKind_BUILD_KIND_DOCKERFILE:
		return s.buildDockerfile(ctx, req, req.GetDockerfile(), buildDir, e)
	case pb.BuildKind_BUILD_KIND_RAILPACK:
		return s.buildRailpack(ctx, req, buildDir, e)
	default:
		e.result(false, "unsupported build kind", "")
		return false
	}
}

func (s *Service) buildDockerfile(ctx context.Context, req *pb.DeployRequest, df *pb.DockerfileBuild, buildDir string, e *emitter) bool {
	labels := labelArgs(req)

	e.phase(pb.DeployPhase_DEPLOY_PHASE_BUILDING)

	if df.GetGenerated() {
		dfPath := filepath.Join(buildDir, "Dockerfile")
		if _, err := os.Stat(dfPath); err != nil {
			if err := writeBuildFile(dfPath, []byte(df.GetGeneratedDockerfile())); err != nil {
				e.result(false, "write generated Dockerfile: "+err.Error(), "")
				return false
			}
			e.log("info", "No Dockerfile found - using one generated from build settings")
		}
		envKeys := dockerfileBuildEnv(dfPath, req)
		args := appendBuildArgKeys(s.buildArgv(req), envKeys)
		args = append(args, imageOutputArgs(ctx, req)...)
		args = append(args, labels...)
		args = append(args, buildDir)
		return s.runBuild(ctx, req, args, envKV(req.GetEnv(), envKeys), e)
	}

	dockerfilePath, ok := safepath.Join(buildDir, orDefault(df.GetDockerfilePath(), "Dockerfile"))
	if !ok {
		e.result(false, "dockerfile path escapes the build context", "")
		return false
	}
	contextDir, ok := safepath.Join(buildDir, orDefault(df.GetContextPath(), "."))
	if !ok {
		e.result(false, "build context path escapes the build context", "")
		return false
	}
	if cd, err := safepath.Inside(buildDir, contextDir); err == nil {
		contextDir = cd
	}
	if li, lerr := os.Lstat(dockerfilePath); lerr == nil && li.Mode()&os.ModeSymlink != 0 {
		e.result(false, "the Dockerfile path must not be a symlink", "")
		return false
	}
	if dp, ierr := safepath.Inside(buildDir, dockerfilePath); ierr == nil {
		dockerfilePath = dp
	}
	// Inside answers a path that does not exist with buildDir itself.
	if fi, err := os.Stat(dockerfilePath); err != nil || fi.IsDir() {
		e.result(false, fmt.Sprintf("No Dockerfile at %q in the build context", df.GetDockerfilePath()), "")
		return false
	}

	args := s.buildArgv(req, "-f", dockerfilePath)
	if stage := strings.TrimSpace(df.GetTargetStage()); stage != "" {
		args = append(args, "--target", stage)
	}
	envKeys := dockerfileBuildEnv(dockerfilePath, req)
	args = appendBuildArgKeys(args, envKeys)
	args = append(args, imageOutputArgs(ctx, req)...)
	args = append(args, labels...)
	args = append(args, contextDir)
	return s.runBuild(ctx, req, args, envKV(req.GetEnv(), envKeys), e)
}

func dockerfileBuildEnv(dockerfilePath string, req *pb.DeployRequest) []string {
	body, err := os.ReadFile(dockerfilePath)
	if err != nil {
		return nil
	}
	return dockerfileEnvKeys(string(body), req.GetEnv())
}

func (s *Service) buildArgv(req *pb.DeployRequest, rest ...string) []string {
	args := []string{"build"}
	if req.GetNoBuildCache() {
		args = append(args, "--no-cache")
	}
	if req.GetPullBaseImages() {
		args = append(args, "--pull")
	}
	args = append(args, "--build-arg", "BUILDKIT_CACHE_MOUNT_NS="+s.cacheNamespace(req.GetSlug()))
	return append(args, rest...)
}

func (s *Service) runBuild(ctx context.Context, req *pb.DeployRequest, args []string, extraEnv []string, e *emitter) bool {
	if dockercli.ImageExportOptsSupported(ctx) {
		extraEnv = append([]string{"DOCKER_BUILDKIT=1"}, extraEnv...)
	}
	return s.streamBuild(ctx, req, args, extraEnv, e, "")
}

func (s *Service) materializeUploadFrom(src io.Reader, slug string) (string, func(), error) {
	dir, err := os.MkdirTemp(s.buildTmpDir, "deplo-build-"+slug+"-")
	if err != nil {
		return "", func() {}, err
	}
	cleanup := func() { _ = os.RemoveAll(dir) }

	tr := tar.NewReader(src)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			cleanup()
			return "", func() {}, fmt.Errorf("read tar: %w", err)
		}
		if hdr.Typeflag == tar.TypeSymlink || hdr.Typeflag == tar.TypeLink {
			cleanup()
			return "", func() {}, fmt.Errorf("archive contains a link entry (%s), which is not allowed", hdr.Name)
		}
		clean := filepath.Clean("/" + hdr.Name)
		target := filepath.Join(dir, clean)
		if target != dir && !strings.HasPrefix(target, dir+string(os.PathSeparator)) {
			cleanup()
			return "", func() {}, fmt.Errorf("archive entry %q escapes the build dir", hdr.Name)
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				cleanup()
				return "", func() {}, err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				cleanup()
				return "", func() {}, err
			}
			f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
			if err != nil {
				cleanup()
				return "", func() {}, err
			}
			// The upload's own permission bits, so a script stays executable; never setuid, setgid or sticky.
			_, err = io.Copy(f, tr)
			if err == nil {
				err = f.Chmod(os.FileMode(hdr.Mode) & 0o777)
			}
			if cerr := f.Close(); err == nil {
				err = cerr
			}
			if err != nil {
				cleanup()
				return "", func() {}, err
			}
		}
	}
	return dir, cleanup, nil
}
