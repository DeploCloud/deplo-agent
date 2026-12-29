package server

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// RestartControlPlane bounces the container the Deplo panel runs in on this host.
func (s *Service) RestartControlPlane(ctx context.Context, req *pb.RestartControlPlaneRequest) (*pb.RestartControlPlaneResponse, error) {
	id := resolveContainer(ctx, req.GetControlPlaneHint())
	if id == "" {
		return &pb.RestartControlPlaneResponse{
			Ok: false,
			Error: "Deplo is not running as a container on this host that the agent can restart, " +
				"so it has to be restarted the way it was started.",
		}, nil
	}
	cmd := exec.Command("sh", "-c", fmt.Sprintf("sleep 2; docker restart %s", id))
	if err := cmd.Start(); err != nil {
		return &pb.RestartControlPlaneResponse{
			Ok:    false,
			Error: fmt.Sprintf("could not schedule the restart: %v", err),
		}, nil
	}
	go func() { _ = cmd.Wait() }()

	return &pb.RestartControlPlaneResponse{Ok: true, Container: id}, nil
}

var installerBase = "https://raw.githubusercontent.com/DeploCloud/deplo/"

// installerURL is the installer as tagged with the requested release.
func installerURL(version string) string {
	return installerAt("v" + version)
}

func installerAt(ref string) string {
	return installerBase + ref + "/install.sh"
}

const controlPlaneUpdateLog = "/var/log/deplo-update.log"

const controlPlaneUpdateUnit = "deplo-control-plane-update"

// A release, or a canary of one (0.3.0-canary.1). It reaches the installer as an env var, never a shell word.
var controlPlaneVersion = regexp.MustCompile(`^[0-9]{1,5}\.[0-9]{1,5}\.[0-9]{1,5}(-[0-9A-Za-z]{1,20}(\.[0-9A-Za-z]{1,20}){0,4})?$`)

// UpdateControlPlane re-runs the Deplo installer on this host.
func (s *Service) UpdateControlPlane(ctx context.Context, req *pb.UpdateControlPlaneRequest) (*pb.UpdateControlPlaneResponse, error) {
	version := strings.TrimSpace(req.GetVersion())
	if version != "" && !controlPlaneVersion.MatchString(version) {
		return nil, status.Errorf(codes.InvalidArgument, "%q is not a version", version)
	}
	if commit := strings.TrimSpace(req.GetCommit()); commit != "" {
		return s.updateControlPlaneFromCommit(ctx, req.GetControlPlaneHint(), version, commit)
	}
	// Without one the installer would come from main, which no release pinned and nothing checks.
	if version == "" {
		return &pb.UpdateControlPlaneResponse{Ok: false, Error: "No release was named for this update, so nothing " +
			"was installed: this server installs only a named release, or a commit in developer mode."}, nil
	}
	dir, failure := controlPlaneInstall(ctx, req.GetControlPlaneHint())
	if failure != "" {
		return &pb.UpdateControlPlaneResponse{Ok: false, Error: failure}, nil
	}
	script, err := installerScript(ctx, dir, installerURL(version))
	if err != nil {
		return &pb.UpdateControlPlaneResponse{Ok: false, Error: err.Error()}, nil
	}
	if err := startInstaller(script, dir, version, ""); err != nil {
		return &pb.UpdateControlPlaneResponse{Ok: false, Error: err.Error()}, nil
	}
	return &pb.UpdateControlPlaneResponse{Ok: true, LogPath: controlPlaneUpdateLog}, nil
}

// controlPlaneInstall is the directory Deplo was installed in, or why the agent cannot update it.
func controlPlaneInstall(ctx context.Context, hint string) (dir, failure string) {
	id := resolveContainer(ctx, hint)
	if id == "" {
		return "", "Deplo is not running as a container on this host that the agent can see, " +
			"so it has to be updated the way it was installed."
	}
	if dir = controlPlaneDir(ctx, id); dir == "" {
		return "", "The agent cannot find the directory Deplo was installed in on this host."
	}
	return dir, ""
}

func controlPlaneDir(ctx context.Context, id string) string {
	res, err := dockercli.Run(ctx, 10*time.Second, "inspect", "-f",
		`{{index .Config.Labels "com.docker.compose.project.working_dir"}}`, id)
	if err == nil && res.Code == 0 {
		if dir := strings.TrimSpace(res.Stdout); dir != "" && dir != "<no value>" {
			if _, err := os.Stat(filepath.Join(dir, ".env")); err == nil {
				return dir
			}
		}
	}
	if _, err := os.Stat("/opt/deplo/.env"); err == nil {
		return "/opt/deplo"
	}
	return ""
}

func installerScript(ctx context.Context, dir, src string) (string, error) {
	path := filepath.Join(dir, ".deplo-update.sh")
	body, err := fetchInstaller(ctx, src)
	if err != nil {
		local := filepath.Join(dir, "install.sh")
		if _, statErr := os.Stat(local); statErr == nil {
			return local, nil
		}
		return "", fmt.Errorf("could not download the Deplo installer: %v", err)
	}
	if err := writeNoFollow(path, body, 0o700); err != nil {
		return "", fmt.Errorf("could not write the installer to %s: %v", path, err)
	}
	return path, nil
}

// writeNoFollow writes a file that runs as root, refusing a symlink planted at its path.
func writeNoFollow(path string, body []byte, perm os.FileMode) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC|syscall.O_NOFOLLOW, perm)
	if err != nil {
		return err
	}
	if err := f.Chmod(perm); err != nil {
		f.Close()
		return err
	}
	if _, err := f.Write(body); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func fetchInstaller(ctx context.Context, src string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, src, nil)
	if err != nil {
		return nil, err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s answered %d", src, res.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if !bytes.HasPrefix(body, []byte("#!")) {
		return nil, fmt.Errorf("%s did not answer with a script", src)
	}
	return body, nil
}

// startInstaller runs the installer detached; image, when set, is one already on this host to install.
func startInstaller(script, dir, version, image string) error {
	log, err := os.OpenFile(controlPlaneUpdateLog, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("could not open %s: %v", controlPlaneUpdateLog, err)
	}
	defer log.Close()
	args := []string{script, "--yes", "--plain", "--quiet"}
	env := append(os.Environ(), "DEPLO_LOG_FILE="+controlPlaneUpdateLog)
	if version != "" {
		env = append(env, "DEPLO_VERSION="+version)
	}
	if image != "" {
		env = append(env, "DEPLO_IMAGE="+image)
	}
	if systemd, lookErr := exec.LookPath("systemd-run"); lookErr == nil {
		run := []string{
			"--collect", "--unit=" + controlPlaneUpdateUnit,
			"--property=StandardOutput=append:" + controlPlaneUpdateLog,
			"--property=StandardError=append:" + controlPlaneUpdateLog,
			"--setenv=DEPLO_LOG_FILE=" + controlPlaneUpdateLog,
		}
		if version != "" {
			run = append(run, "--setenv=DEPLO_VERSION="+version)
		}
		if image != "" {
			run = append(run, "--setenv=DEPLO_IMAGE="+image)
		}
		run = append(run, "--working-directory="+dir, "/bin/bash")
		cmd := exec.Command(systemd, append(run, args...)...)
		out, runErr := cmd.CombinedOutput()
		if runErr == nil {
			return nil
		}
		if strings.Contains(string(out), "already exists") {
			return fmt.Errorf("an update is already running on this host")
		}
		fmt.Fprintf(log, "[deplo] systemd-run failed (%v): %s\n", runErr, strings.TrimSpace(string(out)))
	}
	cmd := exec.Command("/bin/bash", args...)
	cmd.Dir = dir
	cmd.Env = env
	cmd.Stdout, cmd.Stderr = log, log
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("could not start the installer: %v", err)
	}
	go func() { _ = cmd.Wait() }()
	return nil
}
