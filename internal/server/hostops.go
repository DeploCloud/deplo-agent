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
	"slices"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
	"github.com/DeploCloud/deplo-agent/internal/hostinfo"
)

const traefikContainer = "deplo-traefik"

func ensureTenantNetwork(ctx context.Context, network string) error {
	if network == "" {
		return fmt.Errorf("no network was sent for this stack")
	}
	if !dockercli.IsTenantNetwork(network) {
		return fmt.Errorf("%q is not a tenant network", network)
	}
	if err := dockercli.EnsureNetwork(ctx, network); err != nil {
		return err
	}
	if exists, _ := dockercli.State(ctx, traefikContainer); !exists {
		return nil
	}
	return dockercli.ConnectNetwork(ctx, network, traefikContainer)
}

func ensureTenantNetworkWarned(ctx context.Context, network string) (string, error) {
	if err := ensureTenantNetwork(ctx, network); err != nil {
		return "", err
	}
	names, ok := dockercli.ListNetworks(ctx)
	if !ok {
		return "", nil
	}
	reconnectTraefikToTenantNetworks(ctx, dockercli.TenantNetworksOf(names))
	return dockercli.NetworkHeadroomFor(ctx, len(names)), nil
}

func reconnectTraefikToTenantNetworks(ctx context.Context, tenant []string) {
	on, exists := dockercli.ContainerNetworks(ctx, traefikContainer)
	if !exists {
		return
	}
	for _, n := range missingNetworks(on, tenant) {
		_ = dockercli.ConnectNetwork(ctx, n, traefikContainer)
	}
}

func missingNetworks(on map[string]bool, want []string) []string {
	var out []string
	for _, n := range want {
		if !on[n] {
			out = append(out, n)
		}
	}
	return out
}

// SetAgentDir tells the service where the agent's own data lives (the installer's $AGENT_DATA, i.e.
func (s *Service) SetAgentDir(dir string) { s.agentDir = dir }

func (s *Service) traefikDir() string {
	if s.agentDir == "" {
		return ""
	}
	return filepath.Join(s.agentDir, "traefik")
}

func (s *Service) traefikCompose() string {
	dir := s.traefikDir()
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, "docker-compose.yml")
}

// HostInfo answers what this host IS - see the proto.
func (s *Service) HostInfo(ctx context.Context, req *pb.HostInfoRequest) (*pb.HostInfoResponse, error) {
	return s.hostInfo(ctx, req.GetDataDir(), req.GetControlPlaneHint()), nil
}

func (s *Service) hostInfo(ctx context.Context, dataDir, cpHint string) *pb.HostInfoResponse {
	if dataDir == "" {
		dataDir = s.dataDir
	}
	info := hostinfo.Collect(dataDir)

	dockerVersion, dockerRoot := "", ""
	if v, available := dockercli.Server(ctx); available {
		dockerVersion = v
		dockerRoot = dockerRootDir(ctx)
	}

	traefikYaml := ""
	if path := s.traefikCompose(); path != "" {
		if b, err := os.ReadFile(path); err == nil {
			traefikYaml = string(b)
		}
	}

	return &pb.HostInfoResponse{
		CpuModel:              info.CPUModel,
		CpuCores:              int32(info.CPUCores),
		CpuThreads:            int32(info.CPUThreads),
		MemTotalBytes:         info.MemTotalBytes,
		DiskTotalBytes:        info.DiskTotalBytes,
		DiskUsedBytes:         info.DiskUsedBytes,
		OsPretty:              info.OSPretty,
		Kernel:                info.Kernel,
		Arch:                  info.Arch,
		DockerVersion:         dockerVersion,
		DockerRootDir:         dockerRoot,
		UptimeSec:             info.UptimeSec,
		Timezone:              info.Timezone,
		TimeUnixMs:            info.TimeUnixMs,
		UtcOffsetMinutes:      info.UTCOffsetMinutes,
		TraefikComposeYaml:    traefikYaml,
		ControlPlaneContainer: resolveContainer(ctx, cpHint),
	}
}

func dockerRootDir(ctx context.Context) string {
	res, err := dockercli.Run(ctx, 10*time.Second, "info", "-f", "{{.DockerRootDir}}")
	if err != nil || res.Code != 0 {
		return ""
	}
	return strings.TrimSpace(res.Stdout)
}

func resolveContainer(ctx context.Context, hint string) string {
	hint = strings.TrimSpace(hint)
	if hint == "" {
		return ""
	}
	res, err := dockercli.Run(ctx, 10*time.Second, "inspect", "-f", "{{.Id}}\t{{.State.Running}}", hint)
	if err != nil || res.Code != 0 {
		return ""
	}
	id, running, ok := strings.Cut(strings.TrimSpace(res.Stdout), "\t")
	if !ok || strings.TrimSpace(running) != "true" {
		return ""
	}
	return id
}

// SetTimezone moves the host clock.
func (s *Service) SetTimezone(ctx context.Context, req *pb.SetTimezoneRequest) (*pb.HostInfoResponse, error) {
	tz := strings.TrimSpace(req.GetTimezone())
	if !hostinfo.KnownTimezone(tz) {
		return nil, status.Errorf(codes.InvalidArgument,
			"%q is not a timezone this host knows about", tz)
	}
	if err := hostinfo.SetTimezone(ctx, tz); err != nil {
		return nil, status.Errorf(codes.Internal, "could not set the timezone: %v", err)
	}
	return s.hostInfo(ctx, req.GetDataDir(), req.GetControlPlaneHint()), nil
}

// TraefikConfig restarts, or rewrites and restarts, this host's deplo-traefik stack.
func (s *Service) TraefikConfig(ctx context.Context, req *pb.TraefikConfigRequest) (*pb.TraefikConfigResponse, error) {
	path := s.traefikCompose()
	if path == "" {
		return &pb.TraefikConfigResponse{
			Ok:    false,
			Error: "this agent has no data directory configured, so it does not manage a Traefik stack",
		}, nil
	}
	if _, err := os.Stat(path); err != nil {
		return &pb.TraefikConfigResponse{
			Ok: false,
			Error: "Deplo did not install Traefik on this host, so it cannot manage it here. " +
				"This server is either behind your own reverse proxy or has no proxy at all.",
		}, nil
	}

	if !req.GetRestartOnly() {
		yaml := req.GetComposeYaml()
		if strings.TrimSpace(yaml) == "" {
			return &pb.TraefikConfigResponse{Ok: false, Error: "no Traefik configuration was sent"}, nil
		}
		if msg := s.dropsPassedDomains(path, yaml); msg != "" {
			fmt.Fprintf(os.Stderr, "deplo-agent: a proxy configuration was refused: %s\n", msg)
			return &pb.TraefikConfigResponse{Ok: false, Error: msg, ComposeYaml: readFileOrEmpty(path)}, nil
		}
		if err := os.Rename(path, path+".bak"); err != nil {
			return &pb.TraefikConfigResponse{
				Ok:    false,
				Error: fmt.Sprintf("could not back up the current Traefik config: %v", err),
			}, nil
		}
		if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
			_ = os.Rename(path+".bak", path)
			return &pb.TraefikConfigResponse{
				Ok:    false,
				Error: fmt.Sprintf("could not write the Traefik config: %v", err),
			}, nil
		}
		_ = os.Chmod(path, 0o600)
		_ = os.Chmod(path+".bak", 0o600)
	}

	if _, err := s.startProxy(ctx, path, req.GetRestartOnly()); err != nil {
		if !req.GetRestartOnly() {
			if rerr := os.Rename(path+".bak", path); rerr == nil {
				// Like any start: under the start lock, with the store merged.
				fmt.Fprintf(os.Stderr, "deplo-agent: the proxy did not start with its new configuration (%v): the previous one is back\n", err)
				if _, rerr := s.startProxy(ctx, path, false); rerr != nil {
					fmt.Fprintf(os.Stderr, "deplo-agent: the previous proxy configuration did not start either: %v\n", rerr)
				}
			}
			return &pb.TraefikConfigResponse{
				Ok:          false,
				Error:       fmt.Sprintf("%v - the previous Traefik config was restored", err),
				ComposeYaml: readFileOrEmpty(path),
			}, nil
		}
		return &pb.TraefikConfigResponse{Ok: false, Error: err.Error(), ComposeYaml: readFileOrEmpty(path)}, nil
	}

	return &pb.TraefikConfigResponse{Ok: true, ComposeYaml: readFileOrEmpty(path)}, nil
}

func (s *Service) applyTraefik(ctx context.Context, path string, restartOnly bool) error {
	defer s.proxyBack()
	if s.traefikApply != nil {
		return s.traefikApply(ctx, path, restartOnly)
	}
	return s.bringUpTraefik(ctx, path, restartOnly)
}

func (s *Service) bringUpTraefik(ctx context.Context, path string, restartOnly bool) error {
	s.proxyGoingDown()
	if restartOnly {
		res, err := dockercli.Run(ctx, 90*time.Second, "restart", traefikContainer)
		if err != nil {
			return fmt.Errorf("could not restart Traefik: %v", err)
		}
		if res.Code != 0 {
			return fmt.Errorf("could not restart Traefik: %s", firstLine(res.Stderr))
		}
		s.newProxyWeight(ctx)
		s.challenge().rebind()
		s.newProxyRoutes(ctx)
		return nil
	}
	// A proxy that mounts the routes file of its answers (ADR-0048) finds one: docker would make a missing one a
	// directory. One that does not is left without it.
	if p := filepath.Join(filepath.Dir(path), answerRoutesFile); mountsAnswerRoutes(path) && !regularFile(p) {
		_ = os.WriteFile(p, []byte("{}\n"), 0o600)
	}
	// So does one whose certificate checks go through this agent (ADR-0049): its secret exists before it starts.
	if raw, err := os.ReadFile(path); err == nil && strings.Contains(string(raw), challengeSecretFile) {
		if err := ensureChallengeSecret(filepath.Join(filepath.Dir(path), challengeSecretFile)); err != nil {
			return fmt.Errorf("could not make the proxy's certificate check secret: %v", err)
		}
	}
	// The agent holds new visitors meanwhile, so the old proxy drains only what it carries: 1 s (c39: 3 s, c41: 1).
	// Only the proxy is recreated: the standby answering meanwhile reads its routes through the socket proxy (c43).
	for _, args := range traefikUpArgs(path, proxyService(ctx)) {
		res, err := dockercli.Run(ctx, 180*time.Second, args...)
		if err != nil {
			return fmt.Errorf("could not apply the Traefik configuration: %v", err)
		}
		if res.Code != 0 {
			return fmt.Errorf("could not apply the Traefik configuration: %s", firstLine(res.Stderr))
		}
		s.newProxyWeight(ctx)
	}
	for _, n := range dockercli.DeploNetworks(ctx) {
		if err := dockercli.ConnectNetwork(ctx, n, traefikContainer); err != nil {
			return fmt.Errorf("could not reconnect Traefik to %s: %v", n, err)
		}
	}
	s.challenge().rebind()
	s.newProxyRoutes(ctx)
	return nil
}

// traefikUpArgs recreates the proxy's own service, then brings up what else the file holds as compose sees fit;
// with no service known, everything is recreated at once.
func traefikUpArgs(path, service string) [][]string {
	up := []string{"compose", "-f", path, "up", "-d"}
	if service == "" {
		return [][]string{append(up, "--force-recreate", "--remove-orphans", "--timeout", "1")}
	}
	return [][]string{
		append(slices.Clone(up), "--force-recreate", "--no-deps", "--timeout", "1", service),
		append(slices.Clone(up), "--remove-orphans", "--timeout", "1"),
	}
}

// proxyService is the compose service the running proxy is, empty when none runs.
func proxyService(ctx context.Context) string {
	res, err := dockercli.Run(ctx, 10*time.Second, "inspect", "--format", `{{index .Config.Labels "com.docker.compose.service"}}`, traefikContainer)
	if err != nil || res.Code != 0 {
		return ""
	}
	if s := strings.TrimSpace(res.Stdout); fwdService.MatchString(s) {
		return s
	}
	return ""
}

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

func readFileOrEmpty(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return string(b)
}

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

func stackPreviewNetworks(ctx context.Context, slug string) []string {
	res, err := dockercli.Run(ctx, 15*time.Second, "ps", "-a",
		"--filter", "label=com.docker.compose.project=deplo-"+slug,
		"--format", "{{.Networks}}")
	if err != nil || res.Code != 0 {
		return nil
	}
	return previewNetworksIn(res.Stdout)
}

func previewNetworksIn(psOut string) []string {
	seen := map[string]bool{}
	var out []string
	for _, n := range strings.FieldsFunc(psOut, func(r rune) bool { return r == ',' || r == '\n' || r == ' ' }) {
		if strings.HasPrefix(n, "deplo-preview-") && !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	return out
}

func removePreviewNetworks(ctx context.Context, names []string) {
	for _, n := range names {
		if !strings.HasPrefix(n, "deplo-preview-") {
			continue
		}
		_, _ = dockercli.Run(ctx, 20*time.Second, "network", "disconnect", "-f", n, traefikContainer)
		_, _ = dockercli.Run(ctx, 20*time.Second, "network", "rm", n)
	}
}

var installerBase = "https://raw.githubusercontent.com/DeploCloud/deplo/"

// installerURL is the installer as tagged with the requested release; main only when none is named.
func installerURL(version string) string {
	ref := "main"
	if version != "" {
		ref = "v" + version
	}
	return installerAt(ref)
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

func regularFile(path string) bool {
	st, err := os.Stat(path)
	return err == nil && st.Mode().IsRegular()
}

// mountsAnswerRoutes says whether the proxy's stack file names the routes file of its answers.
func mountsAnswerRoutes(compose string) bool {
	raw, err := os.ReadFile(compose)
	return err == nil && namesAnswerRoutes(string(raw))
}

func namesAnswerRoutes(yaml string) bool { return strings.Contains(yaml, "./"+answerRoutesFile+":") }

// dropsPassedDomains says why yaml may not replace the proxy's file: it takes away the routes of the domains this
// member passes on (c51: a new member's proxy answered 404 to every App for 54 s). Empty when it may.
func (s *Service) dropsPassedDomains(path, yaml string) string {
	if namesAnswerRoutes(yaml) || !mountsAnswerRoutes(path) {
		return ""
	}
	m := s.clusterMember()
	m.mu.Lock()
	member := m.st.Member
	m.mu.Unlock()
	n := 0
	for _, a := range s.forwarders().state().Answers {
		if a.Routes != nil {
			n += len(a.Routes.hosts())
		}
	}
	if !member || n == 0 {
		return ""
	}
	return fmt.Sprintf("this server passes on %d domains of its cluster, and this proxy configuration has no route for them: it would answer 404 to every one, so the current one stays", n)
}
