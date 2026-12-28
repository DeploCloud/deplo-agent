package server

import (
	"cmp"
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
	"github.com/DeploCloud/deplo-agent/internal/hostinfo"
	"github.com/DeploCloud/deplo-agent/internal/hostmetrics"
	"github.com/DeploCloud/deplo-agent/internal/link"
)

// Capabilities this agent advertises in Hello.
var Capabilities = []string{
	"deploy.dockerfile",
	"deploy.image",
	"deploy.compose.single",
	"deploy.compose.multi",
	"deploy.railpack",
	"deploy.buildenv",
	"deploy.nocache",
	"deploy.force-recreate",
	"deploy.start-after-ready",
	"deploy.compose-args",
	"deploy.compose.projectdir",
	"build.skip_steps",
	"build.env-not-baked",
	"logs.timerange",
	"metrics",
	"container-stats",
	"metrics-stream",
	"metrics.netns",
	"self-update",
	"self-uninstall",
	"backup",
	"checkport",
	"http-probe",
	"cron",
	"cron.plain-shell",
	"cron.kill-tree",
	"cron.output-hardened",
	"volume-copy",
	"volume-copy-hardened",
	"volumes.adopt",
	"host-path-copy.file",
	"volume-copy.drop-report",
	"files-copy",
	"volume-usage",
	"backup-store",
	"backup-encrypt-s3",
	"backup-s3-args",
	"backup-s3-read",
	"backup-untrusted-config",
	"backup.volume-hold",
	"docker-cleanup",
	"cleanup.keep-per-slug",
	"cleanup.leftover-files",
	"cleanup.leftover-networks.reclaims",
	"deploy.network.build-only-skips",
	"deploy.network.tenant-only",
	"deploy.network.audit2",
	"restore.network-retarget",
	"deploy.network.headroom",
	"cleanup.leftover-networks",
	"cleanup.orphan-volumes",
	"cleanup.pulled-images",
	"cleanup.safe-prune",
	"deploy.network",
	"cert-renewal",
	"hostops",
	"deploy.build-only",
	"build.railpack-output-dir",
	"build.github-token",
	"build.memory-cap",
	"deploy.ready-check",
	"deploy.compose.source",
	"deploy.compose.prebuilt",
	"deploy.compose.checkout",
	"files.source",
	"build.auto-method",
	"image-copy",
	"deploy.registry-auth",
	"cleanup.images.by-repository",
	"volume-copy-6h",
	"copy.gzip-bestspeed",
	"copy.drain-eof",
	"teardown.preview-network",
	"teardown.missing-file-ok",
	"host-path-copy.stack-files",
	"control-plane.update",
	"control-plane.update.canary",
	// UpdateControlPlane builds and installs a commit (developer mode).
	"control-plane.update.commit",
	"stack.stop-services",
	"deploy.context_stream",
	"host.addresses",
	"git.commit",
	"git.submodules",
	"deploy.files-bind-check",
	"backup.db-owner-check",
	"backup.redis-aof",
	"image-inventory",
	"image-inventory.candidate",
	"image-inventory.deps",
	"image-inventory.direct",
	"deploy.pull-base",
	"deploy.reuse-image",
	"deploy.overlap",
	"deploy.overlap.stack",
	"deploy.replicas",
	"reroute.pull",
	"reroute.services",
	"address.prove",
	"agent-link",
	"screenshot",
	"health.restart",
	// The health check is this binary, mounted from the stack directory's .deplo-probe: no shell in the image (deplo#281).
	"deploy.probe",
	// ClaimServer: what another Deplo left on this machine is set aside, never loaded (ADR-0050).
	"panel.claim",
	// DeployResult.image_volumes: what a built image declares as volumes, read on the server that built it.
	"deploy.image-volumes",
	// WriteStoreFile's sealed stream: an artifact is kept only when a trailer names exactly what landed.
	"backup-store.sealed",
	// CancelDeploy: a stopped deploy never goes live.
	"deploy.cancel",
	// AddressUsers: who is on an address, read from Docker.
	"address.users",
}

// AgentVersion is the version this agent reports over Hello.
var AgentVersion = "dev"

const retainFinished = 10 * time.Minute

// Service is the gRPC Agent implementation.
type Service struct {
	pb.UnimplementedAgentServer

	stackDir      string
	buildTmpDir   string
	dataDir       string
	dataBase      string
	cacheSaltOnce sync.Once
	cacheSalt     []byte
	agentDir      string
	traefikApply  func(ctx context.Context, path string, restartOnly bool) error
	linkAddresses *link.Store
	port          *link.Port

	mu      sync.Mutex
	deploys map[string]*inflight
	jobs    map[string]*job
	work    atomic.Int64
	calls   atomic.Int64 // unary calls in flight, SelfUpdate its own among them: a stop waits on them, busy cannot
	// Held from the first SelfUpdate on: a second would keep the new binary as .previous.
	updating sync.Mutex

	certMgr    *CertManager
	pendingMu  sync.Mutex
	pendingKey ed25519.PrivateKey

	stackLocksMu sync.Mutex
	stackLocks   map[string]*stackLock

	inventoryMu sync.Mutex

	// dbBusy counts the backups running on a database's container; -1 is a restore, which runs alone.
	dbMu   sync.Mutex
	dbBusy map[string]int

	// answered is the first Hello of this run, which an update's guard waits for.
	answered sync.Once

	heldMu sync.Mutex
	// unpausedAtStart: this run unpaused what an earlier one held, so the proxy may lack those routes.
	unpausedAtStart bool
	held            map[string]bool
	// gate keeps a deploy and a backup's pause of the same App apart; see app_gate.go.
	gate appGate

	restartOnce sync.Once
	rw          *restartWatcher

	bwOnce sync.Once
	bw     *bandwidthState
	// Dedicated addresses, network egress, the container firewall and the server logs (DEP-282..287).
	addrOnce   sync.Once
	addrs      *addressState
	egressOnce sync.Once
	egress     *egressState
	fwOnce     sync.Once
	fw         *firewallState
	logsOnce   sync.Once
	logs       *serverLogs
	// builds holds one build at a time per team with a quota, and its builder's idle stop.
	builds teamBuilds
	// serverBuild is railpack's builder on a server whose Docker keeps the classic image store.
	serverBuild serverBuild
	running     runningStacks
}

type stackLock struct {
	sync.Mutex
	refs int
}

// lockStack serializes operations on one stack; a slug's entry lives only while someone holds or waits on it.
func (s *Service) lockStack(slug string) func() {
	s.stackLocksMu.Lock()
	if s.stackLocks == nil {
		s.stackLocks = map[string]*stackLock{}
	}
	l := s.stackLocks[slug]
	if l == nil {
		l = &stackLock{}
		s.stackLocks[slug] = l
	}
	l.refs++
	s.stackLocksMu.Unlock()

	l.Lock()
	return func() {
		l.Unlock()
		s.stackLocksMu.Lock()
		if l.refs--; l.refs == 0 {
			delete(s.stackLocks, slug)
		}
		s.stackLocksMu.Unlock()
	}
}

// DefaultBuildTmp is where builds unpack their source: on the data disk, since /tmp is memory on many hosts.
func DefaultBuildTmp(stackDir, dataBase string) string {
	return filepath.Join(cmp.Or(dataBase, filepath.Dir(stackDir)), "build-tmp")
}

// New builds the service.
func New(stackDir, buildTmpDir, dataDir, dataBase string) *Service {
	if dataBase == "" {
		dataBase = filepath.Dir(stackDir)
	}
	sweepTempSecrets()
	sweepInventoryDirs(buildTmpDir)
	sweepInventoryDirs(filepath.Join(dataBase, "inventory"))
	unpaused := sweepBackupHolds(filepath.Join(dataBase, "backup-holds"))
	removeBuildSwap(filepath.Join(dataBase, buildSwapName)) // a build the agent did not see to its end
	s := &Service{
		unpausedAtStart: unpaused,
		stackDir:        stackDir,
		buildTmpDir:     buildTmpDir,
		dataDir:         dataDir,
		dataBase:        dataBase,
		deploys:         map[string]*inflight{},
		jobs:            map[string]*job{},
		running:         newRunningStacks(dataBase),
	}
	// It goes on behind the start: an update that answers late is undone (AGT-08).
	s.sweepStandIns()
	return s
}

// Hello is the health + identity handshake and the mandatory deploy pre-flight (PLAN P5).
func (s *Service) Hello(ctx context.Context, req *pb.HelloRequest) (*pb.HelloResponse, error) {
	s.noteAnswered()
	// Every call the panel makes starts with a Hello, so its two questions to Docker are asked at once.
	proxy := make(chan bool, 1)
	go func() { proxy <- dockercli.TraefikRunning(ctx) }()
	version, available := dockercli.Server(ctx)
	disk, why := diskQuota()
	caps := append(slices.Clip(Capabilities), quotaCapabilities(ctx)...)
	return &pb.HelloResponse{
		ContractVersion:   pb.ContractVersion_CONTRACT_VERSION_V1,
		AgentVersion:      AgentVersion,
		DockerAvailable:   available,
		DockerVersion:     version,
		Capabilities:      append(caps, s.hostCapabilities(ctx, version)...),
		DiskQuota:         disk,
		DiskQuotaReason:   why,
		TraefikRunning:    <-proxy && available,
		HostArch:          runtime.GOARCH,
		PublicAddresses:   hostinfo.PublicAddresses(),
		OutgoingAddresses: hostinfo.OutgoingAddresses(),
		LinkAddresses:     s.savedLinkAddresses(),
		Listening:         s.port.Listening(),
	}, nil
}

// Metrics returns a host snapshot (replaces lib/infra/host.ts per server).
func (s *Service) Metrics(ctx context.Context, req *pb.MetricsRequest) (*pb.HostMetrics, error) {
	dataDir := req.GetDataDir()
	if dataDir == "" {
		dataDir = s.dataDir
	}
	m := hostmetrics.Collect(dataDir)
	return hostMetricsPB(m, dockercli.RunningContainers(ctx)), nil
}

func hostMetricsPB(m hostmetrics.Metrics, runningContainers int) *pb.HostMetrics {
	return &pb.HostMetrics{
		Cpu:               m.CPU,
		CpuCores:          int32(m.CPUCores),
		MemUsed:           m.MemUsed,
		MemTotal:          m.MemTotal,
		MemPct:            m.MemPct,
		DiskUsed:          m.DiskUsed,
		DiskTotal:         m.DiskTotal,
		DiskPct:           m.DiskPct,
		NetRx:             m.NetRx,
		NetTx:             m.NetTx,
		Load1:             m.Load1,
		Load5:             m.Load5,
		Load15:            m.Load15,
		UptimeSec:         m.UptimeSec,
		RunningContainers: int32(runningContainers),
		MemFree:           m.MemFree,
		MemCache:          m.MemCache,
	}
}

// Deploy runs a deployment and streams its events.
func (s *Service) Deploy(req *pb.DeployRequest, stream pb.Agent_DeployServer) error {
	id := req.GetDeployId()
	if id == "" {
		return status.Error(codes.InvalidArgument, "deploy_id is required")
	}

	s.mu.Lock()
	existing := s.deploys[id]
	if existing != nil {
		s.mu.Unlock()
		return existing.subscribe(stream.Context(), 0, stream.Send)
	}
	deployCtx, cancel := context.WithCancel(context.Background())
	f := newInflight(cancel)
	f.of(req)
	s.deploys[id] = f
	s.mu.Unlock()

	go s.driveDeploy(deployCtx, id, req, "", f)

	return f.subscribe(stream.Context(), 0, stream.Send)
}

// maxContextBytes caps a streamed build context on disk.
const maxContextBytes = 8 << 30

// DeployStream is Deploy with the upload's build context sent in chunks and spooled to a file,
// so a large archive never sits whole in memory.
func (s *Service) DeployStream(stream pb.Agent_DeployStreamServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	req := first.GetRequest()
	if req == nil {
		return status.Error(codes.InvalidArgument, "the first DeployStream frame must be the request")
	}
	id := req.GetDeployId()
	if id == "" {
		return status.Error(codes.InvalidArgument, "deploy_id is required")
	}
	s.mu.Lock()
	existing := s.deploys[id]
	s.mu.Unlock()
	if existing != nil {
		return existing.subscribe(stream.Context(), 0, stream.Send)
	}

	spool, err := s.spoolContext(stream)
	if err != nil {
		return err
	}

	s.mu.Lock()
	if existing := s.deploys[id]; existing != nil {
		s.mu.Unlock()
		_ = os.Remove(spool)
		return existing.subscribe(stream.Context(), 0, stream.Send)
	}
	deployCtx, cancel := context.WithCancel(context.Background())
	f := newInflight(cancel)
	f.of(req)
	s.deploys[id] = f
	s.mu.Unlock()

	go s.driveDeploy(deployCtx, id, req, spool, f)

	return f.subscribe(stream.Context(), 0, stream.Send)
}

func (s *Service) spoolContext(stream pb.Agent_DeployStreamServer) (string, error) {
	f, err := os.CreateTemp(s.buildTmpDir, "deplo-context-*.tar")
	if err != nil {
		return "", status.Errorf(codes.Internal, "spool build context: %v", err)
	}
	fail := func(err error) (string, error) {
		f.Close()
		_ = os.Remove(f.Name())
		return "", err
	}
	var n int64
	for {
		in, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fail(err)
		}
		chunk := in.GetContextChunk()
		if n += int64(len(chunk)); n > maxContextBytes {
			return fail(status.Errorf(codes.ResourceExhausted, "build context is larger than %d bytes", int64(maxContextBytes)))
		}
		if _, err := f.Write(chunk); err != nil {
			return fail(status.Errorf(codes.Internal, "spool build context: %v", err))
		}
	}
	if err := f.Close(); err != nil {
		return fail(status.Errorf(codes.Internal, "spool build context: %v", err))
	}
	return f.Name(), nil
}

// ReattachDeploy reconnects to an in-flight or recently-finished deploy and replays events past from_seq, then follows it live to completion (D5).
func (s *Service) ReattachDeploy(req *pb.ReattachRequest, stream pb.Agent_ReattachDeployServer) error {
	id := req.GetDeployId()
	s.mu.Lock()
	f := s.deploys[id]
	s.mu.Unlock()
	if f == nil {
		return status.Errorf(codes.NotFound, "no record of deploy %q", id)
	}
	return f.subscribe(stream.Context(), req.GetFromSeq(), stream.Send)
}

// CancelDeploy stops a deploy that has not started going live; one that has finishes, so no stack is left half switched.
func (s *Service) CancelDeploy(ctx context.Context, req *pb.CancelDeployRequest) (*pb.CancelDeployResponse, error) {
	s.mu.Lock()
	f := s.deploys[req.GetDeployId()]
	s.mu.Unlock()
	if f == nil {
		return &pb.CancelDeployResponse{}, nil
	}
	f.mu.Lock()
	done := f.done
	f.mu.Unlock()
	if !done {
		f.cancel()
	}
	return &pb.CancelDeployResponse{Found: !done}, nil
}

// deployCanceled is the result of a deploy CancelDeploy stopped before it went live.
const deployCanceled = "The deploy was canceled before it went live"

func (s *Service) driveDeploy(ctx context.Context, id string, req *pb.DeployRequest, contextFile string, f *inflight) {
	defer s.working()()
	defer f.cancel()
	if contextFile != "" {
		defer os.Remove(contextFile)
	}
	e := &emitter{}
	e.send = func(ev *pb.DeployEvent) error {
		// A step the cancel killed fails with its own error; the deploy's result says why it stopped.
		if r := ev.GetResult(); r != nil && !r.GetReady() && !e.live.Load() && ctx.Err() != nil {
			r.Error = deployCanceled
		}
		f.append(ev)
		return nil
	}
	func() {
		defer func() {
			if r := recover(); r != nil {
				e.result(false, fmt.Sprintf("deploy panicked: %v", r), "")
			}
		}()
		s.runDeployFrom(ctx, req, contextFile, e)
	}()
	s.trimFinished()
	time.AfterFunc(retainFinished, func() {
		s.mu.Lock()
		if s.deploys[id] == f {
			delete(s.deploys, id)
		}
		s.mu.Unlock()
	})
}

// Inspect reports a container's existence + running state for live status.
func (s *Service) Inspect(ctx context.Context, req *pb.InspectRequest) (*pb.InspectResponse, error) {
	if err := validateSlug(req.GetSlug()); err != nil {
		return nil, err
	}
	name := "deplo-" + req.GetSlug()
	exists, state := dockercli.State(ctx, name)
	return &pb.InspectResponse{
		Exists:  exists,
		Running: state == "running",
		State:   state,
	}, nil
}

// CheckPort reports whether a host TCP port is free to publish.
func (s *Service) CheckPort(ctx context.Context, req *pb.CheckPortRequest) (*pb.CheckPortResponse, error) {
	port := req.GetPort()
	if port < 1 || port > 65535 {
		return &pb.CheckPortResponse{
			Available: false,
			Reason:    fmt.Sprintf("port %d is out of range (1-65535)", port),
		}, nil
	}
	host := "0.0.0.0"
	if a := req.GetAddress(); a != "" {
		ip, err := netip.ParseAddr(a)
		if err != nil || ip.Zone() != "" {
			return &pb.CheckPortResponse{Reason: fmt.Sprintf("%q is not an address", a)}, nil
		}
		if _, ok := hostAddrs()[ip.Unmap()]; !ok {
			return &pb.CheckPortResponse{Reason: fmt.Sprintf("%s is not an address of this server", ip)}, nil
		}
		host = ip.Unmap().String()
	}
	ln, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(int(port))))
	if err != nil {
		return &pb.CheckPortResponse{
			Available: false,
			Reason:    fmt.Sprintf("port %d is already in use on the host", port),
		}, nil
	}
	_ = ln.Close()
	return &pb.CheckPortResponse{Available: true}, nil
}

func (s *Service) stackPath(slug string) string {
	return filepath.Join(s.stackDir, slug+".yml")
}

func (s *Service) legacyEnvPath(slug string) string {
	return filepath.Join(s.stackDir, slug+".env")
}

func (s *Service) composeCtl(slug string, verb ...string) []string {
	args := []string{"compose", "-p", "deplo-" + slug, "-f", s.stackPath(slug)}
	if dir := s.filesRoot(slug); isFile(filepath.Join(dir, ".env")) {
		args = append(args, "--project-directory", dir, "--env-file", filepath.Join(dir, ".env"))
	} else if legacy := s.legacyEnvPath(slug); isFile(legacy) {
		args = append(args, "--env-file", legacy)
	}
	return append(args, verb...)
}

func isFile(path string) bool {
	st, err := os.Stat(path)
	return err == nil && !st.IsDir()
}

func stackFailure(res dockercli.Result, err error, fb dockercli.Result, fbErr error) string {
	for _, msg := range []string{errText(err), strings.TrimSpace(res.Stderr), errText(fbErr), strings.TrimSpace(fb.Stderr)} {
		if msg != "" {
			return msg
		}
	}
	return "the stack could not be stopped or started and docker said nothing"
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
