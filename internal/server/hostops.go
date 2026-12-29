package server

import (
	"cmp"
	"context"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
	"github.com/DeploCloud/deplo-agent/internal/hostinfo"
)

// SetAgentDir tells the service where the agent's own data lives: the installer's $AGENT_DATA.
func (s *Service) SetAgentDir(dir string) { s.agentDir = dir }

// HostInfo answers what this host IS - see the proto.
func (s *Service) HostInfo(ctx context.Context, req *pb.HostInfoRequest) (*pb.HostInfoResponse, error) {
	return s.hostInfo(ctx, req.GetDataDir(), req.GetControlPlaneHint()), nil
}

func (s *Service) hostInfo(ctx context.Context, dataDir, cpHint string) *pb.HostInfoResponse {
	info := hostinfo.Collect(cmp.Or(dataDir, s.dataDir))

	dockerVersion, dockerRoot := "", ""
	if v, available := dockercli.Server(ctx); available {
		dockerVersion = v
		dockerRoot = dockerRootDir(ctx)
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
		TraefikComposeYaml:    readFileOrEmpty(s.traefikCompose()),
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

func firstLine(s string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(s), "\n")
	return line
}

// lastLine is where Compose says why it failed: its progress comes first.
func lastLine(s string) string {
	s = strings.TrimSpace(s)
	return strings.TrimSpace(s[strings.LastIndex(s, "\n")+1:])
}
