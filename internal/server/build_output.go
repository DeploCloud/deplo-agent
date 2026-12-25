package server

import (
	"context"
	"strings"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

const buildCompressionOpts = "compression=zstd,compression-level=1"

func imageOutputArgs(ctx context.Context, req *pb.DeployRequest) []string {
	if req.GetTeamQuota() != nil {
		// The team's builder keeps its own store: the image is loaded into Docker's.
		return []string{"-t", req.GetImageRef(), "--load"}
	}
	return imageOutputArgsFor(req.GetImageRef(), dockercli.ImageExportOptsSupported(ctx))
}

func imageOutputArgsFor(imageRef string, fastExport bool) []string {
	if !fastExport || !safeImageRef(imageRef) {
		return []string{"-t", imageRef}
	}
	return []string{"--output", "type=image,name=" + imageRef + "," + buildCompressionOpts}
}

func safeImageRef(ref string) bool {
	if strings.TrimSpace(ref) == "" || ref != strings.TrimSpace(ref) {
		return false
	}
	return !strings.ContainsAny(ref, ",=\"' \t\r\n")
}
