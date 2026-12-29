package dockercli

import (
	"context"
	"strings"
	"sync"
	"time"
)

// Server asks the daemon once for both things Hello reports: its version, and whether it answered at all.
func Server(ctx context.Context) (version string, available bool) {
	res, err := Run(ctx, 5*time.Second, "version", "--format", "{{.Server.Version}}")
	if err != nil || res.Code != 0 {
		return "", false
	}
	return strings.TrimSpace(res.Stdout), true
}

// Available reports whether the Docker daemon is reachable.
func Available(ctx context.Context) bool {
	_, ok := Server(ctx)
	return ok
}

var (
	imageExportMu    sync.Mutex
	imageExportKnown bool
	imageExportOK    bool
)

// ClassicImageStore reports that the daemon answered and keeps its images outside containerd's store.
func ClassicImageStore(ctx context.Context) bool {
	res, err := Run(ctx, 15*time.Second, "info", "--format", "{{json .DriverStatus}}")
	return err == nil && res.Code == 0 && strings.TrimSpace(res.Stdout) != "" && !strings.Contains(res.Stdout, containerdStore)
}

const containerdStore = "io.containerd.snapshotter.v1"

// ImageExportOptsSupported reports whether `docker build --output type=image` works here: buildx on containerd's store.
func ImageExportOptsSupported(ctx context.Context) bool {
	imageExportMu.Lock()
	defer imageExportMu.Unlock()
	if imageExportKnown {
		return imageExportOK
	}
	res, err := Run(ctx, 15*time.Second, "info", "--format", "{{json .DriverStatus}}")
	if err != nil || res.Code != 0 {
		return false
	}
	if !strings.Contains(res.Stdout, containerdStore) {
		imageExportKnown, imageExportOK = true, false
		return false
	}
	bx, err := Run(ctx, 15*time.Second, "buildx", "version")
	if err != nil {
		return false
	}
	imageExportKnown, imageExportOK = true, bx.Code == 0
	return imageExportOK
}
