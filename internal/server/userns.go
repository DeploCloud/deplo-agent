package server

import (
	"context"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// Read once: Docker changes it only on a restart with a new daemon.json, which the installer follows with the agent's.
var userns struct {
	sync.Mutex
	read     bool
	uid, gid int
	remapped bool
}

// usernsRoot is the host uid and gid of a container's root when Docker remaps users; 0, 0 otherwise. Docker keeps
// a remapped daemon's data in <root>/<uid>.<gid>.
func usernsRoot(ctx context.Context) (uid, gid int, remapped bool) {
	u := &userns
	u.Lock()
	defer u.Unlock()
	if !u.read {
		res, err := dockercli.Run(ctx, 10*time.Second, "info", "--format", "{{json .SecurityOptions}}|{{.DockerRootDir}}")
		if err != nil || res.Code != 0 {
			return 0, 0, false // Docker may not be up yet: asked again next time
		}
		u.uid, u.gid, u.remapped = parseUsernsInfo(res.Stdout)
		u.read = true
	}
	return u.uid, u.gid, u.remapped
}

func parseUsernsInfo(out string) (uid, gid int, remapped bool) {
	opts, root, _ := strings.Cut(strings.TrimSpace(out), "|")
	if !strings.Contains(opts, "name=userns") {
		return 0, 0, false
	}
	u, g, ok := strings.Cut(filepath.Base(root), ".")
	uid, e1 := strconv.Atoi(u)
	gid, e2 := strconv.Atoi(g)
	if !ok || e1 != nil || e2 != nil {
		return 0, 0, false
	}
	return uid, gid, true
}

func usernsRemapped(ctx context.Context) bool {
	_, _, on := usernsRoot(ctx)
	return on
}

// hostUserns keeps a container in the host's user namespace when Docker remaps users: Docker refuses --privileged in
// a remapped one, and a host path keeps its real owners only to the host's root. Nothing otherwise.
func hostUserns(remapped bool) []string {
	if remapped {
		return []string{"--userns=host"}
	}
	return nil
}
