package server

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
)

var inotifyInstances = "/proc/sys/fs/inotify/max_user_instances"

const (
	inotifyWanted = 8192
	inotifyConf   = "60-deplo-inotify.conf"
)

// RaiseInotifyLimit gives root more than the kernel's 128 inotify instances: containerd holds one per running
// container, and once they are gone Traefik cannot watch its files and serves no route at all.
func RaiseInotifyLimit() {
	raw, ok := readFileTrimmed(inotifyInstances)
	n, err := strconv.Atoi(raw)
	if !ok || err != nil || n >= inotifyWanted {
		return
	}
	if err := os.WriteFile(inotifyInstances, []byte(strconv.Itoa(inotifyWanted)), 0o644); err != nil {
		log.Printf("deplo-agent: raise the inotify limit from %d: %v", n, err)
		return
	}
	// For the next boot, where the proxy starts before this agent.
	line := fmt.Sprintf("fs.inotify.max_user_instances = %d\n", inotifyWanted)
	if err := os.WriteFile(filepath.Join(sysctlDir, inotifyConf), []byte(line), 0o644); err != nil {
		log.Printf("deplo-agent: keep the inotify limit for the next boot: %v", err)
	}
	log.Printf("deplo-agent: inotify limit raised from %d to %d", n, inotifyWanted)
}
