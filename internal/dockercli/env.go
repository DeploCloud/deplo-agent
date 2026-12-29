package dockercli

import (
	"os"
	"strings"
)

var envAllowedPrefixes = []string{"DOCKER_", "BUILDKIT_", "EXPERIMENTAL_BUILDKIT_", "COMPOSE_", "XDG_", "LC_", "SSL_CERT_"}

var envAllowedNames = map[string]bool{
	"PATH": true, "HOME": true, "USER": true, "LOGNAME": true, "LANG": true,
	"TMPDIR": true, "TZ": true, "TERM": true,
}

func envAllowed(key string) bool {
	if envAllowedNames[key] {
		return true
	}
	for _, p := range envAllowedPrefixes {
		if strings.HasPrefix(key, p) {
			return true
		}
	}
	return false
}

func scopedEnv(extra []string) []string {
	out := make([]string, 0, len(extra)+16)
	for _, kv := range os.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		if envAllowed(k) {
			out = append(out, kv)
		}
	}
	return append(out, extra...)
}
