package server

import (
	"errors"
	"os"
	"reflect"

	"go.yaml.in/yaml/v3"
)

// sidecarsOnly: the rewrite at newPath leaves the proxy itself as it was at oldPath, e.g. a tunnel
// connector added, so compose recreates only what changed and visitors are never turned away.
func sidecarsOnly(oldPath, newPath string) bool {
	was, errOld := proxyPart(oldPath)
	now, errNew := proxyPart(newPath)
	return errOld == nil && errNew == nil && reflect.DeepEqual(was, now)
}

// proxyPart is the stack with every service but the proxy left out.
func proxyPart(path string) (map[string]any, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var doc map[string]any
	if err := yaml.Unmarshal(b, &doc); err != nil {
		return nil, err
	}
	services, _ := doc["services"].(map[string]any)
	if services["traefik"] == nil {
		return nil, errors.New("the stack has no proxy service")
	}
	doc["services"] = services["traefik"]
	return doc, nil
}
