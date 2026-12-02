package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

const letsEncryptDirectory = "https://acme-v02.api.letsencrypt.org/directory"

// proxyStartMu keeps two starts of the proxy, and their store changes, from crossing.
var proxyStartMu sync.Mutex

// startProxy (re)starts the proxy as applyTraefik does, once what its store holds from another authority is set aside.
func (s *Service) startProxy(ctx context.Context, path string, restartOnly bool) error {
	proxyStartMu.Lock()
	defer proxyStartMu.Unlock()
	s.settleProxyAuthority(ctx, path)
	return s.applyTraefik(ctx, path, restartOnly)
}

// stopProxy stops this server's proxy; a var so tests can answer without Docker.
var stopProxy = func(ctx context.Context) error {
	res, err := dockercli.Run(ctx, 60*time.Second, "stop", "-t", "3", traefikContainer)
	if err != nil {
		return err
	}
	if res.Code != 0 {
		return fmt.Errorf("could not stop the proxy: %s", firstLine(res.Stderr))
	}
	return nil
}

// acmeEntry is one certificate of Traefik's ACME store, in the store's own form.
type acmeEntry struct {
	Domain struct {
		Main string   `json:"main"`
		SANs []string `json:"sans,omitempty"`
	} `json:"domain"`
	Certificate []byte `json:"certificate"`
	Key         []byte `json:"key"`
	Store       string `json:"Store"`
}

// acmeStore is the store file: per resolver its account and certificates, and anything else it holds kept as is.
type acmeStore struct {
	order     []string
	resolvers map[string]map[string]json.RawMessage
}

func readACMEStore(path string) (*acmeStore, error) {
	st := &acmeStore{resolvers: map[string]map[string]json.RawMessage{}}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) || (err == nil && len(strings.TrimSpace(string(raw))) == 0) {
		return st, nil
	}
	if err != nil {
		return nil, err
	}
	top := map[string]json.RawMessage{}
	if err := json.Unmarshal(raw, &top); err != nil {
		return nil, errors.New("the proxy's certificate store is unreadable")
	}
	for name, body := range top {
		r := map[string]json.RawMessage{}
		if string(body) != "null" && json.Unmarshal(body, &r) != nil {
			return nil, errors.New("the proxy's certificate store is unreadable")
		}
		st.order = append(st.order, name)
		st.resolvers[name] = r
	}
	slices.Sort(st.order)
	return st, nil
}

func (st *acmeStore) entries(resolver string) []acmeEntry {
	var out []acmeEntry
	if raw, ok := st.resolvers[resolver]["Certificates"]; ok {
		_ = json.Unmarshal(raw, &out)
	}
	return out
}

func (st *acmeStore) setEntries(resolver string, list []acmeEntry) {
	r := st.resolvers[resolver]
	if r == nil {
		r = map[string]json.RawMessage{}
		st.resolvers[resolver] = r
		st.order = append(st.order, resolver)
	}
	if list == nil {
		list = []acmeEntry{}
	}
	raw, _ := json.Marshal(list)
	r["Certificates"] = raw
}

// write replaces the store in one rename, readable by its owner only, as Traefik keeps it.
func (st *acmeStore) write(path string) error {
	top := map[string]map[string]json.RawMessage{}
	for _, name := range st.order {
		top[name] = st.resolvers[name]
	}
	raw, err := json.MarshalIndent(top, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".acme-*.json")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// proxyACME is where this server's proxy keeps its ACME store, which resolver Deplo's routers name; read from the
// proxy's compose file.
type proxyACME struct {
	Store    string
	Resolver string
	// Resolvers is every resolver the proxy is configured with.
	Resolvers map[string]bool
}

var storageFlag = regexp.MustCompile(`^--certificatesresolvers\.([^.=]+)\.acme\.storage=(.+)$`)

func readProxyACME(composePath string) (proxyACME, error) {
	out := proxyACME{Resolver: "letsencrypt", Resolvers: map[string]bool{}}
	raw, err := os.ReadFile(composePath)
	if err != nil {
		return out, err
	}
	var doc struct {
		Services map[string]struct {
			Command any   `yaml:"command"`
			Volumes []any `yaml:"volumes"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return out, errors.New("the proxy's compose file is unreadable")
	}
	for _, svc := range doc.Services {
		var flags []string
		switch c := svc.Command.(type) {
		case []any:
			for _, v := range c {
				if s, ok := v.(string); ok {
					flags = append(flags, s)
				}
			}
		case string:
			flags = strings.Fields(c)
		}
		inside := ""
		for _, f := range flags {
			m := storageFlag.FindStringSubmatch(f)
			if m == nil {
				continue
			}
			out.Resolvers[m[1]] = true
			if inside == "" {
				out.Resolver, inside = m[1], m[2]
			}
		}
		if inside == "" {
			continue
		}
		for _, v := range svc.Volumes {
			spec, ok := v.(string)
			if !ok {
				continue
			}
			parts := strings.Split(spec, ":")
			if len(parts) < 2 {
				continue
			}
			src, dst := parts[0], strings.TrimRight(parts[1], "/")
			if rel, ok := strings.CutPrefix(inside, dst+"/"); ok {
				if !filepath.IsAbs(src) {
					src = filepath.Join(filepath.Dir(composePath), src)
				}
				out.Store = filepath.Join(src, rel)
				return out, nil
			}
		}
	}
	return out, errors.New("the proxy keeps no certificate store on this host")
}

// composeList reads a compose list, a "KEY: value" map as KEY=value, or a single string split on sep.
func composeList(v any, sep string) []string {
	var out []string
	switch c := v.(type) {
	case []any:
		for _, x := range c {
			if s, ok := x.(string); ok {
				out = append(out, s)
			}
		}
	case map[string]any:
		for k, x := range c {
			out = append(out, fmt.Sprintf("%s=%v", k, x))
		}
	case string:
		if sep == "" {
			return []string{c}
		}
		out = strings.Fields(c)
	}
	return out
}
