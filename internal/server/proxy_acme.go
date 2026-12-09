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

	"github.com/DeploCloud/deplo-agent/internal/atomicfile"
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
	return atomicfile.Write(path, raw, 0o600)
}

// proxyACME is where this server's proxy keeps its ACME store, and the ACME directory each of its resolvers
// orders from (its caserver, else Let's Encrypt); read from the proxy's compose file.
type proxyACME struct {
	Store       string
	Authorities map[string]string
}

var (
	storageFlag  = regexp.MustCompile(`^--certificatesresolvers\.([^.=]+)\.acme\.storage=(.+)$`)
	caserverFlag = regexp.MustCompile(`^--certificatesresolvers\.([^.=]+)\.acme\.caserver=(.+)$`)
)

func readProxyACME(composePath string) (proxyACME, error) {
	out := proxyACME{Authorities: map[string]string{}}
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
	cas := map[string]string{}
	for _, svc := range doc.Services {
		inside := ""
		for _, f := range composeList(svc.Command, " ") {
			if m := caserverFlag.FindStringSubmatch(f); m != nil {
				cas[m[1]] = m[2]
			}
			if m := storageFlag.FindStringSubmatch(f); m != nil {
				out.Authorities[m[1]] = letsEncryptDirectory
				if inside == "" {
					inside = m[2]
				}
			}
		}
		if inside != "" && out.Store == "" {
			out.Store = storeOnHost(composePath, inside, svc.Volumes)
		}
	}
	for r := range out.Authorities {
		if ca, ok := cas[r]; ok {
			out.Authorities[r] = ca
		}
	}
	if out.Store == "" {
		return out, errors.New("the proxy keeps no certificate store on this host")
	}
	return out, nil
}

// storeOnHost is where the bind mount that holds the store path inside the proxy puts it on this host, or "".
func storeOnHost(composePath, inside string, volumes []any) string {
	for _, v := range volumes {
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
			return filepath.Join(src, rel)
		}
	}
	return ""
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
