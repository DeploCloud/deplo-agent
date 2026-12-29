package server

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/bootstrap"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// A server agent belongs to one Deplo (ADR-0050): what another Deplo left here is set aside on start, never loaded.
// https://deplo.build/docs/operations/servers/add-a-server
const (
	panelStampFile = "panel"
	setAsideRoot   = "set-aside"
	setAsideLayout = "20060102T150405Z"
	setAsideLeft   = "left.json"
)

// panelOwned is what a Deplo writes here, set aside whole when another Deplo wrote it.
var panelOwned = []string{"link-addresses.json"}

// listAppObjects is the host's App containers and volumes; tests replace it.
var listAppObjects = dockerAppObjects

// panelOf names the Deplo this agent's certificate comes from: its CA's public key, the same across a reinstall.
func panelOf(agentDir string) string {
	if agentDir == "" {
		return ""
	}
	raw, err := os.ReadFile(bootstrap.Paths(agentDir).CAPath)
	if err != nil {
		return ""
	}
	b, _ := pem.Decode(raw)
	if b == nil {
		return ""
	}
	c, err := x509.ParseCertificate(b.Bytes)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(c.RawSubjectPublicKeyInfo)
	return hex.EncodeToString(sum[:])
}

func readStamp(dir string) string {
	raw, _ := os.ReadFile(filepath.Join(dir, panelStampFile))
	return strings.TrimSpace(string(raw))
}

func writeStamp(dir, panel string) error {
	return writeFileAtomic(filepath.Join(dir, panelStampFile), []byte(panel+"\n"), 0o600)
}

// SettlePanel runs before anything loads state: what another Deplo left is set aside, so it can never come back.
func (s *Service) SettlePanel() {
	dir := s.agentDir
	panel := panelOf(dir)
	if panel == "" {
		return
	}
	stamp := readStamp(dir)
	if stamp == panel {
		return
	}
	if stamp != "" {
		to, err := s.setAside(context.Background(), time.Now())
		if err != nil {
			log.Printf("deplo-agent: could not set aside what another Deplo left here, tried again on the next start: %v", err)
			return
		}
		log.Printf("deplo-agent: set aside what another Deplo left on this machine in %s", to)
	}
	if err := writeStamp(dir, panel); err != nil {
		log.Printf("deplo-agent: could not note which Deplo this server belongs to: %v", err)
	}
}

func exists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

// setAside moves what another Deplo wrote into one dated folder. Nothing is deleted, and no App container or volume
// is touched: those are listed in the folder for the owner.
func (s *Service) setAside(ctx context.Context, now time.Time) (string, error) {
	dir := s.agentDir
	to := filepath.Join(dir, setAsideRoot, now.UTC().Format(setAsideLayout))
	if err := os.MkdirAll(to, 0o700); err != nil {
		return "", err
	}
	for _, p := range panelOwned {
		if err := os.Rename(filepath.Join(dir, p), filepath.Join(to, p)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
	}
	// Docker can still be starting. Without the list a cleanup would take these Apps' data for leftovers.
	left, err := leftApps(ctx)
	for i := 0; err != nil && i < 4; i++ {
		time.Sleep(listAgainAfter)
		left, err = leftApps(ctx)
	}
	if err != nil {
		return "", err
	}
	raw, _ := json.MarshalIndent(left, "", "  ")
	return to, writeFileAtomic(filepath.Join(to, setAsideLeft), raw, 0o600)
}

// appObject is a container or volume of a Deplo stack: its compose project is "deplo-<slug>".
type appObject struct{ kind, name, app string }

func dockerAppObjects(ctx context.Context) ([]appObject, error) {
	var out []appObject
	ps, err := dockercli.Run(ctx, 15*time.Second, "ps", "-a", "--format",
		`{{.Names}}	{{.Label "com.docker.compose.project"}}`)
	if err != nil || ps.Code != 0 {
		return nil, errors.New("list the containers")
	}
	for _, line := range strings.Split(ps.Stdout, "\n") {
		f := strings.Split(line, "\t")
		if len(f) == 2 {
			if slug, ok := strings.CutPrefix(f[1], "deplo-"); ok && slug != "" {
				out = append(out, appObject{"container", f[0], slug})
			}
		}
	}
	vs, err := dockercli.Run(ctx, 15*time.Second, "volume", "ls", "--format", `{{.Name}}	{{.Label "com.docker.compose.project"}}`)
	if err != nil || vs.Code != 0 {
		return nil, errors.New("list the volumes")
	}
	// Every volume: one Deplo made outside compose carries no project, only its stack's name.
	for _, line := range strings.Split(vs.Stdout, "\n") {
		if f := strings.Split(line, "\t"); len(f) == 2 && f[0] != "" {
			slug, _ := strings.CutPrefix(f[1], "deplo-")
			out = append(out, appObject{"volume", f[0], slug})
		}
	}
	return out, nil
}

// slugOf is which of slugs an object belongs to: its compose project's, or a volume named after the stack.
func slugOf(o appObject, slugs map[string]bool) (string, bool) {
	if o.app != "" && slugs[o.app] {
		return o.app, true
	}
	if o.kind == "volume" {
		for slug := range slugs {
			if strings.HasPrefix(o.name, "deplo-"+slug+"_") || strings.HasPrefix(o.name, "deplo-"+slug+"-") {
				return slug, true
			}
		}
	}
	return "", false
}

func setAsideNames(dir string) []string {
	entries, _ := os.ReadDir(filepath.Join(dir, setAsideRoot))
	var names []string
	for _, e := range entries {
		if _, err := time.Parse(setAsideLayout, e.Name()); err == nil && e.IsDir() {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	return names
}

// listAgainAfter is the pause between two tries to list the Apps another Deplo left; tests shorten it.
var listAgainAfter = 5 * time.Second

// leftApps is another Deplo's App containers and volumes on this host: every stack's.
func leftApps(ctx context.Context) ([]*pb.LeftWorkload, error) {
	objs, err := listAppObjects(ctx)
	if err != nil {
		return nil, fmt.Errorf("list the Apps another Deplo left: %w", err)
	}
	theirs := map[string]bool{}
	for _, o := range objs {
		if o.app != "" {
			theirs[o.app] = true
		}
	}
	return matching(objs, theirs), nil
}

func matching(objs []appObject, slugs map[string]bool) []*pb.LeftWorkload {
	out := []*pb.LeftWorkload{}
	for _, o := range objs {
		if slug, ok := slugOf(o, slugs); ok {
			out = append(out, &pb.LeftWorkload{Kind: o.kind, Name: o.name, App: slug})
		}
	}
	return out
}

// lastSetAside is the newest set-aside folder, its time, and what every one listed that is still on this host.
func (s *Service) lastSetAside(ctx context.Context) (string, int64, []*pb.LeftWorkload) {
	root := filepath.Join(s.agentDir, setAsideRoot)
	names := setAsideNames(s.agentDir)
	if len(names) == 0 {
		return "", 0, nil
	}
	last := names[len(names)-1]
	at, _ := time.Parse(setAsideLayout, last)
	var list []*pb.LeftWorkload
	seen := map[string]bool{}
	for _, n := range names {
		var some []*pb.LeftWorkload
		if raw, err := os.ReadFile(filepath.Join(root, n, setAsideLeft)); err == nil && json.Unmarshal(raw, &some) == nil {
			for _, l := range some {
				if k := l.GetKind() + "/" + l.GetName(); !seen[k] {
					seen[k] = true
					list = append(list, l)
				}
			}
		}
	}
	if objs, err := listAppObjects(ctx); err == nil {
		here := map[string]bool{}
		for _, o := range objs {
			here[o.kind+"/"+o.name] = true
		}
		kept := list[:0]
		for _, l := range list {
			if here[l.GetKind()+"/"+l.GetName()] {
				kept = append(kept, l)
			}
		}
		list = kept
	}
	return filepath.Join(root, last), at.UnixMilli(), list
}

// leftSlugs are the Apps another Deplo left here: a cleanup treats them as live, so their data stays.
func (s *Service) leftSlugs() []string {
	var out []string
	if s.agentDir == "" {
		return nil
	}
	_, _, list := s.lastSetAside(context.Background())
	// A set-aside that could not list them waits for the next start: until then every App here may be theirs.
	if stamp := readStamp(s.agentDir); stamp != "" && stamp != panelOf(s.agentDir) {
		all, _ := leftApps(context.Background())
		list = append(list, all...)
	}
	for _, l := range list {
		out = append(out, l.GetApp())
	}
	return out
}

// ClaimServer is the Deplo this agent links to saying what is its own (ADR-0050).
func (s *Service) ClaimServer(ctx context.Context, req *pb.ClaimServerRequest) (*pb.ClaimServerResponse, error) {
	dir := s.agentDir
	panel := panelOf(dir)
	if panel == "" {
		return nil, status.Error(codes.FailedPrecondition, "this server agent has no certificate from a Deplo to belong to")
	}
	resp := &pb.ClaimServerResponse{}
	resp.SetAside, resp.SetAsideAtMs, resp.Left = s.lastSetAside(ctx)
	// Settled once: what a Deplo hands the agent after that is its own. Another Deplo's stamp means its state
	// is not set aside yet (that failed at start): only a start that sets it aside may stamp.
	if readStamp(dir) != "" {
		return resp, nil
	}
	if err := writeStamp(dir, panel); err != nil {
		return nil, status.Errorf(codes.Internal, "note which Deplo this server belongs to: %v", err)
	}
	return resp, nil
}
