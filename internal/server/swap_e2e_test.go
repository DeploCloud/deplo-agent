package server

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

const (
	swapProxy = "deplo-agent-test-swap-proxy"
	swapImage = "deplo-agent-test-swapapp"
)

// swapHost is a real proxy, set up as install.sh does, with the App's image built in two versions.
func swapHost(t *testing.T) (s *Service, proxyURL string) {
	t.Helper()
	needsRealDocker(t)
	ctx := context.Background()
	must := func(args ...string) string {
		t.Helper()
		res, err := dockercli.Run(ctx, 5*time.Minute, args...)
		if err != nil || res.Code != 0 {
			t.Fatalf("docker %s: %v %s", strings.Join(args, " "), err, res.Stderr)
		}
		return strings.TrimSpace(res.Stdout)
	}
	dir := t.TempDir()
	build := exec.Command("go", "build", "-o", filepath.Join(dir, "app"), "./testdata/swapapp")
	build.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build the app: %v %s", err, out)
	}
	for _, v := range []string{"1", "2"} {
		mustWrite(t, filepath.Join(dir, "Dockerfile"), "FROM scratch\nCOPY app /app\nENV VERSION="+v+"\nENTRYPOINT [\"/app\"]\n")
		must("build", "-q", "-t", swapImage+":"+v, dir)
	}
	t.Cleanup(func() {
		dockercli.ForceRemove(swapProxy)
		_, _ = dockercli.Run(ctx, 30*time.Second, "network", "rm", testNetwork)
		_, _ = dockercli.Run(ctx, 30*time.Second, "image", "rm", "-f", swapImage+":1", swapImage+":2")
	})
	agentBinaryAt(t, captureTestBinary(t))
	s = New(t.TempDir(), t.TempDir(), "/", "")
	if err := s.PlaceProbe(); err != nil {
		t.Fatal(err)
	}
	must("network", "create", testNetwork)
	must("run", "-d", "--name", swapProxy, "--network", testNetwork, "-p", "127.0.0.1::80",
		"-v", "/var/run/docker.sock:/var/run/docker.sock:ro", "traefik:v3.7.20",
		"--providers.docker=true", "--providers.docker.exposedbydefault=false", "--entrypoints.web.address=:80")
	return s, "http://" + must("port", swapProxy, "80/tcp")
}

// visitors keep asking host for pages until stop, which says how many they got and every one that failed.
func visitors(proxyURL, host, path string, n int, ms string) (stop func() (served int64, failed []string)) {
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		ok   atomic.Int64
		bad  []string
		quit = make(chan struct{})
		cl   = &http.Client{Timeout: time.Minute, Transport: &http.Transport{MaxIdleConnsPerHost: n}}
	)
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-quit:
					return
				default:
				}
				req, _ := http.NewRequest(http.MethodPost, proxyURL+path+"?ms="+ms, nil)
				req.Host = host
				at := time.Now()
				res, err := cl.Do(req)
				got := ""
				if err != nil {
					got = err.Error()
				} else {
					_, err = io.Copy(io.Discard, res.Body)
					_ = res.Body.Close()
					if err != nil || res.StatusCode != 200 {
						got = fmt.Sprintf("%d %v", res.StatusCode, err)
					}
				}
				if got == "" {
					ok.Add(1)
					continue
				}
				mu.Lock()
				bad = append(bad, fmt.Sprintf("%s %s?ms=%s: %s after %s", at.Format("15:04:05.000"), path, ms,
					got, time.Since(at).Round(time.Millisecond)))
				mu.Unlock()
				time.Sleep(20 * time.Millisecond)
			}
		}()
	}
	return func() (int64, []string) {
		close(quit)
		wg.Wait()
		return ok.Load(), bad
	}
}

type swapCase struct {
	name, term, health string
	replicas           int
	stack              bool
}

func (c swapCase) slug() string { return "deplo-agent-test-swap-" + c.name }

func (c swapCase) service(version, suffix, path, probeHost string) string {
	health := c.health
	if health == "" {
		health = `{test: ["CMD", "` + probeDir + "/" + probeFile + `", "probe", "3000"], interval: 30s, timeout: 5s, retries: 3, start_period: 180s, start_interval: 1s}`
	}
	key := c.name + strings.ReplaceAll(path, "/", "")
	y := fmt.Sprintf(`    image: %s:%s
    pull_policy: never
    command: [%s]
    restart: unless-stopped
    healthcheck: %s
    volumes: ["%s:%s:ro"]
    networks: [edge]
    labels:
      - deplo.slug=%s
      - traefik.enable=true
      - traefik.docker.network=%s
      - traefik.http.routers.%s.rule=Host(`+"`%s.test`"+`) && PathPrefix(`+"`%s`"+`)
      - traefik.http.routers.%s.service=%s
      - traefik.http.services.%s.loadbalancer.server.port=3000
`, swapImage, version, c.term, health, probeHost, probeDir, c.slug(), testNetwork, key, c.name, path, key, key, key)
	if c.replicas > 1 {
		return y + fmt.Sprintf("    deploy: {replicas: %d}\n", c.replicas)
	}
	if !c.stack {
		return y + "    container_name: deplo-" + c.slug() + suffix + "\n"
	}
	return y
}

func (c swapCase) compose(version, suffix, probeHost string) string {
	y := "services:\n"
	if c.stack {
		// api never changes between the two versions and bot waits on it: compose must find it healthy and leave it be.
		y += "  web" + suffix + ":\n" + c.service(version, suffix, "/web", probeHost) +
			"  api" + suffix + ":\n" + c.service("1", suffix, "/api", probeHost) +
			"  bot" + suffix + ":\n    image: " + swapImage + ":" + version + "\n    pull_policy: never\n    command: [quits]\n    labels: [deplo.slug=" + c.slug() + "]\n" +
			"    depends_on: {api" + suffix + ": {condition: service_healthy}}\n"
	} else {
		y += "  deplo-" + c.slug() + suffix + ":\n" + c.service(version, suffix, "/", probeHost)
	}
	return y + "networks: {edge: {external: true, name: " + testNetwork + "}}\n"
}

func (c swapCase) deploy(t *testing.T, s *Service, version string, beside bool) (*pb.DeployResult, string) {
	t.Helper()
	probeHost := filepath.Join(s.stackDir, filepath.Base(probeDir))
	req := &pb.DeployRequest{
		DeployId: fmt.Sprintf("dep_%s_%d", c.slug(), time.Now().UnixNano()), Slug: c.slug(), ProjectId: "prj_" + c.slug(),
		ImageRef: swapImage + ":" + version, SourceKind: pb.SourceKind_SOURCE_KIND_IMAGE, BuildKind: pb.BuildKind_BUILD_KIND_NONE,
		ComposeYaml: c.compose(version, "", probeHost), Network: testNetwork, ReadyTimeoutMs: (2 * time.Minute).Milliseconds(),
		Ready: &pb.ReadyCheck{Port: 3000, PortRequired: true},
	}
	if c.stack {
		req.SourceKind, req.ImageRef, req.Ready.Service = pb.SourceKind_SOURCE_KIND_COMPOSE, "", "web"
	}
	if beside {
		req.StandInComposeYaml = c.compose(version, standInSuffix, probeHost)
	}
	var res *pb.DeployResult
	rec := &e2eBuildRecorder{}
	s.runDeploy(context.Background(), req, &emitter{send: func(ev *pb.DeployEvent) error {
		if x := ev.GetResult(); x != nil {
			res = x
		}
		if l := ev.GetLog(); l != nil {
			t.Logf("%s %s", time.Now().Format("15:04:05.000"), l.GetText())
		}
		return rec.emitter().send(ev)
	}})
	if res == nil {
		t.Fatalf("no result; log:\n%s", rec.joined())
	}
	return res, rec.joined()
}

// End-to-end (real docker, real proxy): a release replaced under constant traffic fails no request, however the App
// takes SIGTERM and however many containers it runs.
// One test per case, so CI spreads them over its runners: each one is a minute of real visitors.
func TestE2E_aDeployDropsNoRequest_ignoresTerm(t *testing.T) {
	dropsNoRequest(t, swapCase{name: "ignores", term: "ignores"})
}

func TestE2E_aDeployDropsNoRequest_drains(t *testing.T) {
	dropsNoRequest(t, swapCase{name: "drains", term: "drains"})
}

func TestE2E_aDeployDropsNoRequest_quits(t *testing.T) {
	dropsNoRequest(t, swapCase{name: "quits", term: "quits"})
}

func TestE2E_aDeployDropsNoRequest_replicas(t *testing.T) {
	dropsNoRequest(t, swapCase{name: "replicas", term: "drains", replicas: 3})
}

func TestE2E_aDeployDropsNoRequest_stack(t *testing.T) {
	dropsNoRequest(t, swapCase{name: "stack", term: "ignores", stack: true})
}

// A check this quick calls the container healthy again before it is gone.
func TestE2E_aDeployDropsNoRequest_quickCheck(t *testing.T) {
	dropsNoRequest(t, swapCase{name: "quick", term: "ignores", health: `{test: ["CMD", "/app", "check"], interval: 1s, timeout: 1s, retries: 1}`})
}

func dropsNoRequest(t *testing.T, c swapCase) {
	t.Helper()
	s, proxyURL := swapHost(t)
	r := &probeRun{t, s, c.slug()}
	t.Cleanup(r.remove)
	if res, log := c.deploy(t, s, "1", false); !res.GetReady() {
		t.Fatalf("first deploy: %v; log:\n%s", res, log)
	}
	paths := []string{"/"}
	if c.stack {
		paths = []string{"/web", "/api"}
	}
	host := c.name + ".test"
	for _, p := range paths {
		waitServed(t, proxyURL, host, p)
	}
	var stops []func() (int64, []string)
	for _, p := range paths {
		stops = append(stops, visitors(proxyURL, host, p, 30, "40"), visitors(proxyURL, host, p, 10, "1500"))
	}
	time.Sleep(time.Second)
	res, log := c.deploy(t, s, "2", true)
	time.Sleep(3 * time.Second)
	var served int64
	var failed []string
	for _, stop := range stops {
		n, bad := stop()
		served, failed = served+n, append(failed, bad...)
	}
	if !res.GetReady() || !strings.Contains(log, "Replacing the old one") {
		t.Errorf("redeploy: %v; log:\n%s", res, log)
	}
	t.Logf("%s: %d served, %d failed", c.name, served, len(failed))
	if len(failed) > 0 {
		slices.Sort(failed)
		t.Errorf("%d of %d requests failed:\n%s", len(failed), served+int64(len(failed)), strings.Join(failed[:min(len(failed), 12)], "\n"))
	}
}

func waitServed(t *testing.T, proxyURL, host, path string) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		req, _ := http.NewRequest(http.MethodGet, proxyURL+path, nil)
		req.Host = host
		if res, err := http.DefaultClient.Do(req); err == nil {
			_ = res.Body.Close()
			if res.StatusCode == 200 {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s%s is never routed", host, path)
		}
	}
}
