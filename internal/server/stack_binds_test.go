package server

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// A mount inside another one a service can write is a link waiting to happen: Docker follows it on every start.
func TestCheckStackBinds_refusesAMountInsideAWritableOne(t *testing.T) {
	const slug = "deplo-agent-test-binds"
	s, root := newFilesService(t, slug)
	stack := func(lines ...string) string {
		return "services:\n  web:\n    image: x\n    volumes:\n" + "      - " + strings.Join(lines, "\n      - ") + "\n"
	}
	refused := map[string]string{
		"the whole dir and a folder": stack(root+":/data", root+"/sub:/sub"),
		"relative form, a file":      stack(".:/data", "./conf.yml:/etc/app.yml:ro"),
		"a writable folder":          stack("./data:/data", "./data/conf:/conf:ro"),
		"long syntax":                stack("{type: bind, source: ./data, target: /data}", "./data/x:/x"),
		"a secret file":              stack("./:/data") + "secrets:\n  token:\n    file: ./token.txt\n",
		"a mode without ro":          stack("./data:/data:z", "./data/x:/x"),
		"ro then rw":                 stack("./data:/data:ro,rw", "./data/x:/x"),
		"read_only as a false word":  stack(`{type: bind, source: ./data, target: /data, read_only: "no"}`, "./data/x:/x"),
		"a type with a variable":     stack(`{type: "${KIND}", source: ./data, target: /data}`, "./data/x:/x"),
	}
	for name, yaml := range refused {
		if err := s.checkStackBinds(slug, yaml, nil); err == nil || !strings.Contains(err.Error(), "mounts writable") {
			t.Errorf("%s: want a refusal, got %v", name, err)
		}
	}
	allowed := map[string]string{
		"the whole dir read-only": stack(".:/data:ro", "./sub:/sub"),
		"long read_only":          stack("{type: bind, source: ./data, target: /data, read_only: true}", "./data/x:/x"),
		"siblings":                stack("./a:/a", "./b:/b"),
		"a named volume":          stack("data:/data", "./data/x:/x"),
		"a host path elsewhere":   stack("/srv/app:/app", "/srv/app/conf:/conf"),
		"a variable":              stack("${DIR}:/data", "./x:/x"),
		"one dir twice":           stack("./data:/a", "./data:/b"),
		"rw then ro":              stack("./data:/data:rw,ro", "./data/x:/x"),
		"read_only as a word":     stack(`{type: bind, source: ./data, target: /data, read_only: "Yes"}`, "./data/x:/x"),
		"read_only quoted":        stack(`{type: bind, source: ./data, target: /data, read_only: "true"}`, "./data/x:/x"),
	}
	for name, yaml := range allowed {
		if err := s.checkStackBinds(slug, yaml, nil); err != nil {
			t.Errorf("%s: want it mountable, got %v", name, err)
		}
	}
}

// compose reads env_file as root on the next deploy, so a link swapped in there is a read of anything on the server.
func TestCheckStackBinds_judgesEnvFiles(t *testing.T) {
	const slug = "deplo-agent-test-binds"
	s, root := newFilesService(t, slug)
	svc := func(body string) string {
		return "services:\n  web:\n    image: x\n    volumes: [\"./data:/data\"]\n" + body
	}
	refused := map[string]string{
		"an env_file":               svc("    env_file: ./data/x.env\n"),
		"a bare env_file in a list": svc("    env_file: [a.env, data/x.env]\n"),
		"a long env_file":           svc("    env_file:\n      - path: ./data/x.env\n        required: false\n"),
		"a bare secret file":        svc("secrets:\n  token:\n    file: data/token.txt\n"),
	}
	for name, yaml := range refused {
		if err := s.checkStackBinds(slug, yaml, nil); err == nil || !strings.Contains(err.Error(), "mounts writable") {
			t.Errorf("%s: want a refusal, got %v", name, err)
		}
	}
	allowed := map[string]string{
		"the deploy's own .env": "services:\n  web:\n    image: x\n    volumes: [\".:/data\"]\n    env_file: .env\n",
		"an env_file beside":    svc("    env_file: [app.env]\n"),
		"a variable":            svc("    env_file: ${ENV_FILE}\n"),
	}
	for name, yaml := range allowed {
		if err := s.checkStackBinds(slug, yaml, nil); err != nil {
			t.Errorf("%s: want it allowed, got %v", name, err)
		}
	}
	if err := os.Symlink("/etc/passwd", filepath.Join(root, "app.env")); err != nil {
		t.Fatal(err)
	}
	stack := "services:\n  web:\n    image: x\n    env_file: app.env\n"
	if err := s.checkStackBinds(slug, stack, nil); err == nil || !strings.Contains(err.Error(), "links outside") {
		t.Fatalf("an env_file linked out of the app's files: want a refusal, got %v", err)
	}
}

// A build beside a writable mount is a common stack and deploys; a link on the way to what it reads does not,
// wherever it points: the build would follow it.
func TestCheckStackBinds_judgesWhatABuildReadsNow(t *testing.T) {
	const slug = "deplo-agent-test-binds"
	s, root := newFilesService(t, slug)
	svc := func(body string) string {
		return "services:\n  web:\n    image: x\n    volumes: [\".:/app\"]\n" + body
	}
	mustWrite(t, filepath.Join(root, "app", "Dockerfile"), "FROM busybox\n")
	mustWrite(t, filepath.Join(root, "assets", "logo.svg"), "<svg/>")
	allowed := map[string]string{
		"build: . beside .:/app": svc("    build: .\n"),
		"a folder in the mount":  svc("    build: ./app\n"),
		"a Dockerfile":           svc("    build:\n      context: .\n      dockerfile: app/Dockerfile\n"),
		"an additional context":  svc("    build:\n      context: app\n      additional_contexts: [\"assets=./assets\"]\n"),
		"nothing there yet":      svc("    build: ./later\n"),
		"a remote build":         svc("    build: https://example.com/app.git\n"),
		"image and service inputs": svc("    build:\n      context: ./app\n      additional_contexts:\n" +
			"        base: docker-image://alpine\n        web: service:api\n"),
	}
	for name, yaml := range allowed {
		if err := s.checkStackBinds(slug, yaml, nil); err != nil {
			t.Errorf("%s: want it built, got %v", name, err)
		}
	}
	for _, link := range [][2]string{{"ctx", "app"}, {"up", "."}, {"df", "app/Dockerfile"}, {"more", "assets"}} {
		if err := os.Symlink(link[1], filepath.Join(root, link[0])); err != nil {
			t.Fatal(err)
		}
	}
	refused := map[string]string{
		"a linked context":            svc("    build: ./ctx\n"),
		"a linked folder above it":    svc("    build: ./up/app\n"),
		"a linked Dockerfile":         svc("    build:\n      context: .\n      dockerfile: df\n"),
		"a linked additional context": svc("    build:\n      context: app\n      additional_contexts:\n        assets: ./more\n"),
	}
	for name, yaml := range refused {
		if err := s.checkStackBinds(slug, yaml, nil); err == nil || !strings.Contains(err.Error(), "is not built") {
			t.Errorf("%s: want a refusal, got %v", name, err)
		}
	}
}

// The panel never lists the whole files dir, so the stack's own YAML is what a reroute is judged on.
func TestReroute_refusesAMountInsideAWritableOne(t *testing.T) {
	argv := dockerOnPath(t, "exit 0")
	const slug = "deplo-agent-test-binds"
	s, _ := newFilesService(t, slug)
	res, err := s.Reroute(context.Background(), &pb.RerouteRequest{
		Slug: slug, Network: "deplo-env-agent-selftest", FilesBindSources: []string{"sub"},
		ComposeYaml: "services:\n  web:\n    image: x\n    volumes: [\".:/data\", \"./sub:/sub\"]\n",
	})
	if err != nil || res.GetOk() || !strings.Contains(res.GetError(), "mounts writable") {
		t.Fatalf("want a refusal, got %+v / %v", res, err)
	}
	if strings.Contains(strings.Join(argv(), "\n"), " up ") {
		t.Fatal("the refused stack was brought up")
	}
}

// The release still running can swap a link in while the new one pulls and builds, so up is preceded by the check again.
func TestStartStack_checksTheBindsAgainRightBeforeUp(t *testing.T) {
	argv := dockerOnPath(t, "exit 0")
	const slug = "deplo-agent-test-binds"
	s, root := newFilesService(t, slug)
	if err := os.Symlink("/", filepath.Join(root, "data")); err != nil {
		t.Fatal(err)
	}
	e, got := deployLog(s, slug)
	req := &pb.DeployRequest{Slug: slug, SourceKind: pb.SourceKind_SOURCE_KIND_COMPOSE,
		ComposeYaml: "services:\n  web:\n    image: x\n    volumes: [\"./data:/data\"]\n"}
	if s.startStack(context.Background(), req, false, e) {
		t.Fatal("the stack came up over a link out of its files")
	}
	if _, res := got(); !strings.Contains(res.GetError(), "links outside") {
		t.Fatalf("want a refusal, got %+v", res)
	}
	if strings.Contains(strings.Join(argv(), "\n"), " up ") {
		t.Fatal("compose up ran over a link out of the app's files")
	}
}

func TestReroute_checksTheBindsAgainAfterThePulls(t *testing.T) {
	const slug = "deplo-agent-test-binds"
	s, root := newFilesService(t, slug)
	// The first docker call, past the first check, is where the running stack swaps the link in.
	argv := dockerOnPath(t, "ln -sfn / '"+filepath.Join(root, "data")+"'\nexit 0")
	res, err := s.Reroute(context.Background(), &pb.RerouteRequest{
		Slug: slug, Network: "deplo-env-agent-selftest",
		ComposeYaml: "services:\n  web:\n    image: x\n    volumes: [\"./data:/data\"]\n",
	})
	if err != nil || res.GetOk() || !strings.Contains(res.GetError(), "links outside") {
		t.Fatalf("want a refusal, got %+v / %v", res, err)
	}
	if strings.Contains(strings.Join(argv(), "\n"), " up ") {
		t.Fatal("compose up ran over a link out of the app's files")
	}
}

// A stack already on disk is checked again before a start: its container may have swapped a link in since.
func TestStartStack_refusesALinkSwappedInSinceTheDeploy(t *testing.T) {
	argv := dockerOnPath(t, "exit 0")
	const slug = "deplo-agent-test-binds"
	s, root := newFilesService(t, slug)
	mustWrite(t, s.stackPath(slug), "services:\n  web:\n    image: x\n    volumes: [\"./data:/data\"]\n")
	if err := os.Symlink("/", filepath.Join(root, "data")); err != nil {
		t.Fatal(err)
	}
	res, err := s.StartStack(context.Background(), &pb.StackRef{Slug: slug})
	if err != nil || res.GetOk() || !strings.Contains(res.GetError(), "links outside") {
		t.Fatalf("want a refusal, got %+v / %v", res, err)
	}
	if strings.Contains(strings.Join(argv(), "\n"), "start") {
		t.Fatal("the stack was started over a link out of its files")
	}
}

func TestWatcherDoesNotRestartOverASwappedLink(t *testing.T) {
	h := &fakeHost{now: rt0.Add(10 * time.Minute), containers: []readySample{web(rt0)}}
	w := newWatcherOn(t, h)
	w.binds = func(string) error { return errors.New("links outside") }
	w.release("web", httpRule(), true)
	runTicks(w, h, 3)
	if len(h.restarted) != 0 {
		t.Fatalf("restarted %v over a refused mount", h.restarted)
	}
}
