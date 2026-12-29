package server

import (
	"context"
	"net"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// servedRepo serves a one-commit repository over plain http at /new.git, and a redirect to it at /old.git.
func servedRepo(t *testing.T) *httptest.Server {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not available")
	}
	dir := t.TempDir()
	for _, args := range [][]string{
		{"init", "-q", "-b", "main", dir},
		{"-C", dir, "-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", "commit", "-q", "--allow-empty", "-m", "one"},
	} {
		if out, err := exec.Command("git", args...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	libexec, err := exec.Command("git", "--exec-path").Output()
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/new.git/", &cgi.Handler{
		Path: filepath.Join(strings.TrimSpace(string(libexec)), "git-http-backend"),
		Root: "/new.git",
		Env:  []string{"GIT_PROJECT_ROOT=" + dir + "/.git", "GIT_HTTP_EXPORT_ALL=1"},
	})
	mux.HandleFunc("/old.git/", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, strings.Replace(r.URL.String(), "/old.git/", "/new.git/", 1), http.StatusMovedPermanently)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func TestMaterializeGitFollowsARenamedRepository(t *testing.T) {
	srv := servedRepo(t)
	s := &Service{buildTmpDir: t.TempDir()}
	e := &emitter{send: func(*pb.DeployEvent) error { return nil }}
	_, sha, cleanup, err := s.materializeGit(context.Background(), &pb.GitSource{Url: srv.URL + "/old.git"}, "app", e)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	if len(sha) != 40 {
		t.Fatalf("commit = %q", sha)
	}
	if got := remoteHead(context.Background(), srv.URL+"/old.git", "", "main"); got != sha {
		t.Fatalf("remoteHead = %q, want %q", got, sha)
	}
}

func TestMaterializeGitNeverReachesAPrivateRedirect(t *testing.T) {
	var hits atomic.Int32
	inside := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer inside.Close()
	_, port, _ := net.SplitHostPort(inside.Listener.Addr().String())
	outside := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://localhost:"+port+r.URL.String(), http.StatusFound)
	}))
	defer outside.Close()

	s := &Service{buildTmpDir: t.TempDir()}
	e := &emitter{send: func(*pb.DeployEvent) error { return nil }}
	for _, g := range []*pb.GitSource{{Url: outside.URL + "/r.git"}, {Url: outside.URL + "/r.git", Commit: strings.Repeat("a", 40)}} {
		_, _, _, err := s.materializeGit(context.Background(), g, "app", e)
		if err == nil || !strings.Contains(err.Error(), "redirects to a private") {
			t.Fatalf("err = %v", err)
		}
	}
	if got := remoteHead(context.Background(), outside.URL+"/r.git", "", "main"); got != "" {
		t.Fatalf("remoteHead = %q", got)
	}
	if n := hits.Load(); n != 0 {
		t.Fatalf("the private server got %d requests", n)
	}
}

// Git itself must not follow what the guard did not see: a server can answer it differently.
func TestGitDoesNotFollowRedirectsItself(t *testing.T) {
	srv := servedRepo(t)
	e := &emitter{send: func(*pb.DeployEvent) error { return nil }}
	if err := runGit(context.Background(), e, "", "", "ls-remote", "--", srv.URL+"/old.git"); err == nil {
		t.Fatal("git followed a redirect on its own")
	}
	if err := runGit(context.Background(), e, "", "", "ls-remote", "--", srv.URL+"/new.git"); err != nil {
		t.Fatal(err)
	}
	head := remoteHead(context.Background(), srv.URL+"/new.git", "", "main")
	for path, wantErr := range map[string]bool{"/old.git": true, "/new.git": false} {
		dir := t.TempDir()
		for _, args := range [][]string{
			{"init", "-q"},
			{"config", "-f", ".gitmodules", "submodule.lib.path", "lib"},
			{"config", "-f", ".gitmodules", "submodule.lib.url", srv.URL + path},
			{"update-index", "--add", "--cacheinfo", "160000," + head + ",lib"},
		} {
			if err := runGit(context.Background(), e, dir, "", args...); err != nil {
				t.Fatal(err)
			}
		}
		if err := runGit(context.Background(), e, dir, "", "submodule", "update", "--init"); (err != nil) != wantErr {
			t.Fatalf("submodule at %s: err = %v", path, err)
		}
	}
}

func TestFollowGitRedirectsKeepsTheCredentialOnItsHost(t *testing.T) {
	var got atomic.Value
	other := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { got.Store(r.Header.Get("Authorization")) }))
	defer other.Close()
	_, port, _ := net.SplitHostPort(other.Listener.Addr().String())
	const auth = "Authorization: Basic eDp5"
	for host, want := range map[string]string{"127.0.0.1": auth, "127.0.0.2": ""} {
		from := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "http://"+host+":"+port+r.URL.String(), http.StatusFound)
		}))
		final, header, err := followGitRedirects(context.Background(), from.URL+"/r.git", auth)
		from.Close()
		if host == "127.0.0.2" {
			if err == nil {
				t.Fatalf("a loopback redirect was followed to %s", final)
			}
			continue
		}
		if err != nil || header != want || final != "http://"+host+":"+port+"/r.git" || got.Load() != strings.TrimPrefix(auth, "Authorization: ") {
			t.Fatalf("%s: final=%q header=%q err=%v sent=%v", host, final, header, err, got.Load())
		}
	}
}
