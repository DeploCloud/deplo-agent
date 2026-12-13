package server

import (
	"context"
	"encoding/base64"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

func TestAuthenticatedURL_injectsToken(t *testing.T) {
	clone, display, authHeader := authenticatedURL("https://github.com/acme/app.git", "tok-secret")
	if strings.Contains(clone, "tok-secret") || strings.Contains(clone, "@") {
		t.Fatalf("credentials must not be on the clone URL (argv leak): %s", clone)
	}
	if strings.Contains(display, "tok-secret") {
		t.Fatalf("display URL leaks the token: %s", display)
	}
	want := "Authorization: Basic " + base64.StdEncoding.EncodeToString([]byte("x-access-token:tok-secret"))
	if authHeader != want {
		t.Fatalf("auth header mismatch: got %q want %q", authHeader, want)
	}
}

func TestAuthenticatedURL_liftsPreAuthenticatedCreds(t *testing.T) {
	pre := "https://x-access-token:ghs_existing@github.com/acme/app.git"
	clone, display, authHeader := authenticatedURL(pre, "ignored")
	if strings.Contains(clone, "ghs_existing") || strings.Contains(clone, "@") {
		t.Fatalf("pre-authenticated creds must be stripped from the clone URL: %s", clone)
	}
	if clone != "https://github.com/acme/app.git" {
		t.Fatalf("unexpected clone URL: %s", clone)
	}
	if strings.Contains(display, "ghs_existing") {
		t.Fatalf("display URL leaks the existing token: %s", display)
	}
	want := "Authorization: Basic " + base64.StdEncoding.EncodeToString([]byte("x-access-token:ghs_existing"))
	if authHeader != want {
		t.Fatalf("auth header mismatch: got %q want %q", authHeader, want)
	}
}

func TestAuthenticatedURL_publicNoToken(t *testing.T) {
	clone, display, authHeader := authenticatedURL("https://github.com/acme/public.git", "")
	if strings.Contains(clone, "@") {
		t.Fatalf("public URL gained credentials: %s", clone)
	}
	if display != "https://github.com/acme/public.git" {
		t.Fatalf("display mismatch: %s", display)
	}
	if authHeader != "" {
		t.Fatalf("public clone must have no auth header: %q", authHeader)
	}
}

func TestSanitizeGitLine_scrubsToken(t *testing.T) {
	line := "Cloning into https://x-access-token:supersecret@github.com/acme/app.git ..."
	got := sanitizeGitLine(line)
	if strings.Contains(got, "supersecret") {
		t.Fatalf("token survived sanitisation: %s", got)
	}
	if !strings.Contains(got, "x-access-token:***@") {
		t.Fatalf("expected masked token marker, got: %s", got)
	}
}

// Two clones of the SAME commit must leave a byte-identical build context, or Docker's layer cache can never be hit: BuildKit keys a COPY on the content it copies, and git rewrites its index and reflogs on every clone.
func TestStripVolatileGitMetadataMakesClonesIdentical(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not available")
	}
	ctx := context.Background()

	origin := t.TempDir()
	run := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, "git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t", "GIT_COMMITTER_NAME=t",
			"GIT_COMMITTER_EMAIL=t@t", "GIT_AUTHOR_DATE=2026-01-01T00:00:00Z",
			"GIT_COMMITTER_DATE=2026-01-01T00:00:00Z")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	run(origin, "init", "-q", "-b", "main", ".")
	if err := os.WriteFile(filepath.Join(origin, "app.txt"), []byte("source\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run(origin, "add", "-A")
	run(origin, "commit", "-qm", "one")

	clone := func(dest string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, "git", "clone", "-q", "--depth", "1",
			"--branch", "main", "--single-branch", "file://"+origin, dest)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("clone: %v: %s", err, out)
		}
	}
	a, b := filepath.Join(t.TempDir(), "a"), filepath.Join(t.TempDir(), "b")
	clone(a)
	time.Sleep(1100 * time.Millisecond)
	clone(b)

	if sameTree(t, a, b) {
		t.Skip("this git leaves clones identical already; nothing to prove")
	}

	stripVolatileGitMetadata(a)
	stripVolatileGitMetadata(b)
	if !sameTree(t, a, b) {
		t.Fatal("clones of the same commit still differ after stripping volatile git metadata")
	}

	sha, err := gitOutput(ctx, a, "rev-parse", "HEAD")
	if err != nil || len(strings.TrimSpace(sha)) != 40 {
		t.Fatalf("rev-parse after strip: %q %v", sha, err)
	}
	if out, err := gitOutput(ctx, a, "log", "-1", "--format=%s"); err != nil || strings.TrimSpace(out) != "one" {
		t.Fatalf("log after strip: %q %v", out, err)
	}
}

// A `.git` FILE (a worktree or submodule pointer) must be left alone - there is no index of ours behind it and following it would reach outside the clone.
func TestStripVolatileGitMetadataIgnoresGitFile(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".git"), []byte("gitdir: /elsewhere\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	stripVolatileGitMetadata(dir)
	if _, err := os.Stat(filepath.Join(dir, ".git")); err != nil {
		t.Fatalf("the .git file was disturbed: %v", err)
	}
}

// A clone with no .git at all (already stripped, or a plain directory) is a no-op.
func TestStripVolatileGitMetadataNoGitDir(t *testing.T) {
	stripVolatileGitMetadata(t.TempDir())
}

func sameTree(t *testing.T, a, b string) bool {
	t.Helper()
	out, err := exec.Command("diff", "-r", a, b).CombinedOutput()
	if err == nil {
		return true
	}
	if _, ok := err.(*exec.ExitError); ok {
		t.Logf("trees differ:\n%s", out)
		return false
	}
	t.Fatalf("diff: %v", err)
	return false
}

// A rollback whose image was pruned rebuilds its commit, so the agent must land on that SHA, not the branch tip - including on a server that refuses to serve a single commit.
func TestMaterializeGitChecksOutCommit(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not available")
	}
	origin := t.TempDir()
	run := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = origin
		cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t",
			"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	write := func(s string) {
		if err := os.WriteFile(filepath.Join(origin, "app.txt"), []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	run("init", "-q", "-b", "main", ".")
	write("old\n")
	run("add", "-A")
	run("commit", "-qm", "old")
	old := run("rev-parse", "HEAD")
	write("new\n")
	run("commit", "-qam", "new")

	allowFileGit(t)
	for _, tc := range []struct{ name, protocol string }{{"shallow", "2"}, {"full history", "0"}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("GIT_CONFIG_COUNT", "1")
			t.Setenv("GIT_CONFIG_KEY_0", "protocol.version")
			t.Setenv("GIT_CONFIG_VALUE_0", tc.protocol)
			var logs strings.Builder
			s := &Service{buildTmpDir: t.TempDir()}
			e := &emitter{send: func(ev *pb.DeployEvent) error {
				logs.WriteString(ev.GetLog().GetText() + "\n")
				return nil
			}}
			g := &pb.GitSource{Url: "file://" + origin, Branch: "main", Commit: old}
			dir, sha, cleanup, err := s.materializeGit(context.Background(), g, "app", e)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanup()
			if sha != old {
				t.Fatalf("HEAD is %s, want %s", sha, old)
			}
			if b, _ := os.ReadFile(filepath.Join(dir, "app.txt")); string(b) != "old\n" {
				t.Fatalf("checked out %q, want the old commit's tree", b)
			}
			if fellBack := strings.Contains(logs.String(), "whole history"); fellBack != (tc.protocol == "0") {
				t.Fatalf("fell back to the whole history: %v\n%s", fellBack, logs.String())
			}
		})
	}

	s := &Service{buildTmpDir: t.TempDir()}
	e := &emitter{send: func(*pb.DeployEvent) error { return nil }}
	for _, bad := range []string{"--upload-pack=touch /tmp/x", old[:7], strings.Repeat("0", 40)} {
		g := &pb.GitSource{Url: "file://" + origin, Commit: bad}
		if _, _, _, err := s.materializeGit(context.Background(), g, "app", e); err == nil {
			t.Fatalf("commit %q was accepted", bad)
		}
	}
}

func TestCapabilities_advertisesGitCommit(t *testing.T) {
	if !containsString(Capabilities, "git.commit") {
		t.Error(`Capabilities must advertise "git.commit"`)
	}
}

func allowFileGit(t *testing.T) {
	t.Helper()
	prev := gitAllowProtocol
	gitAllowProtocol += ":file"
	t.Cleanup(func() { gitAllowProtocol = prev })
}

// A clone URL is tenant input: file:// or a bare path would copy any git repo on the host into the build.
func TestMaterializeGitRefusesLocalRepositories(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not available")
	}
	origin := t.TempDir()
	cmd := exec.Command("git", "init", "-q", "-b", "main", origin)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git init: %v: %s", err, out)
	}
	s := &Service{buildTmpDir: t.TempDir()}
	e := &emitter{send: func(*pb.DeployEvent) error { return nil }}
	for _, url := range []string{"file://" + origin, origin, "ext::sh -c touch% /tmp/deplo-agent-test-ext"} {
		if _, _, cleanup, err := s.materializeGit(context.Background(), &pb.GitSource{Url: url}, "deplo-agent-test-git", e); err == nil {
			cleanup()
			t.Fatalf("clone of %q was allowed", url)
		}
	}
}

// The protocol allowlist rides every git call, authenticated or not.
func TestRunGitEnv(t *testing.T) {
	out, bin := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "git"), []byte("#!/bin/sh\nenv > "+out+"/env\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	e := &emitter{send: func(*pb.DeployEvent) error { return nil }}
	for _, auth := range []string{"Authorization: Basic eDp5", ""} {
		if err := runGit(context.Background(), e, "", auth, "ls-remote", "--", "https://example.com/r.git"); err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(filepath.Join(out, "env"))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(b), "GIT_ALLOW_PROTOCOL=https:http:ssh:git\n") {
			t.Fatalf("git ran without the protocol allowlist (auth %q):\n%s", auth, b)
		}
	}
}

// git runs as root: root's config, credentials, ssh keys and known hosts must not reach a tenant's clone.
func TestRunGit_runsFromAnEmptyHomeWithoutRootsConfigOrKeys(t *testing.T) {
	out, bin := t.TempDir(), t.TempDir()
	script := "#!/bin/sh\nenv > " + out + "/env\nls -A \"$HOME\" > " + out + "/home\n"
	if err := os.WriteFile(filepath.Join(bin, "git"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	e := &emitter{send: func(*pb.DeployEvent) error { return nil }}
	if err := runGit(context.Background(), e, "", "", "ls-remote", "--", "git@example.com:r.git"); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(filepath.Join(out, "env"))
	env := map[string]string{}
	for _, line := range strings.Split(string(b), "\n") {
		if k, v, ok := strings.Cut(line, "="); ok {
			env[k] = v
		}
	}
	home := env["HOME"]
	if home == "" || home == os.Getenv("HOME") {
		t.Fatalf("git ran with HOME %q", home)
	}
	if listed, _ := os.ReadFile(filepath.Join(out, "home")); len(listed) != 0 {
		t.Fatalf("git's home was not empty: %q", listed)
	}
	if _, err := os.Stat(home); !os.IsNotExist(err) {
		t.Fatalf("git's home %s was left behind (%v)", home, err)
	}
	if env["GIT_CONFIG_NOSYSTEM"] != "1" || env["GIT_CONFIG_GLOBAL"] != "/dev/null" || env["GIT_TERMINAL_PROMPT"] != "0" {
		t.Fatalf("git could read the server's own config:\n%s", b)
	}
	ssh := env["GIT_SSH_COMMAND"]
	for _, want := range []string{"-F /dev/null", "IdentitiesOnly=yes", "IdentityFile=" + filepath.Join(home, "no-key"),
		"BatchMode=yes", "StrictHostKeyChecking=accept-new", "UserKnownHostsFile=" + filepath.Join(home, "known_hosts")} {
		if !strings.Contains(ssh, want) {
			t.Fatalf("GIT_SSH_COMMAND %q lacks %q", ssh, want)
		}
	}
}

func TestSubmoduleURLStaysOnTheRepositoryHost(t *testing.T) {
	parent, _ := url.Parse("https://github.com/rustdesk/rustdesk-server")
	for raw, want := range map[string]string{
		"https://github.com/rustdesk/hbb_common":   "https://github.com/rustdesk/hbb_common",
		"../hbb_common.git":                        "https://github.com/rustdesk/hbb_common.git",
		"./libs/x":                                 "https://github.com/rustdesk/rustdesk-server/libs/x",
		"git@github.com:rustdesk/hbb_common.git":   "https://github.com/rustdesk/hbb_common.git",
		"ssh://git@github.com/rustdesk/hbb_common": "https://github.com/rustdesk/hbb_common",
		"https://user:secret@GitHub.com/acme/lib":  "https://github.com/acme/lib",
		"https://evil.example/acme/lib":            "",
		"git@evil.example:acme/lib.git":            "",
		"file:///etc":                              "",
		"/srv/git/lib":                             "",
		"ext::sh -c touch% /tmp/x":                 "",
		"http://github.com/acme/lib":               "",
		"https://github.com.evil.example/acme/lib": "",
	} {
		got, ok := submoduleURL(parent, raw)
		if (want == "") != !ok || got != want {
			t.Errorf("%q: got %q (%v), want %q", raw, got, ok, want)
		}
	}
}

// A submodule is checked out, nested ones too, and one that points to another server stops the clone.
func TestMaterializeGitChecksOutSubmodules(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not available")
	}
	root := t.TempDir()
	git := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-c", "protocol.file.allow=always"}, args...)...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t",
			"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	repo := func(name, file string) string {
		dir := filepath.Join(root, name)
		_ = os.MkdirAll(dir, 0o755)
		git(dir, "init", "-q", "-b", "main", ".")
		_ = os.WriteFile(filepath.Join(dir, file), []byte(name+"\n"), 0o644)
		git(dir, "add", "-A")
		git(dir, "commit", "-qm", name)
		return dir
	}
	repo("nested", "nested.txt")
	lib := repo("lib", "lib.txt")
	git(lib, "submodule", "add", "-q", "../nested", "deps/nested")
	git(lib, "commit", "-qm", "nested")
	app := repo("app", "app.txt")
	git(app, "submodule", "add", "-q", "../lib", "libs/lib")
	git(app, "commit", "-qm", "lib")

	allowFileGit(t)
	s := &Service{buildTmpDir: t.TempDir()}
	e := &emitter{send: func(*pb.DeployEvent) error { return nil }}
	g := &pb.GitSource{Url: "file://" + app, Branch: "main", Submodules: true}
	dir, _, cleanup, err := s.materializeGit(context.Background(), g, "app", e)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	for _, f := range []string{"libs/lib/lib.txt", "libs/lib/deps/nested/nested.txt"} {
		if _, err := os.Stat(filepath.Join(dir, f)); err != nil {
			t.Errorf("%s was not checked out: %v", f, err)
		}
	}

	git(app, "config", "-f", ".gitmodules", "submodule.libs/lib.url", "https://evil.example/lib")
	git(app, "commit", "-qam", "elsewhere")
	if _, _, _, err := s.materializeGit(context.Background(), g, "app", e); err == nil || !strings.Contains(err.Error(), "only from the repository's own server") {
		t.Fatalf("a submodule on another server was cloned: %v", err)
	}
}

func TestRunGitScopedSendsTheCredentialOnlyToItsHost(t *testing.T) {
	out, bin := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "git"), []byte("#!/bin/sh\nenv > "+out+"/env\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	e := &emitter{send: func(*pb.DeployEvent) error { return nil }}
	if err := runGitScoped(context.Background(), e, "", "https://github.com/", "Authorization: Basic eDp5", "submodule", "update"); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(filepath.Join(out, "env"))
	if !strings.Contains(string(b), "GIT_CONFIG_KEY_0=http.https://github.com/.extraHeader\n") {
		t.Fatalf("the credential is not scoped to the repository's host:\n%s", b)
	}
	if !containsString(Capabilities, "git.submodules") {
		t.Error(`Capabilities must advertise "git.submodules"`)
	}
}

// A URL Go cannot read may still carry a password: it is neither logged, nor in an error, nor cloned.
func TestMaterializeGitNeverShowsAnUnreadableURL(t *testing.T) {
	raw := "https://user:pa%zzss@github.com/acme/app.git"
	if clone, display, _ := authenticatedURL(raw, ""); clone != "" || display != "" {
		t.Fatalf("an unreadable URL was kept: clone=%q display=%q", clone, display)
	}
	if clone, display, _ := authenticatedURL("git@github.com:acme/app.git", ""); clone != "git@github.com:acme/app.git" || display != "github.com:acme/app.git" {
		t.Fatalf("ssh's scp form: clone=%q display=%q", clone, display)
	}
	var logged []string
	e := &emitter{send: func(ev *pb.DeployEvent) error { logged = append(logged, ev.String()); return nil }}
	s := &Service{buildTmpDir: t.TempDir()}
	_, _, _, err := s.materializeGit(context.Background(), &pb.GitSource{Url: raw}, "deplo-agent-test-git", e)
	if err == nil || strings.Contains(err.Error(), "pa%zzss") || strings.Contains(strings.Join(logged, "\n"), "pa%zzss") {
		t.Fatalf("err=%v log=%q", err, logged)
	}
}
