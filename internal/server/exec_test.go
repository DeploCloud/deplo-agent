package server

import (
	"context"
	"os"
	osexec "os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

func TestSplitArgv(t *testing.T) {
	cases := []struct {
		in   string
		want []string
	}{
		{"", []string{}},
		{"ls", []string{"ls"}},
		{"ls -la /tmp", []string{"ls", "-la", "/tmp"}},
		{`echo "hello world"`, []string{"echo", "hello world"}},
		{`echo 'single quoted'`, []string{"echo", "single quoted"}},
		{`cat "a b" 'c d'`, []string{"cat", "a b", "c d"}},
		{"  spaced   out  ", []string{"spaced", "out"}},
		{"tab\tsep", []string{"tab", "sep"}},
		{`mix"ed"quotes`, []string{"mixedquotes"}},
	}
	for _, c := range cases {
		got := splitArgv(c.in)
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("splitArgv(%q) = %#v, want %#v", c.in, got, c.want)
		}
	}
}

func TestIsDockerLevelStderr(t *testing.T) {
	dockerLevel := []string{
		"Error response from daemon: No such container: deplo-foo",
		"OCI runtime exec failed: exec failed: unable to start container process: exec: \"sh\": executable file not found in $PATH",
		"Cannot connect to the Docker daemon at unix:///var/run/docker.sock.",
		"Error response from daemon: Container deplo-x is not running",
		"cannot exec in a stopped state",
	}
	for _, s := range dockerLevel {
		if !isDockerLevelStderr(s) {
			t.Errorf("isDockerLevelStderr(%q) = false, want true", s)
		}
	}

	guest := []string{
		"sh: gtrger: not found",
		"bash: command-not-here: command not found",
		"ls: cannot access '/nope': No such file or directory",
		"",
		"permission denied",
	}
	for _, s := range guest {
		if isDockerLevelStderr(s) {
			t.Errorf("isDockerLevelStderr(%q) = true, want false (guest output)", s)
		}
	}
}

// A console command that floods its output must not make the agent buffer all of it.
func TestExecKeepsOnlyTheTailOfAFlood(t *testing.T) {
	bin := t.TempDir()
	script := `#!/bin/sh
case "$1" in
inspect) echo prj_deplo-agent-test; exit 0 ;;
exec) case "$*" in *"-c :") exit 0 ;; esac
	head -c 3000000 /dev/zero | tr '\0' x; echo END
	head -c 3000000 /dev/zero | tr '\0' y >&2; echo ERREND >&2
	exit 3 ;;
esac
exit 0
`
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))

	res, err := (&Service{}).Exec(context.Background(), &pb.ExecRequest{
		Container: "deplo-agent-test-exec-flood", ProjectId: "prj_deplo-agent-test", Command: "yes",
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.GetCode() != 3 {
		t.Fatalf("code = %d, want 3", res.GetCode())
	}
	for name, out := range map[string]string{"stdout": res.GetStdout(), "stderr": res.GetStderr()} {
		if len(out) > execOutputTailBytes+256 {
			t.Errorf("%s kept %d bytes, want at most the %d-byte tail", name, len(out), execOutputTailBytes)
		}
		if !strings.Contains(out, "earlier output trimmed") || !strings.HasSuffix(out, "END\n") {
			t.Errorf("%s must keep the end and say it was trimmed", name)
		}
	}
}

// A console command the caller gave up on must not keep running in the container.
func TestRunExec_anAbandonedCommandDiesWithTheCall(t *testing.T) {
	if _, err := osexec.LookPath("setsid"); err != nil {
		t.Skip("needs setsid")
	}
	pidf := filepath.Join(t.TempDir(), "pid")
	// The command runs outside the docker client's process group, as one in a container does.
	dockerOnPath(t, `setsid sh -c 'echo $$ >`+pidf+`; exec env "$0" sleep 60' "$3" </dev/null >/dev/null 2>&1 &
sleep 60`)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, _ = runExec(ctx, "deplo-agent-test-exec", "sleep", "60")
	b, _ := os.ReadFile(pidf)
	pid := strings.TrimSpace(string(b))
	if pid == "" {
		t.Fatal("the fake docker never started the command")
	}
	if env, err := os.ReadFile("/proc/" + pid + "/environ"); err == nil && len(env) > 0 {
		t.Fatal("the command outlived the call that ran it")
	}
}

// On a busy server the probe times out: a cron job was told its container has no shell, a command ran without one.
func TestShellProbe_noAnswerIsNotNoShell(t *testing.T) {
	was := shellProbeWait
	shellProbeWait = 200 * time.Millisecond
	t.Cleanup(func() { shellProbeWait = was })
	dockerOnPath(t, `case "$*" in inspect*) echo prj_a ;; *" sh -c :"*) sleep 5 ;;
*) echo 'exec: "bash": executable file not found in $PATH' >&2; exit 126 ;; esac`)
	s := newTestService(t)
	if res, err := s.Exec(context.Background(), &pb.ExecRequest{ProjectId: "prj_a", Container: "deplo-slow", Command: "echo $HOME"}); err == nil {
		t.Fatalf("the command ran with no shell: %+v", res)
	}
	for _, shell := range []string{"", "sh"} {
		job, err := s.StartJob(context.Background(), &pb.StartJobRequest{
			ProjectId: "prj_a", Container: "deplo-slow", Shell: shell, Command: "date"})
		if err != nil {
			t.Fatal(err)
		}
		var p *pb.PollJobResponse
		waitWithin(t, 10*time.Second, "the job to end", func() bool {
			p, _ = s.PollJob(context.Background(), &pb.PollJobRequest{JobId: job.GetJobId()})
			return !p.GetRunning()
		})
		if !strings.Contains(p.GetStderr(), "did not answer") {
			t.Fatalf("shell %q: the job says %q", shell, p.GetStderr())
		}
	}
}

// An image with bash and no sh was told it has no shell: the probe stopped at the first one missing.
func TestShellProbe_triesTheNextShellWhenOneIsMissing(t *testing.T) {
	dockerOnPath(t, `case "$*" in *" sh -c :"*)
echo 'OCI runtime exec failed: exec failed: unable to start container process: exec: "sh": executable file not found in $PATH' >&2; exit 126 ;; esac
exit 0`)
	plan, err := resolveShellPlan(t.Context(), "deplo-agent-test-bash-only", "")
	if err != nil || plan.raw() || plan.run[0] != "bash" {
		t.Fatalf("plan = %v (%v), want bash", plan, err)
	}
}
