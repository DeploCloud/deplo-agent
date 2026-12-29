package dockercli

import (
	"context"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/pace"
)

// LineFn receives one line of merged stdout+stderr as a build/run stream.
type LineFn func(line string)

// Stream runs `docker <args>` and forwards each line of merged stdout+stderr to onLine as it is produced (the live build/clone log), returning the exit code.
func Stream(ctx context.Context, timeout time.Duration, onLine LineFn, input string, args ...string) (int, error) {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	defer forgetAfter(args)
	args, cleanup := ephemeral(args)
	defer cleanupIfCancelled(cctx, cleanup)
	cmd := Command(cctx, "docker", args...)
	cmd.Env = scopedEnv(nil)
	return streamCmd(cctx, timeout, onLine, input, cmd)
}

// StreamEnv is Stream with extra "KEY=VALUE" environment entries layered on top of the agent's own env (e.g.
func StreamEnv(ctx context.Context, timeout time.Duration, onLine LineFn, extraEnv []string, args ...string) (int, error) {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	defer forgetAfter(args)
	args, cleanup := ephemeral(args)
	defer cleanupIfCancelled(cctx, cleanup)
	cmd := Command(cctx, "docker", args...)
	cmd.Env = scopedEnv(extraEnv)
	return streamCmd(cctx, timeout, onLine, "", cmd)
}

// SpawnEnv runs an ARBITRARY host binary (not docker) and streams its merged output, with extra "KEY=VALUE" env entries layered on top of the agent's own env - e.g.
func SpawnEnv(ctx context.Context, timeout time.Duration, onLine LineFn, extraEnv []string, name string, args ...string) (int, error) {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := Command(cctx, name, args...)
	cmd.Env = scopedEnv(extraEnv)
	return streamCmd(cctx, timeout, onLine, "", cmd)
}

// StreamPipes runs docker with stdout and stderr each copied straight into a writer - no line scanner in the way, so a single line longer than a scanner buffer (a 9 MB JSON dump on stderr) cannot stall the process on a full pipe.
func StreamPipes(ctx context.Context, timeout time.Duration, stdout, stderr io.Writer, extraEnv []string, args ...string) (int, error) {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	defer forgetAfter(args)
	cmd := Command(cctx, "docker", args...)
	cmd.Env = scopedEnv(extraEnv)
	return runPipes(cctx, timeout, cmd, stdout, stderr, redactArgs(args))
}

func runPipes(cctx context.Context, timeout time.Duration, cmd *exec.Cmd, stdout, stderr io.Writer, label string) (int, error) {
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		return -1, fmt.Errorf("docker %s: %w", label, err)
	}
	return exitStatus(cctx, cmd.Wait(), timeout, "docker "+label)
}

func streamCmd(cctx context.Context, timeout time.Duration, onLine LineFn, input string, cmd *exec.Cmd) (int, error) {
	label := strings.Join(cmd.Args, " ")
	if input != "" {
		cmd.Stdin = strings.NewReader(input)
	}
	err := RunLines(cctx, cmd, onLine)
	if err != nil && cmd.Process == nil {
		return -1, fmt.Errorf("%s: %w", label, err)
	}
	return exitStatus(cctx, err, timeout, label)
}

// timeoutError reads like the plain message but answers errors.Is(err, context.DeadlineExceeded).
type timeoutError struct{ msg string }

func (e timeoutError) Error() string { return e.msg }

func (e timeoutError) Unwrap() error { return context.DeadlineExceeded }

func timedOut(label string, timeout time.Duration) error {
	return timeoutError{fmt.Sprintf("%s timed out after %s", label, timeout)}
}

func exitStatus(cctx context.Context, err error, timeout time.Duration, label string) (int, error) {
	if err == nil {
		return 0, nil
	}
	if cctx.Err() == context.DeadlineExceeded {
		return -1, timedOut(label, timeout)
	}
	if cctx.Err() == context.Canceled {
		return -1, fmt.Errorf("%s canceled", label)
	}
	if ee, ok := err.(*exec.ExitError); ok && ee.ProcessState.Exited() {
		return ee.ExitCode(), nil
	}
	return -1, err
}

// PipeOut runs `docker <args>` and copies the child's RAW stdout into `dst` (bytes, not lines) while collecting stderr for diagnostics - for piping a dump tool's output (`docker exec <c> pg_dump …`) straight into the gzip→S3 pipeline with no temp file.
func PipeOut(ctx context.Context, timeout time.Duration, dst io.Writer, extraEnv []string, args ...string) (int, error) {
	return pipe(ctx, timeout, nil, dst, extraEnv, args)
}

// PipeIn runs `docker <args>` feeding `src` to the child's stdin (the restore direction: a decompressed dump streamed into `docker exec -i <c> psql …`), collecting stderr.
func PipeIn(ctx context.Context, timeout time.Duration, src io.Reader, extraEnv []string, args ...string) (int, error) {
	return pipe(ctx, timeout, src, nil, extraEnv, args)
}

// PipeThrough runs `docker <args>` with `src` on the child's stdin and its RAW stdout copied into `dst`.
func PipeThrough(ctx context.Context, timeout time.Duration, src io.Reader, dst io.Writer, extraEnv []string, args ...string) (int, error) {
	return pipe(ctx, timeout, src, dst, extraEnv, args)
}

const pipeStderrMax = 64 << 10

func pipe(ctx context.Context, timeout time.Duration, src io.Reader, dst io.Writer, extraEnv []string, args []string) (int, error) {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	defer forgetAfter(args)
	args, cleanup := ephemeral(args)
	defer cleanupIfCancelled(cctx, cleanup)
	cmd := Command(cctx, "docker", args...)
	cmd.Env = scopedEnv(extraEnv)
	// A source stuck in Read would otherwise keep Wait from returning after the kill.
	cmd.WaitDelay = WaitDelay
	// A dump tool can write to stderr without end: the error keeps its last lines.
	errb := NewTailBuf(pipeStderrMax)
	// What a pipe carries is a copy, a backup or a restore: it runs last (deplo ADR-0043).
	if src != nil {
		cmd.Stdin = pace.Reader(src)
	}
	if dst != nil {
		cmd.Stdout = pace.Writer(dst)
	}
	cmd.Stderr = errb
	err := cmd.Run()
	if err != nil {
		label := redactArgs(args)
		if cctx.Err() == context.DeadlineExceeded {
			return -1, timedOut("docker "+label, timeout)
		}
		if ee, ok := err.(*exec.ExitError); ok && ee.ProcessState.Exited() {
			return ee.ExitCode(), fmt.Errorf("docker %s exited %d: %s", label, ee.ExitCode(), strings.TrimSpace(errb.String()))
		}
		return -1, fmt.Errorf("docker %s failed: %w (%s)", label, err, strings.TrimSpace(errb.String()))
	}
	return 0, nil
}
