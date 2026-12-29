package dockercli

import (
	"context"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"time"
)

// Result is what a finished docker command printed and its exit code.
type Result struct {
	Stdout string
	Stderr string
	Code   int
}

// Run runs `docker <args>` with a timeout, capturing output. A read Deplo's agent asks again within the read
// cache's time, with nothing changed since by this agent, is answered from it.
func Run(ctx context.Context, timeout time.Duration, args ...string) (Result, error) {
	if !cacheable(args) {
		return capture(ctx, timeout, nil, false, &strings.Builder{}, &strings.Builder{}, args...)
	}
	key := strings.Join(args, "\x00")
	reads.Lock()
	ttl, gen := reads.ttl, reads.gen
	c, ok := reads.at[key]
	reads.Unlock()
	if ok && ttl > 0 && c.gen == gen && time.Since(c.at) < ttl {
		return c.res, nil
	}
	res, err := capture(ctx, timeout, nil, false, &strings.Builder{}, &strings.Builder{}, args...)
	// A read that was killed says nothing about Docker, and the next caller must ask for itself.
	if err == nil && res.Code >= 0 && ttl > 0 {
		reads.Lock()
		if reads.gen == gen {
			if len(reads.at) > 1024 {
				clear(reads.at)
			}
			reads.at[key] = cachedRead{res: res, at: time.Now(), gen: gen}
		}
		reads.Unlock()
	}
	return res, err
}

// RunTail is Run keeping only the last max bytes of each stream, for output a container controls.
func RunTail(ctx context.Context, timeout time.Duration, max int, args ...string) (Result, error) {
	return capture(ctx, timeout, nil, false, NewTailBuf(max), NewTailBuf(max), args...)
}

// RunEnvTail is RunTail with RunEnv's extra env, for a secret a container's own tool reads.
func RunEnvTail(ctx context.Context, timeout time.Duration, max int, extraEnv []string, args ...string) (Result, error) {
	return capture(ctx, timeout, extraEnv, true, NewTailBuf(max), NewTailBuf(max), args...)
}

// RunEnv is Run with extraEnv ("KEY=VALUE") for the docker process, and with secrets masked in its error.
func RunEnv(ctx context.Context, timeout time.Duration, extraEnv []string, args ...string) (Result, error) {
	return capture(ctx, timeout, extraEnv, true, &strings.Builder{}, &strings.Builder{}, args...)
}

type stringWriter interface {
	io.Writer
	String() string
}

func capture(ctx context.Context, timeout time.Duration, extraEnv []string, redact bool, out, errb stringWriter, args ...string) (Result, error) {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	defer forgetAfter(args)
	marked, cleanup := ephemeral(args)
	defer cleanupIfCancelled(cctx, cleanup)
	cmd := Command(cctx, "docker", marked...)
	cmd.Env = scopedEnv(extraEnv)
	cmd.Stdout = out
	cmd.Stderr = errb
	err := cmd.Run()
	res := Result{Stdout: out.String(), Stderr: strings.ToValidUTF8(errb.String(), "\uFFFD")}
	if err == nil {
		return res, nil
	}
	if ee, ok := err.(*exec.ExitError); ok {
		res.Code = ee.ExitCode()
		return res, nil
	}
	label := strings.Join(args, " ")
	if redact {
		label = redactArgs(args)
	}
	return res, fmt.Errorf("docker %s failed: %w (%s)", label, err, errb.String())
}

func redactArgs(args []string) string {
	out := make([]string, len(args))
	maskNext := false
	for i, a := range args {
		if maskNext {
			out[i] = "***"
			maskNext = false
			continue
		}
		if strings.Contains(a, "\n") {
			out[i] = "<script>"
			continue
		}
		if k, _, ok := strings.Cut(a, "="); ok && a != k+"=" && looksSecretKey(k) {
			out[i] = k + "=***"
			continue
		}
		switch a {
		case "-a", "-p", "--password":
			out[i] = a
			maskNext = true
		default:
			out[i] = a
		}
	}
	return strings.Join(out, " ")
}

func looksSecretKey(k string) bool {
	k = strings.ToUpper(k)
	return k == "PGPASSWORD" || k == "MYSQL_PWD" || k == "REDISCLI_AUTH" ||
		k == "MONGODB_PASSWORD" || strings.Contains(k, "PASSWORD") || strings.Contains(k, "SECRET")
}
