package server

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// .ID keeps docker on its typed view; .Id switches it to the raw map, where a container with no
// health check has no Health key and the whole inspect fails.
const readyInspectTemplate = `{"id":{{json .ID}},"name":{{json .Name}},` +
	`"service":{{json (index .Config.Labels "com.docker.compose.service")}},` +
	`"project":{{json (index .Config.Labels "com.docker.compose.project")}},` +
	`"slug":{{json (index .Config.Labels "deplo.slug")}},` +
	`"status":{{json .State.Status}},"restarts":{{json .RestartCount}},"created":{{json .Created}},` +
	`"startedAt":{{json .State.StartedAt}},"pid":{{json .State.Pid}},` +
	`"exitCode":{{json .State.ExitCode}},"oomKilled":{{json .State.OOMKilled}},` +
	`"health":{{if .State.Health}}{{json .State.Health.Status}}{{else}}""{{end}},` +
	`"healthTest":{{if .Config.Healthcheck}}{{json .Config.Healthcheck.Test}}{{else}}null{{end}},` +
	`"restartPolicy":{{json .HostConfig.RestartPolicy.Name}},` +
	`"ip":"{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}"}`

// waitReady holds the deploy until every container has stayed up through the settle window and
// the app listens where it is routed, failing fast on a restart, an exit or a failing health check.
// container is the single image's container; a stack watches every container of its slug.
func (s *Service) waitReady(ctx context.Context, req *pb.DeployRequest, container string, stack bool, since time.Time, commitSha string, e *emitter) *pb.DeployResult {
	return s.waitReadyWith(ctx, req, stack, since, commitSha, e, func() []readySample {
		return samplesToJudge(sampleReady(ctx, req.GetSlug(), container, stack), stack)
	})
}

// samplesToJudge drops what a deploy does not wait for. An image's container is named, its
// stand-in included; a stack's stand-in carries its slug too, judged before the live stack was touched.
func samplesToJudge(samples []readySample, stack bool) []readySample {
	if !stack {
		return samples
	}
	return slices.DeleteFunc(samples, readySample.standIn)
}

// waitReadyWith is waitReady over whatever containers sample returns.
func (s *Service) waitReadyWith(ctx context.Context, req *pb.DeployRequest, stack bool, since time.Time, commitSha string, e *emitter, sample func() []readySample) *pb.DeployResult {
	ready := req.GetReady()
	rc := newReadyCheck(ready.GetPort(), ready.GetPortRequired(), ready.GetService(), stack)
	rc.since = since
	rc.speaksHTTP = speaksHTTP
	timeout := time.Duration(req.GetReadyTimeoutMs()) * time.Millisecond
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	e.log("info", "Waiting for the app to start and stay up…")
	deadline := time.Now().Add(timeout)
	for {
		v := rc.observe(time.Now(), sample())
		if !v.done && !time.Now().Before(deadline) {
			v = rc.expire(v)
		}
		if v.done {
			return s.reportReady(ctx, rc, v, commitSha, e)
		}
		select {
		case <-ctx.Done():
			return &pb.DeployResult{Error: "the deploy was canceled while the app was starting", CommitSha: commitSha}
		case <-time.After(readyPoll):
		}
	}
}

const readyPoll = 500 * time.Millisecond

func (s *Service) reportReady(ctx context.Context, rc *readyCheck, v readyVerdict, commitSha string, e *emitter) *pb.DeployResult {
	res := &pb.DeployResult{Ready: v.ok, CommitSha: commitSha, ListeningPorts: v.listening}
	if !v.ok {
		res.Error = v.err
		if v.culprit != "" {
			lines := containerLogTail(ctx, v.culprit, 40)
			if len(lines) == 0 {
				e.log("warn", "It printed nothing before it stopped")
			} else {
				e.log("warn", "The last lines it printed:")
			}
			for _, l := range lines {
				e.log("info", l)
			}
			if hint := failureHint(v, lines); hint != "" {
				res.Error += ". " + hint
			}
		}
		return res
	}
	switch {
	case v.observed > 0:
		res.ObservedPort = v.observed
		e.log("warn", fmt.Sprintf("It listens on %s, not on port %d", portList(v.listening), rc.port))
	case v.note != "":
		e.log("warn", v.note)
	case len(v.listening) > 0:
		e.log("info", "Up and listening on "+portList(v.listening))
	default:
		e.log("info", "Up")
	}
	return res
}

func portList(ports []int32) string {
	s := make([]string, len(ports))
	for i, p := range ports {
		s[i] = strconv.Itoa(int(p))
	}
	if len(s) == 1 {
		return "port " + s[0]
	}
	return "ports " + strings.Join(s, ", ")
}

// failureHint is what to change after a failed start: the cause its output names, or a start that ends on success.
func failureHint(v readyVerdict, lines []string) string {
	if hint := startHint(v.exitCode, lines); hint != "" {
		return hint
	}
	if strings.HasSuffix(v.err, "(exit code 0)") {
		return "It finishes right after it starts instead of running a server: the Start command in " +
			"Settings -> Build & output must start one that keeps running"
	}
	return ""
}

// startHint names the usual cause of a start that failed at once: a program or a script missing from the image.
func startHint(exitCode int, lines []string) string {
	joined := strings.Join(lines, "\n")
	text := strings.ToLower(joined)
	if exitCode == 127 || strings.Contains(text, "command not found") || strings.Contains(text, "executable file not found") {
		return "The start command runs a program that is not in the image: check the Start command in Settings -> Build & output."
	}
	if m := pyModuleMissing.FindStringSubmatch(joined); m != nil {
		mod, _, _ := strings.Cut(m[1], ".")
		if mod == "pkg_resources" {
			return "An old package still needs setuptools, which new Python versions no longer include: add setuptools " +
				"to requirements.txt, or update that package."
		}
		return "The app imports " + mod + ", which is not installed: add it to requirements.txt if it is a package, " +
			"or check the Start command in Settings -> Build & output."
	}
	for _, re := range missingStart {
		m := re.FindStringSubmatch(joined)
		switch {
		case m == nil:
			continue
		case !strings.Contains(m[1], "/"):
			return "The app runs " + m[1] + ", a program its image does not have: add the package that provides it " +
				"(for a Railpack build, list it in RAILPACK_DEPLOY_APT_PACKAGES), or change the Start command in Settings -> Build & output."
		default:
			return "The start command runs " + strings.TrimPrefix(m[1], "/app/") + ", which is not in the app: check the Start command in Settings -> Build & output."
		}
	}
	return ""
}

var pyModuleMissing = regexp.MustCompile(`ModuleNotFoundError: No module named '([A-Za-z0-9_.]+)'`)

// What Node, Python, bash and dash print for a start script or program that is not there (Railpack builds into /app).
var missingStart = []*regexp.Regexp{
	regexp.MustCompile(`(?:Cannot find module|can't open file) '(/app/[^']+)'`),
	regexp.MustCompile(`/bin/(?:ba)?sh: (?:line \d+: )?(\S+): No such file or directory`),
	regexp.MustCompile(`\bsh: \d+: (\S+): not found`),
}

// sampleReady inspects the app's container, or every container of its stack.
func sampleReady(ctx context.Context, slug, container string, stack bool) []readySample {
	targets := []string{container}
	if stack {
		res, err := dockercli.Run(ctx, 15*time.Second, "ps", "-aq", "--filter", "label=deplo.slug="+slug)
		if err != nil || res.Code != 0 {
			return nil
		}
		if targets = splitLines(res.Stdout); len(targets) == 0 {
			return nil
		}
	}
	res, err := dockercli.Run(ctx, 15*time.Second, append([]string{"inspect", "-f", readyInspectTemplate}, targets...)...)
	if err != nil {
		return nil
	}
	return parseReadySamples(res.Stdout)
}

// sampleApps samples every app's containers with one question to Docker, by slug. nil when Docker did not answer it.
func sampleApps(ctx context.Context) map[string][]readySample {
	res, err := dockercli.Run(ctx, 15*time.Second, "ps", "-aq", "--filter", "label=deplo.slug")
	if err != nil || res.Code != 0 {
		return nil
	}
	out := map[string][]readySample{}
	ids := splitLines(res.Stdout)
	if len(ids) == 0 {
		return out
	}
	// A container gone since the listing fails the call and leaves the others' rows. A call cut short by its deadline
	// (one container Docker hangs on) says nothing about any app.
	res, err = dockercli.Run(ctx, 15*time.Second, append([]string{"inspect", "-f", readyInspectTemplate}, ids...)...)
	if err != nil || res.Code < 0 {
		return nil
	}
	for _, c := range parseSamples(res.Stdout) {
		out[c.slug] = append(out[c.slug], c)
	}
	return out
}

// sampleProject inspects every container of a compose project: the copies of a replicated app.
func sampleProject(ctx context.Context, project string) []readySample {
	res, err := dockercli.Run(ctx, 15*time.Second, "ps", "-aq", "--filter", "label=com.docker.compose.project="+project)
	if err != nil || res.Code != 0 {
		return nil
	}
	targets := splitLines(res.Stdout)
	if len(targets) == 0 {
		return nil
	}
	res, err = dockercli.Run(ctx, 15*time.Second, append([]string{"inspect", "-f", readyInspectTemplate}, targets...)...)
	if err != nil {
		return nil
	}
	return parseReadySamples(res.Stdout)
}

// parseReadySamples adds what each running container listens on.
func parseReadySamples(out string) []readySample {
	samples := parseSamples(out)
	for i, c := range samples {
		if c.status == "running" {
			samples[i].listeners = containerListeners(c.pid)
		}
	}
	return samples
}

func parseSamples(out string) []readySample {
	var samples []readySample
	for _, line := range splitLines(out) {
		var raw struct {
			ID, Name, Service, Project, Slug, Status, Created, StartedAt, Health, RestartPolicy, IP string
			Restarts, Pid, ExitCode                                                                 int
			OOMKilled                                                                               bool
			HealthTest                                                                              []string
		}
		if json.Unmarshal([]byte(line), &raw) != nil || raw.ID == "" {
			continue
		}
		created, _ := parseDockerTime(raw.Created)
		started, _ := parseDockerTime(raw.StartedAt)
		if started.Year() <= 1 {
			started = time.Time{}
		}
		c := readySample{id: raw.ID, name: strings.TrimPrefix(raw.Name, "/"), service: raw.Service, project: raw.Project, slug: raw.Slug, status: raw.Status,
			restarts: raw.Restarts, created: created, startedAt: started, pid: raw.Pid, exitCode: raw.ExitCode,
			oomKilled: raw.OOMKilled, health: raw.Health, probePort: probedPort(raw.HealthTest), restartPolicy: raw.RestartPolicy}
		if ips := strings.Fields(raw.IP); len(ips) > 0 {
			c.ip = ips[0]
		}
		samples = append(samples, c)
	}
	return samples
}

// containerLogTail is the last n lines a container printed, stdout and stderr together.
func containerLogTail(ctx context.Context, id string, n int) []string {
	cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	tail := &lineTail{max: n}
	cmd := dockercli.Command(cctx, "docker", "logs", "--tail", strconv.Itoa(n), id)
	_ = dockercli.RunLines(cctx, cmd, func(l string) {
		if r := []rune(l); len(r) > 2000 {
			l = string(r[:2000])
		}
		tail.add(l)
	})
	return tail.lines
}
