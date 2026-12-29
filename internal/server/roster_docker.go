package server

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

type rosterPsRow struct {
	ID    string
	Name  string
	State string
}

func listManagedContainers(ctx context.Context) ([]rosterPsRow, error) {
	res, err := dockercli.Run(ctx, 15*time.Second,
		"ps", "-a", "--no-trunc", "--filter", rosterManagedFilter, "--format", "{{json .}}")
	if err != nil {
		return nil, err
	}
	if res.Code != 0 {
		return nil, &rosterCmdError{what: "docker ps", code: res.Code, stderr: strings.TrimSpace(res.Stderr)}
	}
	rows := []rosterPsRow{}
	for _, line := range strings.Split(res.Stdout, "\n") {
		if row, ok := parseRosterPsLine(line); ok {
			rows = append(rows, row)
		}
	}
	return rows, nil
}

type rosterCmdError struct {
	what   string
	code   int
	stderr string
}

func (e *rosterCmdError) Error() string {
	if e.stderr == "" {
		return e.what + " exited " + strconv.Itoa(e.code)
	}
	return e.what + " exited " + strconv.Itoa(e.code) + ": " + e.stderr
}

type rosterDetail struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	ProjectID    string `json:"project"`
	State        string `json:"state"`
	Health       string `json:"health"`
	RestartCount int32  `json:"restartCount"`
	PID          int    `json:"pid"`
}

const rosterInspectTemplate = `{"id":{{json .ID}},` +
	`"name":{{json .Name}},` +
	`"project":{{json (index .Config.Labels "deplo.project")}},` +
	`"state":{{json .State.Status}},` +
	`"health":{{if .State.Health}}{{json .State.Health.Status}}{{else}}""{{end}},` +
	`"restartCount":{{json .RestartCount}},` +
	`"pid":{{json .State.Pid}}}`

func inspectRosterContainers(ctx context.Context, ids []string) (map[string]rosterDetail, error) {
	if len(ids) == 0 {
		return map[string]rosterDetail{}, nil
	}
	args := append([]string{"inspect", "-f", rosterInspectTemplate}, ids...)
	res, err := dockercli.Run(ctx, 20*time.Second, args...)
	if err != nil {
		return nil, err
	}
	out := parseRosterInspectLines(res.Stdout)
	if res.Code != 0 && len(out) == 0 {
		return nil, &rosterCmdError{what: "docker inspect", code: res.Code, stderr: strings.TrimSpace(res.Stderr)}
	}
	return out, nil
}

func parseRosterPsLine(line string) (rosterPsRow, bool) {
	line = strings.TrimSpace(line)
	if line == "" {
		return rosterPsRow{}, false
	}
	var raw struct {
		ID    string `json:"ID"`
		Names string `json:"Names"`
		State string `json:"State"`
	}
	if err := json.Unmarshal([]byte(line), &raw); err != nil {
		return rosterPsRow{}, false
	}
	if raw.ID == "" {
		return rosterPsRow{}, false
	}
	name := raw.Names
	if i := strings.IndexByte(name, ','); i >= 0 {
		name = name[:i]
	}
	return rosterPsRow{ID: raw.ID, Name: strings.TrimSpace(name), State: raw.State}, true
}

func parseRosterInspectLines(stdout string) map[string]rosterDetail {
	out := map[string]rosterDetail{}
	for _, line := range strings.Split(stdout, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var d rosterDetail
		if err := json.Unmarshal([]byte(line), &d); err != nil {
			continue
		}
		if d.ID == "" {
			continue
		}
		d.Name = strings.TrimPrefix(d.Name, "/")
		out[d.ID] = d
	}
	return out
}

type dockerEvent struct {
	Action  string
	ID      string
	Managed bool
}

func parseEventLine(line string) (dockerEvent, bool) {
	line = strings.TrimSpace(line)
	if line == "" {
		return dockerEvent{}, false
	}
	var raw struct {
		Type  string `json:"Type"`
		Act   string `json:"Action"`
		Actor struct {
			ID         string            `json:"ID"`
			Attributes map[string]string `json:"Attributes"`
		} `json:"Actor"`
		// The legacy top-level shape docker still emits alongside the typed one.
		LegacyID     string `json:"id"`
		LegacyStatus string `json:"status"`
	}
	if err := json.Unmarshal([]byte(line), &raw); err != nil {
		return dockerEvent{}, false
	}
	if raw.Type != "" && raw.Type != "container" {
		return dockerEvent{}, false
	}
	action := raw.Act
	if action == "" {
		action = raw.LegacyStatus
	}
	if i := strings.IndexByte(action, ':'); i >= 0 {
		action = strings.TrimSpace(action[:i])
	}
	if !isChurnAction(action) && action != "oom" {
		return dockerEvent{}, false
	}
	id := raw.Actor.ID
	if id == "" {
		id = raw.LegacyID
	}
	if id == "" {
		return dockerEvent{}, false
	}
	return dockerEvent{
		Action:  action,
		ID:      id,
		Managed: raw.Actor.Attributes["deplo.managed"] == "true",
	}, true
}

func isChurnAction(action string) bool {
	switch action {
	case "start", "die", "destroy":
		return true
	}
	return false
}

func buildRosterEntries(rows []rosterPsRow, details map[string]rosterDetail, cgroups map[string]string) []rosterEntry {
	entries := make([]rosterEntry, 0, len(rows))
	for _, row := range rows {
		d, ok := details[row.ID]
		e := rosterEntry{
			ID:         row.ID,
			Name:       row.Name,
			State:      row.State,
			CgroupPath: cgroups[row.ID],
		}
		if ok {
			e.ProjectID = d.ProjectID
			e.Health = d.Health
			e.RestartCount = d.RestartCount
			e.PID = d.PID
			if d.State != "" {
				e.State = d.State
			}
			if d.Name != "" {
				e.Name = d.Name
			}
		}
		if e.State != "running" {
			e.PID = 0
			e.CgroupPath = ""
		}
		entries = append(entries, e)
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Name != entries[j].Name {
			return entries[i].Name < entries[j].Name
		}
		return entries[i].ID < entries[j].ID
	})
	return entries
}

func cgroupPathForPID(procRoot, cgroupRoot string, pid int) string {
	if pid <= 0 {
		return ""
	}
	b, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(pid), "cgroup"))
	if err != nil {
		return ""
	}
	rel := parseCgroupV2Path(string(b))
	if rel == "" {
		return ""
	}
	path := filepath.Join(cgroupRoot, rel)
	if _, err := os.Stat(path); err != nil {
		return ""
	}
	return path
}

func parseCgroupV2Path(content string) string {
	for _, line := range strings.Split(content, "\n") {
		line = strings.TrimSpace(line)
		rel, ok := strings.CutPrefix(line, "0::")
		if !ok {
			continue
		}
		if rel == "" || rel == "/" || !strings.HasPrefix(rel, "/") {
			return ""
		}
		return rel
	}
	return ""
}
