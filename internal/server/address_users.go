package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

const publisherFormat = `{"name":{{json .Name}},"status":{{json .State.Status}},"error":{{json .State.Error}},` +
	`"exit":{{.State.ExitCode}},"restart":{{json .HostConfig.RestartPolicy.Name}},` +
	`"ports":{{json .HostConfig.PortBindings}},"owner":{{json (index .Config.Labels "deplo.project")}}}`

type publisher struct {
	Name, Status, Error, Restart, Owner string
	Exit                                int
	Ports                               map[string][]struct{ HostIp string }
}

// up says whether the container runs, or comes back with no one asking: a stop holds it, except under `always`, and
// a port or a network Docker could not give it at boot is tried again at the next one.
func (p publisher) up() bool {
	switch p.Status {
	case "running", "restarting", "paused":
		return true
	case "created":
		return false
	}
	switch p.Restart {
	case "always":
		return true
	case "unless-stopped":
		return p.Error != ""
	case "on-failure":
		// 137 and 143 are how a stop ends it.
		return p.Error != "" || !slices.Contains([]int{0, 137, 143}, p.Exit)
	}
	return false
}

func sameAddress(raw string, a netip.Addr) bool {
	got, err := netip.ParseAddr(raw)
	return err == nil && got.Unmap() == a
}

func (s *Service) AddressUsers(ctx context.Context, req *pb.AddressUsersRequest) (*pb.AddressUsersResponse, error) {
	a, err := parseHostAddress(req.GetAddress())
	if err != nil {
		return nil, err
	}
	out := &pb.AddressUsersResponse{}
	// Before the containers: one that ends meanwhile has its containers up by the time they are listed.
	out.Deploys = s.deploysNaming(a)
	if out.Containers, err = publishersOn(ctx, a); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if out.Networks, err = s.networksLeavingFrom(ctx, a); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return out, nil
}

func (s *Service) deploysNaming(a netip.Addr) []*pb.AddressUser {
	s.mu.Lock()
	defer s.mu.Unlock()
	var on []*pb.AddressUser
	for _, f := range s.deploys {
		f.mu.Lock()
		done := f.done
		f.mu.Unlock()
		if !done && slices.ContainsFunc(f.stacks, func(y string) bool { return names(y, a) }) {
			on = append(on, &pb.AddressUser{Name: "deplo-" + f.slug, Owner: f.project})
		}
	}
	return on
}

// names says whether the text writes the address, and not a longer one that holds it.
func names(text string, a netip.Addr) bool {
	want, part := a.String(), "0123456789."
	if a.Is6() {
		text, part = strings.ToLower(text), "0123456789abcdef:"
	}
	for {
		i := strings.Index(text, want)
		if i < 0 {
			return false
		}
		end := i + len(want)
		if (i == 0 || !strings.ContainsRune(part, rune(text[i-1]))) &&
			(end == len(text) || !strings.ContainsRune(part, rune(text[end]))) {
			return true
		}
		text = text[i+1:]
	}
}

func publishersOn(ctx context.Context, a netip.Addr) ([]*pb.AddressUser, error) {
	rows, err := inspectAll(ctx, []string{"ps", "-aq", "--no-trunc"}, []string{"inspect", "--format", publisherFormat})
	if err != nil {
		return nil, fmt.Errorf("list the containers on %s: %v", a, err)
	}
	var on []*pb.AddressUser
	for _, row := range rows {
		var p publisher
		if err := json.Unmarshal([]byte(row), &p); err != nil {
			return nil, fmt.Errorf("read a container's ports: %v", err)
		}
		for _, bindings := range p.Ports {
			if p.up() && slices.ContainsFunc(bindings, func(b struct{ HostIp string }) bool { return sameAddress(b.HostIp, a) }) {
				on = append(on, &pb.AddressUser{Name: strings.TrimPrefix(p.Name, "/"), Owner: p.Owner})
				break
			}
		}
	}
	return on, nil
}

func (s *Service) networksLeavingFrom(ctx context.Context, a netip.Addr) ([]string, error) {
	e := s.networkEgress()
	e.mu.Lock()
	defer e.mu.Unlock()
	var on []string
	for n, addrs := range e.nets {
		if sameAddress(addrs.IPv4, a) || sameAddress(addrs.IPv6, a) {
			on = append(on, n)
		}
	}
	rows, err := inspectAll(ctx, []string{"network", "ls", "-q", "--no-trunc", "--filter", "driver=bridge"},
		[]string{"network", "inspect", "--format", `{"name":{{json .Name}},"options":{{json .Options}}}`})
	if err != nil {
		return nil, fmt.Errorf("list the networks leaving from %s: %v", a, err)
	}
	for _, row := range rows {
		var n struct {
			Name    string
			Options map[string]string
		}
		if err := json.Unmarshal([]byte(row), &n); err != nil {
			return nil, fmt.Errorf("read a network's options: %v", err)
		}
		if (sameAddress(n.Options[hostIPv4Opt], a) || sameAddress(n.Options[hostIPv6Opt], a)) && !slices.Contains(on, n.Name) {
			on = append(on, n.Name)
		}
	}
	slices.Sort(on)
	return on, nil
}

// inspectAll is one line per thing `list` names, past the read cache; one gone in between is on nothing any more.
func inspectAll(ctx context.Context, list, inspect []string) ([]string, error) {
	ids, err := dockercli.RunEnv(ctx, 15*time.Second, nil, list...)
	if err != nil || ids.Code != 0 {
		return nil, fmt.Errorf("docker %s: %v %s", list[0], err, strings.TrimSpace(ids.Stderr))
	}
	all := splitLines(ids.Stdout)
	if len(all) == 0 {
		return nil, nil
	}
	res, err := dockercli.RunEnv(ctx, 30*time.Second, nil, append(inspect, all...)...)
	if err != nil {
		return nil, err
	}
	if res.Code != 0 {
		errs := splitLines(res.Stderr)
		if len(errs) == 0 || slices.ContainsFunc(errs, func(l string) bool {
			l = strings.ToLower(l)
			return !strings.Contains(l, "no such") && !strings.Contains(l, "not found")
		}) {
			return nil, fmt.Errorf("docker %s: %s", inspect[0], strings.TrimSpace(res.Stderr))
		}
	}
	return splitLines(res.Stdout), nil
}
