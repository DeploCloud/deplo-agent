package server

import (
	"context"
	"errors"
	"os"
	"testing"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// A stack file cut short leaves an App that can neither start nor stop: a write that fails keeps the old one.
func TestStackFile_aFailedWriteKeepsTheOldOne(t *testing.T) {
	was := writeFileAtomic
	t.Cleanup(func() { writeFileAtomic = was })
	writeFileAtomic = func(string, []byte, os.FileMode) error { return errors.New("no space left on device") }

	const old, yaml = "services: {app: {image: old}}\n", "services: {app: {image: new}}\n"
	cases := map[string]func(*Service) bool{
		"deploy": func(s *Service) bool {
			_, _, ok := s.writeStackFiles(&pb.DeployRequest{Slug: "app-x", ComposeYaml: yaml},
				&emitter{send: func(*pb.DeployEvent) error { return nil }})
			return ok
		},
		"reroute": func(s *Service) bool {
			res, err := s.Reroute(context.Background(), &pb.RerouteRequest{Slug: "app-x", Network: "deplo-team-x", ComposeYaml: yaml})
			return err == nil && res.GetOk()
		},
	}
	for name, write := range cases {
		t.Run(name, func(t *testing.T) {
			dockerOnPath(t, "")
			s := New(t.TempDir(), t.TempDir(), "/", "")
			if err := os.WriteFile(s.stackPath("app-x"), []byte(old), 0o600); err != nil {
				t.Fatal(err)
			}
			if write(s) {
				t.Fatal("the write failed, and it was reported as done")
			}
			if got := readFileOrEmpty(s.stackPath("app-x")); got != old {
				t.Fatalf("the stack file holds %q", got)
			}
		})
	}
}

// A stack Docker cannot read must not take the place of the one still running: neither a stop nor a delete reads it.
func TestDeploy_aStackDockerCannotReadIsNotKept(t *testing.T) {
	const old = "services: {web: {image: old}}\n"
	for name, was := range map[string]string{"over a running one": old, "first deploy": ""} {
		t.Run(name, func(t *testing.T) {
			s := New(t.TempDir(), t.TempDir(), "/", "")
			file := s.stackPath("web")
			dockerOnPath(t, `case "$*" in *" config --quiet") echo "validating `+file+`: services.web.imagee false schema" >&2; exit 15 ;; esac`)
			if was != "" {
				mustWrite(t, file, was)
			}
			var said string
			e := &emitter{send: func(ev *pb.DeployEvent) error { said += ev.GetResult().GetError(); return nil }}
			req := &pb.DeployRequest{Slug: "web", SourceKind: pb.SourceKind_SOURCE_KIND_COMPOSE, ComposeYaml: "services: {web: {imagee: x}}\n"}
			if _, _, ok := s.writeReadableStack(t.Context(), req, e); ok {
				t.Fatal("a stack Docker cannot read was let through")
			}
			if said != "Docker can't read this Compose file: services.web.imagee false schema" {
				t.Errorf("said %q", said)
			}
			if got := readFileOrEmpty(file); got != was || (was == "") == isFile(file) {
				t.Errorf("the stack file holds %q", got)
			}
		})
	}
}
