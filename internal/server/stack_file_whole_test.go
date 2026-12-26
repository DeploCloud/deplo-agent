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
