package server

import (
	"context"
	"strings"
	"testing"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

func TestBuildDockerfileNamesTheMissingFile(t *testing.T) {
	var got string
	e := &emitter{send: func(ev *pb.DeployEvent) error {
		if r := ev.GetResult(); r != nil {
			got = r.GetError()
		}
		return nil
	}}
	df := &pb.DockerfileBuild{DockerfilePath: "Dockerfile"}
	if (&Service{}).buildDockerfile(context.Background(), &pb.DeployRequest{}, df, t.TempDir(), e) {
		t.Fatal("a build without a Dockerfile succeeded")
	}
	if !strings.HasPrefix(got, `No Dockerfile at "Dockerfile"`) {
		t.Fatalf("error = %q", got)
	}
}
