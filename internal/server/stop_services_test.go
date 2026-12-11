package server

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// The restart-loop guard stops ONE looping service; a name docker would read as a flag must never reach the CLI.
func TestStopStackRefusesAnInvalidService(t *testing.T) {
	s := &Service{stackDir: t.TempDir()}
	for _, name := range []string{"--rm", "-f", "", "web;rm -rf /", "../web"} {
		_, err := s.StopStack(context.Background(), &pb.StackRef{
			Slug:     "stopsvc-fixture",
			Services: []string{name},
		})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("service %q must be refused, got err=%v", name, err)
		}
	}
}

func TestComposeCtlPutsServicesAfterTheVerb(t *testing.T) {
	s := &Service{stackDir: t.TempDir()}
	args := append([]string{"stop"}, "web", "worker")
	joined := strings.Join(s.composeCtl("stopsvc-fixture", args...), " ")
	if !strings.HasSuffix(joined, "stop web worker") {
		t.Fatalf("services must follow the verb: %s", joined)
	}
}

// A restore wipes the App's data: a stop that failed while the App still runs must refuse, a server it never ran on must not.
func TestStopForRestoreRefusesWhileTheAppRuns(t *testing.T) {
	for _, tc := range []struct {
		name, ps string
		refuse   bool
	}{{"still running", "echo abc123", true}, {"never ran here", "true", false}, {"docker unanswered", "exit 1", true}} {
		t.Run(tc.name, func(t *testing.T) {
			bin := t.TempDir()
			fake := "#!/bin/sh\ncase \"$1\" in ps) " + tc.ps + " ;; *) echo 'no such service' >&2; exit 1 ;; esac\n"
			if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(fake), 0o755); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
			err := (&Service{stackDir: t.TempDir()}).stopForRestore(context.Background(), "restore-fixture")
			if (err != nil) != tc.refuse {
				t.Fatalf("refused=%v, want %v (%v)", err != nil, tc.refuse, err)
			}
		})
	}
}
