package server

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// A re-exec cuts a backup, a restore or a copy halfway, so an update waits for them; an open log follow does not count.
func TestSelfUpdateWaitsForWorkInFlight(t *testing.T) {
	s := New(t.TempDir(), t.TempDir(), "/", "")
	counted := func(method string) (n int64) {
		_ = s.TrackWork(nil, nil, &grpc.StreamServerInfo{FullMethod: "/deplo.agent.v1.Agent/" + method},
			func(any, grpc.ServerStream) error { n = s.work.Load(); return nil })
		return n
	}
	if counted("Restore") != 1 || counted("FollowLogs") != 0 || s.work.Load() != 0 {
		t.Fatalf("Restore must count while it runs and FollowLogs never")
	}

	done := s.working()
	defer done()
	exe := filepath.Join(t.TempDir(), "deplo-agent")
	if err := os.WriteFile(exe, []byte("OLD"), 0o755); err != nil {
		t.Fatal(err)
	}
	req := &pb.SelfUpdateRequest{Version: "99.0.0", Binaries: binariesFor("http://127.0.0.1:1/agent", "abc")}
	if _, err := s.applyUpdate(context.Background(), exe, req); status.Code(err) != codes.Aborted {
		t.Fatalf("an update during a restore must answer busy, got %v", err)
	}
	if got, _ := os.ReadFile(exe); string(got) != "OLD" {
		t.Fatalf("the binary changed while work ran: %q", got)
	}
}
