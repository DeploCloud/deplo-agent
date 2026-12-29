package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

const retainFinished = 10 * time.Minute

// Deploy runs a deployment and streams its events.
func (s *Service) Deploy(req *pb.DeployRequest, stream pb.Agent_DeployServer) error {
	if req.GetDeployId() == "" {
		return status.Error(codes.InvalidArgument, "deploy_id is required")
	}
	f, _ := s.startDeploy(req, "")
	return f.subscribe(stream.Context(), 0, stream.Send)
}

// startDeploy starts the deploy unless one with its id is running or just finished, which it then hands back.
func (s *Service) startDeploy(req *pb.DeployRequest, contextFile string) (f *inflight, started bool) {
	id := req.GetDeployId()
	s.mu.Lock()
	defer s.mu.Unlock()
	if f := s.deploys[id]; f != nil {
		return f, false
	}
	ctx, cancel := context.WithCancel(context.Background())
	f = newInflight(cancel)
	f.of(req)
	s.deploys[id] = f
	go s.driveDeploy(ctx, id, req, contextFile, f)
	return f, true
}

func (s *Service) deployByID(id string) *inflight {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deploys[id]
}

// maxContextBytes caps a streamed build context on disk.
const maxContextBytes = 8 << 30

// DeployStream is Deploy with the upload's build context sent in chunks and spooled to a file,
// so a large archive never sits whole in memory.
func (s *Service) DeployStream(stream pb.Agent_DeployStreamServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	req := first.GetRequest()
	if req == nil {
		return status.Error(codes.InvalidArgument, "the first DeployStream frame must be the request")
	}
	id := req.GetDeployId()
	if id == "" {
		return status.Error(codes.InvalidArgument, "deploy_id is required")
	}
	if existing := s.deployByID(id); existing != nil {
		return existing.subscribe(stream.Context(), 0, stream.Send)
	}

	spool, err := s.spoolContext(stream)
	if err != nil {
		return err
	}

	f, started := s.startDeploy(req, spool)
	if !started {
		_ = os.Remove(spool)
	}
	return f.subscribe(stream.Context(), 0, stream.Send)
}

func (s *Service) spoolContext(stream pb.Agent_DeployStreamServer) (string, error) {
	f, err := os.CreateTemp(s.buildTmpDir, "deplo-context-*.tar")
	if err != nil {
		return "", status.Errorf(codes.Internal, "spool build context: %v", err)
	}
	fail := func(err error) (string, error) {
		f.Close()
		_ = os.Remove(f.Name())
		return "", err
	}
	var n int64
	for {
		in, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fail(err)
		}
		chunk := in.GetContextChunk()
		if n += int64(len(chunk)); n > maxContextBytes {
			return fail(status.Errorf(codes.ResourceExhausted, "build context is larger than %d bytes", int64(maxContextBytes)))
		}
		if _, err := f.Write(chunk); err != nil {
			return fail(status.Errorf(codes.Internal, "spool build context: %v", err))
		}
	}
	if err := f.Close(); err != nil {
		return fail(status.Errorf(codes.Internal, "spool build context: %v", err))
	}
	return f.Name(), nil
}

// ReattachDeploy reconnects to an in-flight or recently-finished deploy and replays events past from_seq, then follows it live to completion (D5).
func (s *Service) ReattachDeploy(req *pb.ReattachRequest, stream pb.Agent_ReattachDeployServer) error {
	id := req.GetDeployId()
	f := s.deployByID(id)
	if f == nil {
		return status.Errorf(codes.NotFound, "no record of deploy %q", id)
	}
	return f.subscribe(stream.Context(), req.GetFromSeq(), stream.Send)
}

// CancelDeploy stops a deploy that has not started going live; one that has finishes, so no stack is left half switched.
func (s *Service) CancelDeploy(ctx context.Context, req *pb.CancelDeployRequest) (*pb.CancelDeployResponse, error) {
	f := s.deployByID(req.GetDeployId())
	if f == nil {
		return &pb.CancelDeployResponse{}, nil
	}
	f.mu.Lock()
	done := f.done
	f.mu.Unlock()
	if !done {
		f.cancel()
	}
	return &pb.CancelDeployResponse{Found: !done}, nil
}

// deployCanceled is the result of a deploy CancelDeploy stopped before it went live.
const deployCanceled = "The deploy was canceled before it went live"

func (s *Service) driveDeploy(ctx context.Context, id string, req *pb.DeployRequest, contextFile string, f *inflight) {
	defer s.working()()
	defer f.cancel()
	if contextFile != "" {
		defer os.Remove(contextFile)
	}
	e := &emitter{}
	e.send = func(ev *pb.DeployEvent) error {
		// A step the cancel killed fails with its own error; the deploy's result says why it stopped.
		if r := ev.GetResult(); r != nil && !r.GetReady() && !e.live.Load() && ctx.Err() != nil {
			r.Error = deployCanceled
		}
		f.append(ev)
		return nil
	}
	func() {
		defer func() {
			if r := recover(); r != nil {
				e.result(false, fmt.Sprintf("deploy panicked: %v", r), "")
			}
		}()
		s.runDeployFrom(ctx, req, contextFile, e)
	}()
	s.trimFinished()
	time.AfterFunc(retainFinished, func() {
		s.mu.Lock()
		if s.deploys[id] == f {
			delete(s.deploys, id)
		}
		s.mu.Unlock()
	})
}
