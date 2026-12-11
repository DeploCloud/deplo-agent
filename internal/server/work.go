package server

import (
	"context"
	"path"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// working counts what a re-exec would cut: a deploy, a job, or a stream moving data.
func (s *Service) working() func() {
	s.work.Add(1)
	return func() { s.work.Add(-1) }
}

// workStreams are the calls that move data; a log follow or a shell stays open for hours and holds nothing.
var workStreams = map[string]bool{
	"Backup": true, "Restore": true, "RestoreFrom": true, "ReadStoreFile": true, "WriteStoreFile": true,
	"ExportVolume": true, "ImportVolume": true, "ExportFiles": true, "ImportFiles": true,
	"ExportHostPath": true, "ImportHostPath": true, "ExportImage": true, "ImportImage": true,
}

// TrackWork is the stream interceptor that counts workStreams for SelfUpdate.
func (s *Service) TrackWork(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) error {
	if workStreams[path.Base(info.FullMethod)] {
		defer s.working()()
	}
	return h(srv, ss)
}

// busy refuses an update while work runs; the panel tries a busy server again later.
func (s *Service) busy() error {
	if n := s.work.Load(); n > 0 {
		return status.Errorf(codes.Aborted, "busy: %d backups, restores, copies, deploys or jobs are running", n)
	}
	return nil
}

// TrackCall is the unary interceptor that counts calls in flight, so a stop lets one end before the link closes.
func (s *Service) TrackCall(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	s.calls.Add(1)
	defer s.calls.Add(-1)
	return h(ctx, req)
}

// Idle says no work and no unary call is in flight: what is still open, a log follow or a shell, holds nothing.
func (s *Service) Idle() bool {
	return s.work.Load() == 0 && s.calls.Load() == 0
}
