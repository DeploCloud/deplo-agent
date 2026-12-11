package main

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRecover_aPanicFailsOneCallWithInternal(t *testing.T) {
	_, err := recoverUnary(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/deplo.Agent/Restore"},
		func(context.Context, any) (any, error) { panic("index out of range") })
	if status.Code(err) != codes.Internal {
		t.Fatalf("unary: got %v, want Internal", err)
	}
	err = recoverStream(nil, nil, &grpc.StreamServerInfo{FullMethod: "/deplo.Agent/Backup"},
		func(any, grpc.ServerStream) error { panic("nil map") })
	if status.Code(err) != codes.Internal {
		t.Fatalf("stream: got %v, want Internal", err)
	}
	if _, err := recoverUnary(context.Background(), nil, &grpc.UnaryServerInfo{},
		func(context.Context, any) (any, error) { return "ok", nil }); err != nil {
		t.Fatalf("a call that does not panic is untouched: %v", err)
	}
}
