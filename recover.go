package main

import (
	"context"
	"log"
	"runtime/debug"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A handler's panic fails that one call; unrecovered it would end the process and every operation in flight.
func recoverUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (resp any, err error) {
	defer recovered(info.FullMethod, &err)
	return h(ctx, req)
}

func recoverStream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) (err error) {
	defer recovered(info.FullMethod, &err)
	return h(srv, ss)
}

func recovered(method string, err *error) {
	if p := recover(); p != nil {
		log.Printf("deplo-agent: panic in %s: %v\n%s", method, p, debug.Stack())
		*err = status.Errorf(codes.Internal, "the server agent failed while handling %s", method)
	}
}
