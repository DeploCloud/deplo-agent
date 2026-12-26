package server

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

func TestAttachPipesEndsWhenInputCloses(t *testing.T) {
	bin, args := attachBin, attachArgs
	attachBin, attachArgs = "cat", func(string) []string { return nil }
	t.Cleanup(func() { attachBin, attachArgs = bin, args })

	a, err := newAttachPipes("unused")
	if err != nil {
		t.Fatal(err)
	}
	defer a.close()
	a.write([]byte("hi\n"))
	a.closeInput()

	got := make(chan string)
	go func() {
		var out []byte
		buf := make([]byte, 64)
		for {
			n, err := a.read(buf)
			out = append(out, buf[:n]...)
			if err == io.EOF {
				got <- string(out)
				return
			}
		}
	}()
	select {
	case out := <-got:
		if out != "hi\n" {
			t.Fatalf("output %q", out)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("attach kept running after its input closed")
	}
}

type attachStream struct {
	grpc.ServerStream
	ctx            context.Context
	opened         atomic.Bool
	returned, late atomic.Bool
	paste          []byte
}

func (s *attachStream) Context() context.Context { return s.ctx }

func (s *attachStream) Recv() (*pb.AttachInput, error) {
	if !s.opened.Swap(true) {
		return &pb.AttachInput{Frame: &pb.AttachInput_Open{Open: &pb.AttachOpen{Container: "web", ProjectId: "prj_1"}}}, nil
	}
	if data := s.paste; data != nil {
		s.paste = nil
		return &pb.AttachInput{Frame: &pb.AttachInput_Data{Data: data}}, nil
	}
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

func (s *attachStream) Send(*pb.AttachOutput) error {
	if s.returned.Load() {
		s.late.Store(true)
	}
	return nil
}

// gRPC forbids a Send once the handler has returned: the output goroutine is waited for.
func TestAttach_sendsNothingOnceItReturned(t *testing.T) {
	dockerOnPath(t, `case "$*" in *deplo.project*) echo prj_1;; *) echo true;; esac`)
	bin, args := attachBin, attachArgs
	attachBin, attachArgs = "yes", func(string) []string { return nil }
	t.Cleanup(func() { attachBin, attachArgs = bin, args })

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(200*time.Millisecond, cancel)
	st := &attachStream{ctx: ctx}
	_ = New(t.TempDir(), t.TempDir(), "/", "").Attach(st)
	st.returned.Store(true)
	time.Sleep(300 * time.Millisecond)
	if !st.opened.Load() || st.late.Load() {
		t.Fatalf("opened %v, sent after Attach returned %v", st.opened.Load(), st.late.Load())
	}
}

// Every console closed on an App that reads no input left its docker attach running on the server.
func TestAttach_endsWhileTheAppReadsNothing(t *testing.T) {
	dockerOnPath(t, `case "$*" in *deplo.project*) echo prj_1;; *) echo true;; esac`)
	bin, args := attachBin, attachArgs
	attachBin, attachArgs = "sleep", func(string) []string { return []string{"5"} }
	t.Cleanup(func() { attachBin, attachArgs = bin, args })

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(300*time.Millisecond, cancel)
	began := time.Now()
	_ = New(t.TempDir(), t.TempDir(), "/", "").Attach(&attachStream{ctx: ctx, paste: make([]byte, 1<<20)})
	if took := time.Since(began); took > 3*time.Second {
		t.Fatalf("the session ended %s after it was closed", took)
	}
}
