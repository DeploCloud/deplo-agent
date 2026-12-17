// Command swapapp is the App the swap tests deploy: it answers after ?ms=N and takes SIGTERM the way its first argument says.
package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

func main() {
	if os.Args[1] == "check" {
		c, err := net.DialTimeout("tcp", "127.0.0.1:3000", time.Second)
		if err != nil {
			os.Exit(1)
		}
		_ = c.Close()
		return
	}
	term := make(chan os.Signal, 1)
	signal.Notify(term, syscall.SIGTERM)
	srv := &http.Server{Addr: ":3000", Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ms, _ := strconv.Atoi(r.URL.Query().Get("ms"))
		time.Sleep(time.Duration(ms) * time.Millisecond)
		_, _ = fmt.Fprint(w, os.Getenv("VERSION"))
	})}
	go func() { _ = srv.ListenAndServe() }()
	for range term {
		switch os.Args[1] {
		case "ignores": // a shell as the first process, which passes no signal on
		case "drains": // Next.js, nginx: no new connections, the requests it holds finish
			_ = srv.Shutdown(context.Background())
			return
		case "quits":
			return
		}
	}
}
