package server

import (
	"io"
	"strings"
)

// The mark redis ends a transfer of unknown length with. redis-cli cuts it from a file, not from a pipe, and
// redis 8 refuses to start on a snapshot that still holds it.
const rdbMark = 40

// rdbWriter passes a snapshot on without the mark. finish writes what is left of it.
type rdbWriter struct {
	w    io.Writer
	tail []byte
}

func (r *rdbWriter) Write(p []byte) (int, error) {
	r.tail = append(r.tail, p...)
	if ready := len(r.tail) - rdbMark; ready > 0 {
		if _, err := r.w.Write(r.tail[:ready]); err != nil {
			return 0, err
		}
		r.tail = append(r.tail[:0], r.tail[ready:]...)
	}
	return len(p), nil
}

func (r *rdbWriter) finish() error {
	// A snapshot ends with 0xff and a checksum, never with 40 hex digits.
	if len(r.tail) == 0 || len(r.tail) == rdbMark && strings.Trim(string(r.tail), "0123456789abcdef") == "" {
		return nil
	}
	_, err := r.w.Write(r.tail)
	return err
}

func readableRDB(src io.Reader) (io.Reader, func()) {
	pr, pw := io.Pipe()
	go func() {
		w := &rdbWriter{w: pw}
		_, err := io.Copy(w, src)
		if err == nil {
			err = w.finish()
		}
		pw.CloseWithError(err)
	}()
	return pr, func() { _ = pr.Close() }
}
