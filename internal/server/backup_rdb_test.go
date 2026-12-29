package server

import (
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

func TestReadableRDB_cutsTheTransferMark(t *testing.T) {
	snapshot := "REDIS0011" + strings.Repeat("abc", 40) + "\xff12345678"
	for _, mark := range []string{"", strings.Repeat("0a9f", 10)} {
		r, stop := readableRDB(iotest.OneByteReader(strings.NewReader(snapshot + mark)))
		got, err := io.ReadAll(r)
		stop()
		if err != nil || string(got) != snapshot {
			t.Errorf("mark %q: got %q, %v", mark, got, err)
		}
	}
}
