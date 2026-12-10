package server

import (
	"bytes"
	"net"
	"net/netip"
	"strings"
	"testing"
)

func TestListenSockets_readsAddressPortAndInode(t *testing.T) {
	table := `  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 00000000:0016 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 1234 1 0000000000000000 100 0 0 10 0
   1: 0100007F:0019 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 5678 1 0000000000000000 100 0 0 10 0
   2: 0100007F:0019 0100007F:A000 01 00000000:00000000 00:00000000 00000000     0        0 9999 1 0000000000000000 100 0 0 10 0`
	got := listenSockets(table)
	want := []sock{{netip.MustParseAddr("0.0.0.0"), 22, "1234"}, {netip.MustParseAddr("127.0.0.1"), 25, "5678"}}
	if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("got %+v", got)
	}
}

func TestReach_saysWhichAddressesAnswer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	closed, _ := net.Listen("tcp", "127.0.0.1:0")
	gone := closed.Addr().String()
	closed.Close()
	var out bytes.Buffer
	Reach([]string{ln.Addr().String(), gone}, &out)
	if !strings.Contains(out.String(), ln.Addr().String()+" ok\n") || !strings.Contains(out.String(), gone+" no\n") {
		t.Fatalf("Reach printed:\n%s", out.String())
	}
}
