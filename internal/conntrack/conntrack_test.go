package conntrack

import (
	"encoding/binary"
	"net/netip"
	"testing"
)

func attr(t uint16, v []byte) []byte {
	b := make([]byte, 4, align(4+len(v)))
	binary.NativeEndian.PutUint16(b[0:2], uint16(4+len(v)))
	binary.NativeEndian.PutUint16(b[2:4], t)
	b = append(b, v...)
	for len(b)%4 != 0 {
		b = append(b, 0)
	}
	return b
}

func cat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func port(p uint16) []byte { return binary.BigEndian.AppendUint16(nil, p) }

func tuple(src, dst string, proto uint8, sp, dp uint16, v6 bool) []byte {
	s, d := uint16(ctaIPv4Src), uint16(ctaIPv4Dst)
	if v6 {
		s, d = ctaIPv6Src, ctaIPv6Dst
	}
	return cat(
		attr(ctaTupleIP|nlaNested, cat(attr(s, netip.MustParseAddr(src).AsSlice()), attr(d, netip.MustParseAddr(dst).AsSlice()))),
		attr(ctaTupleProt|nlaNested, cat(attr(ctaProtoNum, []byte{proto}), attr(ctaProtoSrc, port(sp)), attr(ctaProtoDst, port(dp)))),
	)
}

func message(typ uint16, attrs []byte) []byte {
	b := make([]byte, 20)
	binary.NativeEndian.PutUint32(b[0:4], uint32(20+len(attrs)))
	binary.NativeEndian.PutUint16(b[4:6], typ)
	b[16] = 2 // nfgenmsg: AF_INET
	return append(b, attrs...)
}

func TestParse_readsTheContainerSideAndTheAddressNATGaveIt(t *testing.T) {
	v4 := message(msgNew, cat(
		attr(ctaTupleOrig|nlaNested, tuple("172.18.0.2", "1.1.1.1", 6, 42661, 25, false)),
		attr(ctaTupleRepl|nlaNested, tuple("1.1.1.1", "203.0.113.20", 6, 25, 42661, false)),
		attr(3, []byte{0, 0, 0, 8}), // CTA_STATUS, skipped
	))
	v6 := message(msgNew, cat(
		attr(ctaTupleOrig|nlaNested, tuple("fd00::2", "2001:db8::7", 17, 5353, 53, true)),
		attr(ctaTupleRepl|nlaNested, tuple("2001:db8::7", "2001:db8:1::20", 17, 53, 5353, true)),
	))
	// A delete event in the same read is not a new connection.
	del := message(msgNew+2, attr(ctaTupleOrig|nlaNested, tuple("10.0.0.1", "10.0.0.2", 6, 1, 2, false)))
	got := Parse(cat(v4, del, v6))
	if len(got) != 2 {
		t.Fatalf("got %d flows: %+v", len(got), got)
	}
	want := Flow{Proto: 6, Src: netip.MustParseAddr("172.18.0.2"), Dst: netip.MustParseAddr("1.1.1.1"), SrcPort: 42661,
		DstPort: 25, ReplySrc: netip.MustParseAddr("1.1.1.1"), ReplyDst: netip.MustParseAddr("203.0.113.20")}
	if got[0] != want {
		t.Fatalf("v4 flow %+v, want %+v", got[0], want)
	}
	if got[1].Proto != 17 || got[1].DstPort != 53 || got[1].ReplyDst != netip.MustParseAddr("2001:db8:1::20") {
		t.Fatalf("v6 flow %+v", got[1])
	}
}

func TestParse_stopsAtATruncatedMessage(t *testing.T) {
	m := message(msgNew, attr(ctaTupleOrig|nlaNested, tuple("172.18.0.2", "1.1.1.1", 6, 1, 25, false)))
	if got := Parse(m[:len(m)-3]); len(got) != 0 {
		t.Fatalf("parsed a cut message: %+v", got)
	}
}
