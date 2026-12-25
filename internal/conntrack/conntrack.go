// Package conntrack reads the kernel's new-connection events (ctnetlink), with the address NAT gave each one.
package conntrack

import (
	"context"
	"encoding/binary"
	"errors"
	"net/netip"

	"golang.org/x/sys/unix"
)

// Flow is a new connection: its original direction, and the reply direction after NAT.
type Flow struct {
	Proto              uint8
	Src, Dst           netip.Addr
	SrcPort, DstPort   uint16
	ReplySrc, ReplyDst netip.Addr
}

const (
	groupNew     = 1      // NFNLGRP_CONNTRACK_NEW
	msgNew       = 1 << 8 // NFNL_SUBSYS_CTNETLINK << 8 | IPCTNL_MSG_CT_NEW
	nlaNested    = 0x8000
	nlaByteOrder = 0x4000
	ctaTupleOrig = 1
	ctaTupleRepl = 2
	ctaTupleIP   = 1
	ctaTupleProt = 2
	ctaIPv4Src   = 1
	ctaIPv4Dst   = 2
	ctaIPv6Src   = 3
	ctaIPv6Dst   = 4
	ctaProtoNum  = 1
	ctaProtoSrc  = 2
	ctaProtoDst  = 3
)

// Open subscribes to new-connection events; it fails where the kernel or the namespace does not allow it.
func Open() (int, error) {
	fd, err := unix.Socket(unix.AF_NETLINK, unix.SOCK_RAW|unix.SOCK_CLOEXEC, unix.NETLINK_NETFILTER)
	if err != nil {
		return -1, err
	}
	// A burst of connections must not overflow it before the reader wakes; FORCE needs CAP_NET_ADMIN.
	if unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_RCVBUFFORCE, 8<<20) != nil {
		_ = unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_RCVBUF, 8<<20)
	}
	if err := unix.Bind(fd, &unix.SockaddrNetlink{Family: unix.AF_NETLINK, Groups: 1 << (groupNew - 1)}); err != nil {
		unix.Close(fd)
		return -1, err
	}
	return fd, nil
}

// Read sends every new connection to each until ctx ends; lost is called when the kernel dropped events.
func Read(ctx context.Context, fd int, each func(Flow), lost func()) error {
	stop := context.AfterFunc(ctx, func() { unix.Close(fd) })
	defer stop()
	buf := make([]byte, 1<<16)
	for {
		n, _, err := unix.Recvfrom(fd, buf, 0)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, unix.ENOBUFS) {
				lost()
				continue
			}
			if errors.Is(err, unix.EINTR) {
				continue
			}
			return err
		}
		for _, f := range Parse(buf[:n]) {
			each(f)
		}
	}
}

// Parse reads the new-connection messages of one netlink read.
func Parse(b []byte) []Flow {
	var out []Flow
	for len(b) >= unix.NLMSG_HDRLEN {
		l := int(binary.NativeEndian.Uint32(b[0:4]))
		typ := binary.NativeEndian.Uint16(b[4:6])
		if l < unix.NLMSG_HDRLEN || l > len(b) {
			break
		}
		// After the header, a 4-byte nfgenmsg, then the attributes.
		if typ == msgNew && l >= unix.NLMSG_HDRLEN+4 {
			if f, ok := parseFlow(b[unix.NLMSG_HDRLEN+4 : l]); ok {
				out = append(out, f)
			}
		}
		b = b[align(l):]
	}
	return out
}

func parseFlow(attrs []byte) (Flow, bool) {
	var f Flow
	var origOK bool
	forAttrs(attrs, func(t uint16, v []byte) {
		switch t {
		case ctaTupleOrig:
			f.Src, f.Dst, f.Proto, f.SrcPort, f.DstPort = parseTuple(v)
			origOK = f.Src.IsValid() && f.Dst.IsValid()
		case ctaTupleRepl:
			f.ReplySrc, f.ReplyDst, _, _, _ = parseTuple(v)
		}
	})
	return f, origOK
}

func parseTuple(b []byte) (src, dst netip.Addr, proto uint8, sport, dport uint16) {
	forAttrs(b, func(t uint16, v []byte) {
		switch t {
		case ctaTupleIP:
			forAttrs(v, func(t uint16, a []byte) {
				ip, ok := netip.AddrFromSlice(a)
				if !ok {
					return
				}
				switch t {
				case ctaIPv4Src, ctaIPv6Src:
					src = ip
				case ctaIPv4Dst, ctaIPv6Dst:
					dst = ip
				}
			})
		case ctaTupleProt:
			forAttrs(v, func(t uint16, a []byte) {
				switch {
				case t == ctaProtoNum && len(a) >= 1:
					proto = a[0]
				case t == ctaProtoSrc && len(a) >= 2:
					sport = binary.BigEndian.Uint16(a)
				case t == ctaProtoDst && len(a) >= 2:
					dport = binary.BigEndian.Uint16(a)
				}
			})
		}
	})
	return
}

func forAttrs(b []byte, each func(t uint16, v []byte)) {
	for len(b) >= 4 {
		l := int(binary.NativeEndian.Uint16(b[0:2]))
		t := binary.NativeEndian.Uint16(b[2:4]) &^ (nlaNested | nlaByteOrder)
		if l < 4 || l > len(b) {
			return
		}
		each(t, b[4:l])
		if align(l) > len(b) {
			return
		}
		b = b[align(l):]
	}
}

func align(n int) int { return (n + 3) &^ 3 }
