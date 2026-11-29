package rt_test

import (
	"context"
	"errors"
	"math"
	"net"
	"net/netip"
	"runtime"
	"strings"
	"testing"

	"github.com/djylb/lifecycle/rt"
)

func TestReadBounded(t *testing.T) {
	const input = "abc"
	for _, tt := range []struct {
		in, want string
		limit    int64
		over     bool
	}{
		{in: "", limit: 0},
		{in: input, limit: 0, over: true},
		{in: input, limit: 2, want: "ab", over: true},
		{in: input, limit: 3, want: input},
		{in: input, limit: math.MaxInt64, want: input},
	} {
		got, over, err := rt.ReadBounded(strings.NewReader(tt.in), tt.limit)
		if err != nil || string(got) != tt.want || over != tt.over {
			t.Fatalf("ReadBounded(%q, %d) = %q, %t, %v", tt.in, tt.limit, got, over, err)
		}
	}
	if _, _, err := rt.ReadBounded(nil, -1); err == nil {
		t.Fatal("ReadBounded accepted a negative limit")
	}
}

func TestAddrInUse(t *testing.T) {
	switch runtime.GOOS {
	case "js", "wasip1", "plan9":
		t.Skip("requires native TCP sockets and errno")
	}
	n := rt.OSNet{}
	l, err := n.Listen(t.Context(), "tcp4", ":0")
	check(t, err)
	defer func() { check(t, l.Close()) }()
	if second, err := n.Listen(t.Context(), "tcp4", l.Addr().String()); !errors.Is(err, rt.ErrAddrInUse) {
		if second != nil {
			check(t, second.Close())
		}
		t.Fatalf("duplicate listen = %v", err)
	}
}

type sourceNet struct {
	rt.NetFuncs
	dialFrom func(context.Context, string, netip.Addr, string) (net.Conn, error)
}

func (n sourceNet) DialFrom(ctx context.Context, network string, local netip.Addr, addr string) (net.Conn, error) {
	return n.dialFrom(ctx, network, local, addr)
}

func TestDialerFrom(t *testing.T) {
	ctx := t.Context()
	local := netip.IPv4Unspecified().Next()
	const network, remote = "tcp", ":443"
	conn, peer := net.Pipe()
	defer func() { check(t, conn.Close()) }()
	defer func() { check(t, peer.Close()) }()
	env := rt.Env{Net: sourceNet{
		dialFrom: func(gotCtx context.Context, gotNetwork string, gotLocal netip.Addr, gotRemote string) (net.Conn, error) {
			if gotCtx != ctx || gotNetwork != network || gotLocal != local || gotRemote != remote {
				t.Fatalf("DialFrom arguments = (%v, %q, %v, %q)", gotCtx, gotNetwork, gotLocal, gotRemote)
			}
			return conn, nil
		},
	}}
	dialer, ok := env.Net.(rt.DialerFrom)
	if !ok {
		t.Fatal("Net does not expose DialerFrom")
	}
	got, err := dialer.DialFrom(ctx, network, local, remote)
	if err != nil || got != conn {
		t.Fatalf("DialFrom = %v, %v, want %v, nil", got, err, conn)
	}
}
