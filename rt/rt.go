// Package rt defines runtime services that applications can inject.
package rt

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"net"
	"net/netip"

	"github.com/djylb/timeshim"
)

// Env holds runtime services. Its zero value leaves all services unset.
// Initialize fields before sharing an Env between goroutines.
type Env struct {
	Clock timeshim.Clock
	Rand  Rand
	Net   Net
	FS    FS
	Log   *slog.Logger
}

// Rand supplies bytes and bounded uniform integers. Its methods may be called
// concurrently. Int64N panics if n is nonpositive.
type Rand interface {
	io.Reader
	Int64N(n int64) int64
}

// Net supplies context-aware network operations. A listen context controls
// setup. The caller owns the returned connection, listener, or packet socket.
// Methods may be called concurrently.
type Net interface {
	Dial(ctx context.Context, network, addr string) (net.Conn, error)
	Listen(ctx context.Context, network, addr string) (net.Listener, error)
	ListenPacket(ctx context.Context, network, addr string) (net.PacketConn, error)
	Resolve(ctx context.Context, host string) ([]netip.Addr, error)
}

// TransportPacketBinder optionally binds an existing packet socket to an
// interface selected for peer.
type TransportPacketBinder interface {
	BindTransportPacket(c net.PacketConn, peer netip.AddrPort) error
}

// DialerVia optionally dials through a named egress and enumerates available egresses.
type DialerVia interface {
	DialVia(ctx context.Context, network, iface, addr string) (net.Conn, error)
	Egresses() []string
}

// DialerFrom optionally dials from a specified local address.
type DialerFrom interface {
	DialFrom(ctx context.Context, network string, local netip.Addr, addr string) (net.Conn, error)
}

// NetMetered optionally reports whether the current network is metered.
type NetMetered interface {
	Metered() bool
}

// NetIdentifier optionally identifies the current network. An empty identifier
// means the network is unknown.
type NetIdentifier interface {
	NetID() string
}

// ErrAddrInUse reports that a socket address is already occupied. Net
// implementations can wrap it so callers can compare errors with errors.Is.
var ErrAddrInUse = errors.New("address already in use")

var errInvalidLimit = errors.New("rt: negative read limit")

// ReadBounded reads up to limit bytes followed by one byte to detect excess
// input. It returns the prefix even on a read error. A negative limit returns
// an error without reading; zero permits only empty input.
func ReadBounded(r io.Reader, limit int64) (data []byte, over bool, err error) {
	if limit < 0 {
		return nil, false, errInvalidLimit
	}
	if limit == math.MaxInt64 {
		data, err = io.ReadAll(r)
		return data, false, err
	}
	data, err = io.ReadAll(io.LimitReader(r, limit+1))
	if int64(len(data)) > limit {
		return data[:limit:limit], true, err
	}
	return data, false, err
}
