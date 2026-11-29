package rt

import (
	"context"
	"errors"
	"net"
	"net/netip"
)

// OSNet implements Net using the operating system and the default resolver.
// Its zero value is ready to use.
type OSNet struct{}

// Dial opens a connection with the given network and address.
func (OSNet) Dial(ctx context.Context, network, addr string) (net.Conn, error) {
	var d net.Dialer
	return d.DialContext(ctx, network, addr)
}

// Listen opens a listener with the given network and address.
func (OSNet) Listen(ctx context.Context, network, addr string) (net.Listener, error) {
	var lc net.ListenConfig
	l, err := lc.Listen(ctx, network, addr)
	return l, bindError(err)
}

// ListenPacket opens a packet socket with the given network and address.
func (OSNet) ListenPacket(ctx context.Context, network, addr string) (net.PacketConn, error) {
	var lc net.ListenConfig
	c, err := lc.ListenPacket(ctx, network, addr)
	return c, bindError(err)
}

func bindError(err error) error {
	if errors.Is(err, errNativeAddrInUse) {
		return errors.Join(ErrAddrInUse, err)
	}
	return err
}

// Resolve resolves a host to IP addresses.
func (OSNet) Resolve(ctx context.Context, host string) ([]netip.Addr, error) {
	return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
}

// NetFuncs implements Net with caller-supplied operations for deterministic
// tests. Missing functions return errors.ErrUnsupported. Set fields before
// sharing the value and provide concurrency-safe functions.
type NetFuncs struct {
	DialFunc         func(context.Context, string, string) (net.Conn, error)
	ListenFunc       func(context.Context, string, string) (net.Listener, error)
	ListenPacketFunc func(context.Context, string, string) (net.PacketConn, error)
	ResolveFunc      func(context.Context, string) ([]netip.Addr, error)
}

// Dial invokes DialFunc.
func (n NetFuncs) Dial(ctx context.Context, network, addr string) (net.Conn, error) {
	if n.DialFunc == nil {
		return nil, errors.ErrUnsupported
	}
	return n.DialFunc(ctx, network, addr)
}

// Listen invokes ListenFunc.
func (n NetFuncs) Listen(ctx context.Context, network, addr string) (net.Listener, error) {
	if n.ListenFunc == nil {
		return nil, errors.ErrUnsupported
	}
	return n.ListenFunc(ctx, network, addr)
}

// ListenPacket invokes ListenPacketFunc.
func (n NetFuncs) ListenPacket(ctx context.Context, network, addr string) (net.PacketConn, error) {
	if n.ListenPacketFunc == nil {
		return nil, errors.ErrUnsupported
	}
	return n.ListenPacketFunc(ctx, network, addr)
}

// Resolve invokes ResolveFunc.
func (n NetFuncs) Resolve(ctx context.Context, host string) ([]netip.Addr, error) {
	if n.ResolveFunc == nil {
		return nil, errors.ErrUnsupported
	}
	return n.ResolveFunc(ctx, host)
}
