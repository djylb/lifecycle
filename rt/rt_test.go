package rt_test

import (
	"errors"
	"math"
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
