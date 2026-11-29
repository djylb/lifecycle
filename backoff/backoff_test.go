package backoff_test

import (
	"math"
	"testing"
	"time"

	"github.com/djylb/lifecycle/backoff"
)

type highest struct{}

func (highest) Int64N(n int64) int64 {
	if n <= 0 {
		panic("nonpositive sample bound")
	}
	return n - 1
}

type lowest struct{}

func (lowest) Int64N(int64) int64 { return 0 }

func TestBackoff(t *testing.T) {
	var b backoff.Backoff
	for _, want := range []int{1, 2, 4, 8, 16, 32, 60, 60} {
		if got := b.Next(); got != time.Duration(int64(want)*int64(time.Second)) {
			t.Fatalf("Next = %v, want %v seconds", got, want)
		}
	}
	b.Reset()
	if got := b.Next(); got != time.Second {
		t.Fatalf("Next after Reset = %v", got)
	}
}

func TestJitter(t *testing.T) {
	for _, tt := range []struct {
		rnd  backoff.Source
		name string
		cfg  backoff.Config
		want time.Duration
	}{
		{rnd: highest{}, name: "symmetric high", want: 1200 * time.Millisecond},
		{rnd: lowest{}, name: "symmetric low", want: 800 * time.Millisecond},
		{rnd: lowest{}, name: "full first", cfg: backoff.Config{FullJitter: true}},
		{name: "full nil", cfg: backoff.Config{FullJitter: true}, want: time.Second},
		{rnd: highest{}, name: "full max duration", cfg: backoff.Config{FullJitter: true, Initial: math.MaxInt64, Max: math.MaxInt64}, want: math.MaxInt64},
		{rnd: highest{}, name: "symmetric max duration", cfg: backoff.Config{Initial: math.MaxInt64, Max: math.MaxInt64, Jitter: 1}, want: math.MaxInt64},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := backoff.New(tt.cfg, tt.rnd).Next(); got != tt.want {
				t.Fatalf("Next = %v, want %v", got, tt.want)
			}
		})
	}
	b := backoff.New(backoff.Config{Initial: math.MaxInt64 / 2, Max: math.MaxInt64, Factor: math.MaxFloat64}, nil)
	_ = b.Next()
	if got := b.Next(); got != math.MaxInt64 {
		t.Fatalf("Next at cap = %v", got)
	}
}
