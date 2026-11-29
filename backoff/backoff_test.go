package backoff_test

import (
	"math"
	"testing"
	"time"

	"github.com/djylb/lifecycle/backoff"
	"github.com/djylb/lifecycle/rt"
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
		{rnd: lowest{}, name: "full first", cfg: backoff.Config{Below: true, Jitter: 1}},
		{name: "full nil", cfg: backoff.Config{Below: true, Jitter: 1}, want: time.Second},
		{rnd: highest{}, name: "full max duration", cfg: backoff.Config{Below: true, Jitter: 1, Initial: math.MaxInt64, Max: math.MaxInt64}, want: math.MaxInt64},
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

func TestDelayMatchesLegacySequence(t *testing.T) {
	for _, cfg := range []backoff.Config{
		{},
		{Initial: 3, Max: 29, Factor: 1.14, Jitter: 0.5},
		{Initial: 8, Max: 4, Factor: 1},
		{Initial: math.MaxInt64, Max: math.MaxInt64, Jitter: 1},
		{Below: true, Jitter: 1},
	} {
		seed := [32]byte{42}
		legacy, direct, sequence := rt.NewSeededRand(seed), rt.NewSeededRand(seed), rt.NewSeededRand(seed)
		b := backoff.New(cfg, sequence)
		wantDelay := cfg.Initial
		for attempt := 1; attempt <= 24; attempt++ {
			var want time.Duration
			want, wantDelay = legacyDelay(cfg, wantDelay, legacy)
			if got := cfg.Delay(attempt, direct); got != want {
				t.Fatalf("Delay(%d) with %+v = %v, legacy = %v", attempt, cfg, got, want)
			}
			if got := b.Next(); got != want {
				t.Fatalf("Next at %d with %+v = %v, legacy = %v", attempt, cfg, got, want)
			}
		}
	}
}

// legacyDelay reproduces the previous iterative update and sampling.
func legacyDelay(c backoff.Config, delay time.Duration, rnd backoff.Source) (time.Duration, time.Duration) {
	if delay <= 0 {
		delay = time.Second
	}
	if c.Max <= 0 {
		c.Max = time.Minute
	}
	if !(c.Factor >= 1) {
		c.Factor = 2
	}
	if !(c.Jitter > 0 && c.Jitter <= 1) {
		c.Jitter = 0.2
	}
	delay = min(delay, c.Max)
	next := delay
	if delay < c.Max && c.Factor > 1 {
		scaled := float64(delay) * c.Factor
		if scaled >= float64(c.Max) {
			next = c.Max
		} else {
			next = max(delay+1, time.Duration(scaled))
		}
	}
	lo, hi := time.Duration(0), delay
	if !c.Below {
		span := delay
		if c.Jitter < 1 {
			span = min(delay, time.Duration(float64(delay)*c.Jitter))
		}
		lo = delay - span
		hi = delay + min(span, math.MaxInt64-delay)
	}
	if hi-lo == math.MaxInt64 {
		return lo + time.Duration(2*rnd.Int64N(1<<62)+rnd.Int64N(2)), next
	}
	return lo + time.Duration(rnd.Int64N(int64(hi-lo)+1)), next
}

func TestDelayBelow(t *testing.T) {
	cfg := backoff.Config{Below: true, Jitter: 0.5}
	if got := cfg.Delay(0, lowest{}); got != 500*time.Millisecond {
		t.Fatalf("equal jitter minimum = %v", got)
	}
	if got := cfg.Delay(2, highest{}); got != 2*time.Second {
		t.Fatalf("equal jitter maximum = %v", got)
	}
	if got := (backoff.Config{Below: true}).Delay(1, lowest{}); got != 800*time.Millisecond {
		t.Fatalf("default below jitter minimum = %v", got)
	}
}
