// Package backoff computes capped exponential retry delays.
package backoff

import (
	"math"
	"time"
)

// Source returns a uniformly distributed integer in [0, n) for positive n.
type Source interface {
	Int64N(n int64) int64
}

// Config controls the unjittered delay and its sampling. Nonpositive Initial
// and Max default to one second and one minute. Factor defaults to two if it
// is less than one or NaN. Jitter defaults to 0.2 outside (0, 1], including NaN. FullJitter ignores Jitter.
type Config struct {
	Initial, Max   time.Duration
	Factor, Jitter float64
	FullJitter     bool
}

// Backoff tracks one retry sequence. Its zero value uses the default delays
// without jitter. Calls on one instance must be serialized.
type Backoff struct {
	rnd  Source
	cfg  Config
	next time.Duration
}

// New returns a Backoff starting at min(Initial, Max). A nil rnd disables
// jitter, including full jitter.
func New(c Config, rnd Source) *Backoff {
	if c.Initial <= 0 {
		c.Initial = time.Second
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
	c.Initial = min(c.Initial, c.Max)
	return &Backoff{cfg: c, rnd: rnd}
}

// Next returns the current delay and advances the sequence. Max caps the
// unjittered sequence. Full jitter samples [0, delay]; symmetric jitter
// samples delay ± Jitter*delay, clipped to the representable duration range.
func (b *Backoff) Next() time.Duration {
	if b.cfg.Initial == 0 {
		*b = *New(Config{}, nil)
	}
	delay := b.next
	if delay == 0 {
		delay = b.cfg.Initial
	}
	b.next = delay
	if delay < b.cfg.Max && b.cfg.Factor > 1 {
		scaled := float64(delay) * b.cfg.Factor
		if scaled >= float64(b.cfg.Max) {
			b.next = b.cfg.Max
		} else {
			b.next = max(delay+1, time.Duration(scaled))
		}
	}
	if b.rnd == nil {
		return delay
	}
	if b.cfg.FullJitter {
		return time.Duration(sample(b.rnd, int64(delay)))
	}
	span := delay
	if b.cfg.Jitter < 1 {
		span = min(delay, time.Duration(float64(delay)*b.cfg.Jitter))
	}
	lo := delay - span
	hi := delay + min(span, math.MaxInt64-delay)
	return lo + time.Duration(sample(b.rnd, int64(hi-lo)))
}

func sample(rnd Source, maxValue int64) int64 {
	if maxValue == math.MaxInt64 {
		return 2*rnd.Int64N(1<<62) + rnd.Int64N(2)
	}
	return rnd.Int64N(maxValue + 1)
}

// Reset returns the next call to the first delay without changing the source.
func (b *Backoff) Reset() { b.next = 0 }
