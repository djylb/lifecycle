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
// is less than one or NaN. Jitter defaults to 0.2 outside (0, 1], including NaN. Below samples below the unjittered delay, while its zero
// value samples symmetrically around the delay.
type Config struct {
	Initial, Max   time.Duration
	Factor, Jitter float64
	Below          bool
}

// Backoff tracks one retry sequence. Its zero value uses the default delays
// without jitter. Calls on one instance must be serialized.
type Backoff struct {
	rnd     Source
	cfg     Config
	attempt int
}

// New returns a Backoff starting at min(Initial, Max). A nil rnd disables jitter.
func New(c Config, rnd Source) *Backoff {
	return &Backoff{cfg: c, rnd: rnd}
}

// Delay computes the delay for a one-based attempt. Attempts below one use
// the first delay. Max caps the unjittered delay. A nil rnd disables jitter.
// Below samples [delay - Jitter*delay, delay]. Otherwise sampling is symmetric
// around delay, clipped to the representable duration range.
func (c Config) Delay(attempt int, rnd Source) time.Duration {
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
	delay := min(c.Initial, c.Max)
	for attempt > 1 && delay < c.Max && c.Factor > 1 {
		scaled := float64(delay) * c.Factor
		if scaled >= float64(c.Max) {
			delay = c.Max
		} else {
			delay = max(delay+1, time.Duration(scaled))
		}
		attempt--
	}
	if rnd == nil {
		return delay
	}
	span := delay
	if c.Jitter < 1 {
		span = min(delay, time.Duration(float64(delay)*c.Jitter))
	}
	lo, hi := delay-span, delay
	if !c.Below {
		hi += min(span, math.MaxInt64-delay)
	}
	return lo + time.Duration(sample(rnd, int64(hi-lo)))
}

// Next returns the current delay and advances the sequence.
func (b *Backoff) Next() time.Duration {
	if b.attempt < math.MaxInt {
		b.attempt++
	}
	return b.cfg.Delay(b.attempt, b.rnd)
}

func sample(rnd Source, maxValue int64) int64 {
	if maxValue == math.MaxInt64 {
		return 2*rnd.Int64N(1<<62) + rnd.Int64N(2)
	}
	return rnd.Int64N(maxValue + 1)
}

// Reset returns the next call to the first delay without changing the source.
func (b *Backoff) Reset() { b.attempt = 0 }
