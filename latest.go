package lifecycle

import (
	"context"
	"errors"
	"hash/maphash"
	"reflect"
	"sync"
	"time"
)

var (
	// ErrInvalidKey indicates a dynamically incomparable or non-reflexive key.
	ErrInvalidKey      = errors.New("lifecycle: invalid mailbox key")
	errZeroLatest      = errors.New("lifecycle: Latest not created by NewLatest")
	errZeroKeyedLatest = errors.New("lifecycle: KeyedLatest not created by NewKeyedLatest")
)

func closeMailbox(closed *bool, done chan struct{}) {
	if !*closed {
		*closed = true
		close(done)
	}
}

// signal wakes one waiter. It holds at most one token, so sending never
// blocks; a waiter that takes a token re-checks the state under the lock
// and, if something is left for others, passes the token on.
type signal chan struct{}

func (s signal) notify() {
	select {
	case s <- struct{}{}:
	default:
	}
}

// LatestConfig configures a [Latest]. Every field is optional.
type LatestConfig[T any] struct {
	// OnDrop receives each value that a Set overwrites before it was taken,
	// so that it can be released. It runs in the setting goroutine with no
	// lock held.
	OnDrop func(T)
}

// LatestStats are the counters of a [Latest].
type LatestStats struct {
	Pushed      uint64 // values accepted by Set, including those overwritten later
	Overwritten uint64 // values replaced by a later Set before they were taken
	Len         int    // 1 if a value is pending, else 0
}

// Latest must be constructed with NewLatest and must not be copied.
// Latest is a single-slot mailbox where the newest value wins: Set never
// waits for space and replaces a value that has not been taken yet. It is safe for
// concurrent use, starts no goroutines, and waiting calls park on channels
// with no lock held. It is meant for one consumer; with several, each
// value goes to one of them.
//
// Close stops new values and wakes every waiter. A value still pending stays
// available to Wait, TryGet and TakePending. Once empty, Wait returns ErrQueueClosed.
// Close implements io.Closer so callers can add the mailbox to a [Scope].
type Latest[T any] struct {
	mu     sync.Mutex
	v      T
	has    bool
	closed bool
	missed uint64 // values overwritten since the last one was taken
	ready  signal
	done   chan struct{}
	onDrop func(T)

	pushed, overwritten uint64
}

// NewLatest returns an empty Latest configured by cfg.
func NewLatest[T any](cfg LatestConfig[T]) *Latest[T] {
	return &Latest[T]{
		ready:  make(signal, 1),
		done:   make(chan struct{}),
		onDrop: cfg.OnDrop,
	}
}

// Set stores v as the pending value, replacing and passing to OnDrop any
// value not taken yet. It never waits for space. On a closed Latest it returns
// ErrQueueClosed and v stays with the caller.
func (l *Latest[T]) Set(v T) error {
	if l.ready == nil {
		return errZeroLatest
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return ErrQueueClosed
	}
	old, had := l.v, l.has
	l.v, l.has = v, true
	l.pushed++
	if had {
		l.missed++
		l.overwritten++
	}
	l.mu.Unlock()
	l.ready.notify()
	if had && l.onDrop != nil {
		l.onDrop(old)
	}
	return nil
}

// take removes the pending value; l.mu must be held.
func (l *Latest[T]) take() (T, uint64) {
	var zero T
	v, missed := l.v, l.missed
	l.v, l.has, l.missed = zero, false, 0
	return v, missed
}

// TryGet takes the pending value if there is one. missed is the number of
// values overwritten since the previous value was taken.
func (l *Latest[T]) TryGet() (v T, missed uint64, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.has {
		return v, 0, false
	}
	v, missed = l.take()
	return v, missed, true
}

// Wait takes the pending value, waiting while there is none and the Latest
// is open. missed is the number of values overwritten since the previous
// value was taken. It returns ErrQueueClosed once the Latest is closed and
// empty, or ctx.Err() if ctx ends first.
func (l *Latest[T]) Wait(ctx context.Context) (v T, missed uint64, err error) {
	if l.ready == nil {
		return v, 0, errZeroLatest
	}
	for {
		l.mu.Lock()
		if l.has {
			v, missed = l.take()
			l.mu.Unlock()
			return v, missed, nil
		}
		closed := l.closed
		l.mu.Unlock()
		if closed {
			return v, 0, ErrQueueClosed
		}
		select {
		case <-l.ready:
		case <-l.done:
		case <-ctx.Done():
			return v, 0, ctx.Err()
		}
	}
}

// TakePending takes the pending value, if any, and returns how many values
// it took (0 or 1). It passes the value to fn when fn is non-nil.
func (l *Latest[T]) TakePending(fn func(T)) int {
	v, _, ok := l.TryGet()
	if !ok {
		return 0
	}
	if fn != nil {
		fn(v)
	}
	return 1
}

// Close closes the Latest; see [Latest]. It is idempotent, runs no user
// code and always returns nil.
func (l *Latest[T]) Close() error {
	if l.done == nil {
		return nil
	}
	l.mu.Lock()
	closeMailbox(&l.closed, l.done)
	l.mu.Unlock()
	return nil
}

// Stats returns the counters.
func (l *Latest[T]) Stats() LatestStats {
	l.mu.Lock()
	defer l.mu.Unlock()
	st := LatestStats{Pushed: l.pushed, Overwritten: l.overwritten}
	if l.has {
		st.Len = 1
	}
	return st
}

// KeyedLatestConfig configures a [KeyedLatest]. Capacity and Full are
// required.
type KeyedLatestConfig[K comparable, T any] struct {
	// Capacity is the maximum number of distinct pending keys; it must be
	// positive.
	Capacity int
	// Full is the policy when a Set brings a new key and Capacity keys are
	// pending. A Set on a pending key always overwrites in place.
	Full FullPolicy
	// OnDrop receives each value removed before it was taken: overwritten
	// by a Set on the same key, or evicted with the oldest key under
	// DropOldest. It is required with DropOldest and optional otherwise. It
	// runs in the setting goroutine with no lock held.
	OnDrop func(K, T)
	// BlockTimeout bounds each waiting Set under Block. Zero means the wait
	// is bounded by Set's context alone. Not allowed with other policies.
	BlockTimeout time.Duration
}

// KeyedLatestStats are the counters of a [KeyedLatest].
type KeyedLatestStats struct {
	Pushed      uint64 // values accepted by Set, including those dropped later
	Overwritten uint64 // values replaced by a Set on the same pending key
	Evicted     uint64 // values removed with the oldest key by DropOldest
	Rejected    uint64 // Sets of a new key refused because it was full, including Block Sets that gave up
	Waited      uint64 // Block Sets that found it full and waited
	Len         int    // pending keys now
	Cap         int    // capacity
}

type keyedEntry[K comparable, T any] struct {
	key K
	v   T
}

// KeyedLatest must be constructed with NewKeyedLatest and must not be copied.
// KeyedLatest keeps the newest value of each key, for at most Capacity
// distinct pending keys. Pop returns pending keys in the order in which they
// became pending; a Set on a pending key replaces its value without moving
// it. It is safe for concurrent use, starts no goroutines, and waiting calls
// park on channels with no lock held.
//
// Close stops new values and wakes every waiter. Pending keys stay
// available to Pop and TryPop, after which Pop returns ErrQueueClosed.
// TakePending removes them as well. Close implements io.Closer, so a KeyedLatest
// can be added to a [Scope].
type KeyedLatest[K comparable, T any] struct {
	core   mailboxCore
	ring   []keyedEntry[K, T]
	onDrop func(K, T)
}

// NewKeyedLatest returns an empty KeyedLatest configured by cfg.
func NewKeyedLatest[K comparable, T any](cfg KeyedLatestConfig[K, T]) (*KeyedLatest[K, T], error) {
	if err := validateBuffer(cfg.Capacity, cfg.Full, cfg.BlockTimeout); err != nil {
		return nil, err
	}
	if cfg.Full == DropOldest && cfg.OnDrop == nil {
		return nil, errLatestOnDrop
	}
	q := &KeyedLatest[K, T]{ring: make([]keyedEntry[K, T], cfg.Capacity), onDrop: cfg.OnDrop}
	q.core.init(cfg.Capacity, cfg.Full, cfg.BlockTimeout, reflect.TypeFor[K]())
	return q, nil
}

// Set returns ErrInvalidKey if k cannot compare equal to itself, even after Close.
// Set stores v as the newest value of k. If k is pending, its value is
// replaced in place and the old one passed to OnDrop. Otherwise, k is added
// at the end, applying the full policy if Capacity keys are pending: Reject
// returns ErrFull, DropOldest evicts the oldest pending key and passes its
// value to OnDrop, Block waits for a free slot, at most BlockTimeout and
// while ctx lasts. ctx is otherwise unused. On a closed KeyedLatest it
// returns ErrQueueClosed. On any error v stays with the caller.
func (q *KeyedLatest[K, T]) Set(ctx context.Context, k K, v T) error {
	if q.ring == nil {
		return errZeroKeyedLatest
	}
	if (q.core.dynamicKeys && !comparableValue(reflect.ValueOf(&k).Elem())) || !equalValues(k, k) {
		return ErrInvalidKey
	}
	return q.set(ctx, k, v, maphash.Comparable(q.core.seed, k))
}

func equalValues[T comparable](a, b T) bool { return a == b }

func mayContainInterface(kind reflect.Kind) bool {
	return kind == reflect.Interface || kind == reflect.Struct || kind == reflect.Array
}

// Interface fields in composite keys may contain slices, maps or functions.
// Walk those values without boxing the key or provoking a comparison panic.
func comparableValue(v reflect.Value) bool {
	if !v.Type().Comparable() {
		return false
	}
	switch v.Kind() {
	case reflect.Interface:
		return v.IsNil() || comparableValue(v.Elem())
	case reflect.Struct:
		// The iterator escapes and allocates when walking composite keys.
		//goland:noinspection GoFixStdIterators
		for i := range v.NumField() { //nolint:modernize // indexing avoids boxing keys in an escaping iterator
			if !comparableValue(v.Field(i)) {
				return false
			}
		}
	case reflect.Array:
		if mayContainInterface(v.Type().Elem().Kind()) {
			for i := range v.Len() {
				if !comparableValue(v.Index(i)) {
					return false
				}
			}
		}
	default:
		return true // comparable scalar, pointer or channel
	}
	return true
}

func (q *KeyedLatest[K, T]) set(ctx context.Context, k K, v T, hash uint64) error {
	var old keyedEntry[K, T]
	var dropped bool
	err := q.core.set(ctx, hash, func(i int) bool { return q.ring[i].key == k }, func(i int, kind writeKind) {
		slot := &q.ring[i]
		dropped = kind != insert
		if kind == overwrite {
			// Keep the original key in the ring, but report the incoming key to OnDrop.
			old = keyedEntry[K, T]{k, slot.v}
			slot.v = v
			return
		}
		if kind == evict {
			old = *slot
		}
		*slot = keyedEntry[K, T]{k, v}
	})
	if dropped && q.onDrop != nil {
		q.onDrop(old.key, old.v)
	}
	return err
}

func (q *KeyedLatest[K, T]) pop(ctx context.Context, wait bool) (e keyedEntry[K, T], ok bool, err error) {
	ok, err = q.core.pop(ctx, wait, func(i int) {
		e = q.ring[i]
		q.ring[i] = keyedEntry[K, T]{}
	})
	return e, ok, err
}

// Pop removes the oldest pending key and returns it with its newest value,
// waiting while none is pending and the KeyedLatest is open. It returns
// ErrQueueClosed once it is closed and empty, or ctx.Err() if ctx ends
// first.
func (q *KeyedLatest[K, T]) Pop(ctx context.Context) (k K, v T, err error) {
	if q.ring == nil {
		return k, v, errZeroKeyedLatest
	}
	e, _, err := q.pop(ctx, true)
	if err != nil {
		return k, v, err
	}
	return e.key, e.v, nil
}

// TryPop removes the oldest pending key and returns it with its newest
// value if there is one.
func (q *KeyedLatest[K, T]) TryPop() (k K, v T, ok bool) {
	e, ok, _ := q.pop(context.Background(), false)
	return e.key, e.v, ok
}

// TakePending removes keys in TryPop order until none are pending and
// returns how many it took. It passes each key and value to fn when fn is
// non-nil. Keys set during the call may be taken too.
func (q *KeyedLatest[K, T]) TakePending(fn func(K, T)) int {
	n := 0
	for {
		k, v, ok := q.TryPop()
		if !ok {
			return n
		}
		n++
		if fn != nil {
			fn(k, v)
		}
	}
}

// Close closes the KeyedLatest; see [KeyedLatest]. It is idempotent, runs
// no user code and always returns nil.
func (q *KeyedLatest[K, T]) Close() error {
	q.core.close()
	return nil
}

// Len returns the number of pending keys.
func (q *KeyedLatest[K, T]) Len() int { return q.core.len() }

// Cap returns the capacity.
func (q *KeyedLatest[K, T]) Cap() int { return len(q.ring) }

// Stats returns the counters.
func (q *KeyedLatest[K, T]) Stats() KeyedLatestStats { return q.core.snapshot() }
