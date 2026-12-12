package lifecycle

import (
	"context"
	"hash/maphash"
	"reflect"
	"sync"
	"time"
)

// mailboxCore owns the ring positions, policy and synchronization shared
// by KeyedLatest and Queue. Only KeyedLatest needs an index.
type mailboxCore struct {
	mu          sync.Mutex
	stats       KeyedLatestStats
	head        int
	index       []indexSlot
	seed        maphash.Seed
	writers     writerRounds
	ready       signal
	space       signal // Queue writers only
	done        chan struct{}
	timeout     time.Duration
	full        FullPolicy
	closed      bool
	dynamicKeys bool // interface keys or composites that may contain interfaces
}

// The index has one bucket and one link per ring position. Chains run
// newest to oldest and end in ^bucket (negative). The ring head is always
// last in its chain, so its link identifies the bucket without rehashing
// the key or storing a separate bucket number per entry.
type indexSlot struct {
	first int // newest ring position in this bucket
	next  int // next older position in this ring entry's chain
}

// A nil key type selects the unindexed FIFO used by Queue.
func (q *mailboxCore) init(capacity int, full FullPolicy, timeout time.Duration, key reflect.Type) {
	q.stats.Cap = capacity
	q.ready = make(signal, 1)
	q.done = make(chan struct{})
	q.full = full
	q.timeout = timeout
	if key == nil {
		if full == Block {
			q.space = make(signal, 1)
		}
		return
	}
	q.dynamicKeys = mayContainInterface(key.Kind())
	q.seed = maphash.MakeSeed()
	q.index = make([]indexSlot, capacity)
	for i := range q.index {
		q.index[i].first = ^i
	}
	if full == Block {
		for i := range q.writers.rounds {
			q.writers.rounds[i].signal = make(signal, 1)
		}
	}
}

type writeKind uint8

const (
	insert writeKind = iota
	overwrite
	evict
)

// A pending write borrows access to the typed ring for the duration of
// set. Only match and store run under mu. The caller invokes OnDrop.
type pendingWrite struct {
	bucket uint64
	match  func(int) bool
	store  func(int, writeKind)
}

func (q *mailboxCore) set(ctx context.Context, hash uint64, match func(int) bool, store func(int, writeKind)) error {
	w := pendingWrite{match: match, store: store}
	if q.index != nil {
		w.bucket = hash % uint64(len(q.index))
	}
	done, round, err := q.trySet(w, nil)
	if done {
		return err
	}
	return q.blockSet(ctx, w, round)
}

// blockSet waits for a free slot under Block and retries trySet.
func (q *mailboxCore) blockSet(ctx context.Context, w pendingWrite, round *writerRound) error {
	q.mu.Lock()
	q.stats.Waited++
	q.mu.Unlock()
	var timeout <-chan time.Time
	if q.timeout > 0 {
		t := time.NewTimer(q.timeout)
		defer t.Stop()
		timeout = t.C
	}
	for {
		wake := q.space
		if round != nil {
			wake = round.signal
		}
		select {
		case <-wake:
		case <-q.done:
		case <-ctx.Done():
			q.reject(round)
			return ctx.Err()
		case <-timeout:
			q.reject(round)
			return ErrFull
		}
		done, next, err := q.trySet(w, round)
		round = next
		if done {
			return err
		}
	}
}

// trySet does Set without waiting. It reports done false when the policy
// is Block and the caller must wait. Queue writers wait for space, keyed
// writers join a notification round so a new pending key also wakes them.
func (q *mailboxCore) trySet(w pendingWrite, round *writerRound) (done bool, next *writerRound, err error) {
	q.mu.Lock()
	if round != nil {
		q.writers.leave(round)
	}
	if q.closed {
		q.mu.Unlock()
		return true, nil, ErrQueueClosed
	}
	if q.index != nil {
		for i := q.index[w.bucket].first; i >= 0; i = q.index[i].next {
			if w.match(i) {
				w.store(i, overwrite)
				q.stats.Pushed++
				q.stats.Overwritten++
				q.mu.Unlock()
				return true, nil, nil
			}
		}
	}
	kind := insert
	if q.stats.Len == q.stats.Cap {
		switch q.full {
		case Reject:
			q.stats.Rejected++
			q.mu.Unlock()
			return true, nil, ErrFull
		case DropOldest:
			q.removeHead()
			q.stats.Evicted++
			kind = evict
		case Block:
			if q.index != nil {
				next = q.writers.join()
			}
			q.mu.Unlock()
			return false, next, nil
		default:
			q.mu.Unlock()
			return true, nil, errZeroKeyedLatest
		}
	}
	i := (q.head + q.stats.Len) % q.stats.Cap
	w.store(i, kind)
	if q.index != nil {
		q.index[i].next = q.index[w.bucket].first
		q.index[w.bucket].first = i
		if q.full == Block {
			q.writers.notify()
		}
	}
	q.stats.Len++
	q.stats.Pushed++
	more := q.space != nil && q.stats.Len < q.stats.Cap
	q.mu.Unlock()
	q.ready.notify()
	if more {
		q.space.notify()
	}
	return true, nil, nil
}

func (q *mailboxCore) reject(round *writerRound) {
	q.mu.Lock()
	if round != nil {
		q.writers.leave(round)
	}
	q.stats.Rejected++
	q.mu.Unlock()
}

// removeHead unlinks the oldest position. The caller holds mu and
// either clears the entry on pop or reuses it immediately on eviction.
func (q *mailboxCore) removeHead() {
	if q.index != nil {
		end := q.index[q.head].next
		link := &q.index[^end].first
		for *link != q.head {
			link = &q.index[*link].next
		}
		*link = end
		if q.full == Block {
			q.writers.notify()
		}
	}
	q.head++
	if q.head == q.stats.Cap {
		q.head = 0
	}
	q.stats.Len--
}

// pop calls take under mu only when it can remove a pending entry.
func (q *mailboxCore) pop(ctx context.Context, wait bool, take func(int)) (bool, error) {
	for {
		q.mu.Lock()
		if q.stats.Len > 0 {
			take(q.head)
			q.removeHead()
			more := q.stats.Len > 0
			q.mu.Unlock()
			if q.space != nil {
				q.space.notify()
			}
			if more {
				q.ready.notify()
			}
			return true, nil
		}
		closed := q.closed
		q.mu.Unlock()
		if closed {
			return false, ErrQueueClosed
		}
		if !wait {
			return false, nil
		}
		select {
		case <-q.ready:
		case <-q.done:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}

func (q *mailboxCore) close() {
	if q.done == nil {
		return
	}
	q.mu.Lock()
	closeMailbox(&q.closed, q.done)
	q.mu.Unlock()
}

func (q *mailboxCore) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.stats.Len
}

func (q *mailboxCore) snapshot() KeyedLatestStats {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.stats
}

// Waiting setters join the collecting round. A change releases that entire
// round by passing one token between its members. A change during delivery
// schedules the collecting round next, so new arrivals cannot steal tokens.
type writerRounds struct {
	rounds     [2]writerRound
	collecting int
	pending    bool
}
type writerRound struct {
	signal signal
	count  int
}

func (w *writerRounds) join() *writerRound {
	r := &w.rounds[w.collecting]
	r.count++
	return r
}

func (w *writerRounds) notify() {
	if w.rounds[w.collecting].count == 0 {
		return
	}
	if w.rounds[1-w.collecting].count != 0 {
		w.pending = true
		return
	}
	w.pending = false
	w.collecting = 1 - w.collecting
	w.rounds[1-w.collecting].signal.notify()
}

func (w *writerRounds) leave(r *writerRound) {
	r.count--
	if r == &w.rounds[w.collecting] {
		return
	}
	if r.count != 0 {
		r.signal.notify()
		return
	}
	// A cancelled waiter may have left the delivery token in the channel.
	select {
	case <-r.signal:
	default:
	}
	if w.pending {
		w.pending = false
		w.notify()
	}
}
