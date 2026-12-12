package lifecycle

import (
	"slices"
	"testing"
)

// Force every key into one nonzero bucket. Removing the oldest entry
// must preserve the chain even when its ring position is reused at once.
func TestKeyedLatestCollisions(t *testing.T) {
	var q *KeyedLatest[int, string]
	var dropped []string
	drop := func(_ int, v string) {
		if q.Len() != 3 {
			t.Fatal("drop before replacement committed")
		}
		dropped = append(dropped, v)
	}
	var err error
	q, err = NewKeyedLatest(KeyedLatestConfig[int, string]{Capacity: 3, Full: DropOldest, OnDrop: drop})
	if err != nil {
		t.Fatal(err)
	}
	set := func(k int, v string) {
		t.Helper()
		if err := q.set(t.Context(), k, v, 2); err != nil {
			t.Fatal(err)
		}
	}
	set(1, "a")
	set(2, "b")
	set(3, "c")
	set(1, "A")
	set(4, "d")
	set(2, "B")
	if !slices.Equal(dropped, []string{"a", "A", "b"}) {
		t.Fatalf("dropped %v", dropped)
	}
	for i, want := range []string{"B", "c", "d"} {
		k, v, ok := q.TryPop()
		if !ok || k != i+2 || v != want {
			t.Fatalf("pop %d: %d %q %v", i, k, v, ok)
		}
	}
	set(1, "again")
	if k, v, ok := q.TryPop(); !ok || k != 1 || v != "again" {
		t.Fatalf("reuse: %d %q %v", k, v, ok)
	}
}
