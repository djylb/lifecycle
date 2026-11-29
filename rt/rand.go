package rt

import (
	crand "crypto/rand"
	"log/slog"
	"math/big"
	"math/rand/v2"
	"sync"

	"github.com/djylb/timeshim"
)

// OSRand supplies cryptographically secure random values. Its zero value is
// ready to use.
type OSRand struct{}

// Read fills p with random bytes.
func (OSRand) Read(p []byte) (int, error) { return crand.Read(p) }

// Int64N returns a uniformly distributed integer in [0, n).
func (OSRand) Int64N(n int64) int64 {
	v, err := crand.Int(crand.Reader, big.NewInt(n))
	if err != nil {
		panic(err)
	}
	return v.Int64()
}

// SeededRand supplies deterministic, non-cryptographic random values. Create
// it with NewSeededRand. Concurrent calls are safe, with order determined by
// the callers' scheduling.
type SeededRand struct {
	src *rand.ChaCha8
	mu  sync.Mutex
}

// NewSeededRand returns a deterministic random source for tests.
func NewSeededRand(seed [32]byte) *SeededRand {
	return &SeededRand{src: rand.NewChaCha8(seed)}
}

// Read fills p with pseudorandom bytes.
func (r *SeededRand) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.src.Read(p)
}

// Int64N returns a uniformly distributed pseudorandom integer in [0, n).
func (r *SeededRand) Int64N(n int64) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	//nolint:gosec // The seeded source is intentionally reproducible for tests.
	return rand.New(r.src).Int64N(n)
}

// NewOSEnv opens a rooted filesystem and returns an environment with real
// services. The caller owns the returned filesystem and must close it.
func NewOSEnv(dir string) (Env, *OSFS, error) {
	fsys, err := OpenOSFS(dir)
	if err != nil {
		return Env{}, nil, err
	}
	return Env{Clock: timeshim.Real, Rand: OSRand{}, Net: OSNet{}, FS: fsys, Log: slog.Default()}, fsys, nil
}
