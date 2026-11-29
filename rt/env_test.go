package rt_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/djylb/lifecycle/rt"
)

func TestNewMemoryEnv(t *testing.T) {
	now := time.Unix(1000, 0)
	env := rt.NewMemoryEnv(now, [32]byte{1})
	if !env.Clock.Now().Equal(now) {
		t.Fatalf("clock starts at %v, want %v", env.Clock.Now(), now)
	}
	if err := env.FS.WriteFile("a", []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if b, err := env.FS.ReadFile("a"); err != nil || string(b) != "x" {
		t.Fatalf("ReadFile = %q, %v", b, err)
	}
	a, b := rt.NewMemoryEnv(now, [32]byte{1}).Rand.Int64N(1<<40), env.Rand.Int64N(1<<40)
	if a != b {
		t.Fatal("same seed gave different random sequences")
	}
	if _, err := env.Net.Dial(context.Background(), "tcp", "127.0.0.1:1"); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("unconfigured Dial = %v, want ErrUnsupported", err)
	}
	if env.Log == nil {
		t.Fatal("no logger")
	}
}

func TestNewOSEnv(t *testing.T) {
	env, fsys, err := rt.NewOSEnv(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fsys.Close() }()
	if env.FS == nil || env.Net == nil || env.Rand == nil || env.Clock == nil || env.Log == nil {
		t.Fatalf("incomplete env: %+v", env)
	}
	if err := env.FS.WriteFile("b", []byte("y"), 0o600); err != nil {
		t.Fatal(err)
	}
	if b, err := fsys.ReadFile("b"); err != nil || string(b) != "y" {
		t.Fatalf("ReadFile = %q, %v", b, err)
	}
}
