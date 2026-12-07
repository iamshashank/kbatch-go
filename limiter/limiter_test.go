package limiter

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/y-shashank/kbatch-go/worker"
)

func newMgr(t *testing.T) (*Manager, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return New(rdb), rdb
}

func isOver(err error) (worker.OverLimitError, bool) {
	var ol worker.OverLimitError
	ok := errors.As(err, &ol)
	return ol, ok
}

func TestConcurrentCapsHoldersAndReleases(t *testing.T) {
	m, _ := newMgr(t)
	l := m.Concurrent("api", 2, time.Minute)
	ctx := context.Background()

	var inside, peak atomic.Int64
	started := make(chan struct{}, 4)
	release := make(chan struct{})
	var wg sync.WaitGroup
	var over atomic.Int64
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := l.Within(ctx, func(context.Context) error {
				n := inside.Add(1)
				for {
					p := peak.Load()
					if n <= p || peak.CompareAndSwap(p, n) {
						break
					}
				}
				started <- struct{}{}
				<-release
				inside.Add(-1)
				return nil
			})
			if _, ok := isOver(err); ok {
				over.Add(1)
			} else if err != nil {
				t.Error(err)
			}
		}()
	}
	// Two get in, two bounce off immediately.
	<-started
	<-started
	deadline := time.Now().Add(2 * time.Second)
	for over.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if over.Load() != 2 {
		t.Fatalf("over-limit callers = %d, want 2", over.Load())
	}
	close(release)
	wg.Wait()
	if peak.Load() != 2 {
		t.Fatalf("peak concurrency = %d, want 2", peak.Load())
	}
	// Slots were released: the limiter admits again.
	if err := l.Within(ctx, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("slot not released: %v", err)
	}
}

func TestConcurrentLeaseExpiryFreesCrashedHolder(t *testing.T) {
	m, _ := newMgr(t)
	l := m.Concurrent("crashy", 1, 300*time.Millisecond)
	ctx := context.Background()
	// Take the only slot and never release it (simulates a crashed holder).
	if _, _, ok, err := l.TryAcquire(ctx); err != nil || !ok {
		t.Fatalf("first acquire: %v %v", ok, err)
	}
	if _, _, ok, _ := l.TryAcquire(ctx); ok {
		t.Fatal("second acquire must be refused while the lease is live")
	}
	time.Sleep(400 * time.Millisecond)
	if _, _, ok, err := l.TryAcquire(ctx); err != nil || !ok {
		t.Fatalf("lease should have expired: %v %v", ok, err)
	}
}

func TestWindowIsSliding(t *testing.T) {
	m, _ := newMgr(t)
	l := m.Window("w", 3, 500*time.Millisecond)
	ctx := context.Background()
	run := func() error { return l.Within(ctx, func(context.Context) error { return nil }) }
	for i := 0; i < 3; i++ {
		if err := run(); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	ol, ok := isOver(run())
	if !ok {
		t.Fatal("4th call inside the window must be over limit")
	}
	if ol.RetryIn <= 0 || ol.RetryIn > 500*time.Millisecond {
		t.Fatalf("retry hint %s should be within the window", ol.RetryIn)
	}
	time.Sleep(550 * time.Millisecond)
	if err := run(); err != nil {
		t.Fatalf("window must have slid: %v", err)
	}
}

func TestBucketResetsAtIntervalBoundary(t *testing.T) {
	m, _ := newMgr(t)
	l := m.Bucket("b", 2, 600*time.Millisecond)
	ctx := context.Background()
	ok := func() bool {
		_, _, ok, err := l.TryAcquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	// Align to the start of a fresh interval so the three calls fall in one bucket.
	for time.Now().UnixMilli()%600 > 100 {
		time.Sleep(5 * time.Millisecond)
	}
	if !ok() || !ok() {
		t.Fatal("first two calls must pass")
	}
	if ok() {
		t.Fatal("third call in the same bucket must be refused")
	}
	// A refused hit must not consume the next bucket's budget.
	time.Sleep(650 * time.Millisecond)
	if !ok() || !ok() {
		t.Fatal("bucket must reset with a full budget")
	}
}

func TestRedisErrorFailsClosed(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	l := New(rdb).Window("x", 1, time.Second)
	mr.Close()
	ran := false
	err := l.Within(context.Background(), func(context.Context) error { ran = true; return nil })
	if err == nil || ran {
		t.Fatalf("with Redis down the job must not run unthrottled (err=%v ran=%v)", err, ran)
	}
	if _, over := isOver(err); over {
		t.Fatal("a Redis error is a failure, not an over-limit reschedule")
	}
}

func TestWindowUsesBoundedO1HashMemoryAndMigratesLegacyZSet(t *testing.T) {
	m, rdb := newMgr(t)
	ctx := context.Background()

	// Seed a legacy ZSET under the same key to verify zero-downtime rolling-upgrade migration.
	_ = rdb.ZAdd(ctx, "kb:rl:o1win", redis.Z{Score: float64(time.Now().UnixMilli()), Member: "legacy-tok"}).Err()

	l := m.Window("o1win", 100_000, time.Minute)
	for i := 0; i < 300; i++ {
		if _, _, ok, err := l.TryAcquire(ctx); err != nil || !ok {
			t.Fatalf("acquire %d failed: ok=%v err=%v", i, ok, err)
		}
	}
	kType, err := rdb.Type(ctx, "kb:rl:o1win").Result()
	if err != nil || kType != "hash" {
		t.Fatalf("expected window limiter key type 'hash', got %q (err=%v)", kType, err)
	}
	fields, err := rdb.HLen(ctx, "kb:rl:o1win").Result()
	if err != nil || fields < 1 || fields > 26 {
		t.Fatalf("expected O(1) window hash fields in [1..26], got %d (err=%v)", fields, err)
	}
}

