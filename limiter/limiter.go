// Package limiter provides Redis-backed rate limiters shared by every worker pod and runtime
// (the Go and Ruby implementations use the same Lua script and key layout).
//
//	rl := limiter.New(rdb)
//	api := rl.Concurrent("stripe-api", 10, 5*time.Minute) // at most 10 jobs inside at once
//	err := api.Within(ctx, func(ctx context.Context) error { return callStripe(ctx) })
//
// When the limit is reached Within returns worker.OverLimitError without running fn. The worker
// engine reschedules that job after the suggested delay WITHOUT consuming a retry attempt, and
// turns it into an ordinary failure after worker.MaxReschedules reschedules (Sidekiq Enterprise
// semantics). Redis errors are returned as-is, so the job retries rather than running unthrottled.
package limiter

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/scripts"
	"github.com/iamshashank/kbatch-go/worker"
)

const (
	keyPrefix   = "kb:rl:"
	EnvRedisURL = protocol.EnvRateLimitRedisURL
)

var script = redis.NewScript(scripts.Source("rate_limit"))

type kind string

const (
	kindConcurrent kind = "concurrent"
	kindWindow     kind = "window"
	kindBucket     kind = "bucket"
)

// Manager creates limiters bound to one Redis (single-node or Redis Cluster).
type Manager struct {
	rdb       redis.UniversalClient
	ownsRedis bool
}

// New returns a Manager backed by rdb (single-node or Redis Cluster).
func New(rdb redis.UniversalClient) *Manager { return &Manager{rdb: rdb} }

// NewFromURL dials a dedicated Redis or Redis Cluster (comma-separated URLs/addrs) for rate limiters.
// Call Close() when done to release connections.
func NewFromURL(rawURL string) (*Manager, error) {
	rdb, err := protocol.DialRedisUniversal(rawURL)
	if err != nil {
		return nil, err
	}
	return &Manager{rdb: rdb, ownsRedis: true}, nil
}

// NewFromEnv returns a Manager backed by $KBATCH_RATE_LIMIT_REDIS_URL when set (supporting both
// single-node URLs and comma-separated Redis Cluster seeds), otherwise falls back to fallback
// (or $KBATCH_REDIS_URL / localhost:6379 if fallback is nil).
func NewFromEnv(fallback redis.UniversalClient) (*Manager, error) {
	if u := strings.TrimSpace(os.Getenv(EnvRedisURL)); u != "" {
		return NewFromURL(u)
	}
	if fallback != nil {
		return New(fallback), nil
	}
	u := strings.TrimSpace(os.Getenv("KBATCH_REDIS_URL"))
	if u == "" {
		u = "redis://localhost:6379/0"
	}
	return NewFromURL(u)
}

// Redis returns the underlying Redis client used by this Manager.
func (m *Manager) Redis() redis.UniversalClient { return m.rdb }

// Close closes the underlying Redis client if this Manager created it (via NewFromURL / NewFromEnv).
func (m *Manager) Close() error {
	if m.ownsRedis && m.rdb != nil {
		return m.rdb.Close()
	}
	return nil
}

// Limiter is one named limit. It is safe for concurrent use and cheap to create.
type Limiter struct {
	rdb   redis.UniversalClient
	name  string
	kind  kind
	limit int
	span  time.Duration
}

// Concurrent allows at most limit holders inside Within at once. lease bounds how long a crashed
// holder can keep its slot (set it above the longest expected call).
func (m *Manager) Concurrent(name string, limit int, lease time.Duration) *Limiter {
	return m.make(name, kindConcurrent, limit, lease)
}

// Window allows at most limit calls in any sliding interval.
func (m *Manager) Window(name string, limit int, interval time.Duration) *Limiter {
	return m.make(name, kindWindow, limit, interval)
}

// Bucket allows at most limit calls per fixed interval; the count resets at every interval
// boundary (second, minute, hour, ... aligned to the epoch).
func (m *Manager) Bucket(name string, limit int, interval time.Duration) *Limiter {
	return m.make(name, kindBucket, limit, interval)
}

func (m *Manager) make(name string, k kind, limit int, span time.Duration) *Limiter {
	if limit < 1 {
		limit = 1
	}
	if span < time.Millisecond {
		span = time.Millisecond
	}
	return &Limiter{rdb: m.rdb, name: name, kind: k, limit: limit, span: span}
}

func (l *Limiter) key() string { return keyPrefix + l.name }

// Within runs fn if the limiter admits the caller, otherwise returns worker.OverLimitError.
// For a Concurrent limiter the slot is released when fn returns.
func (l *Limiter) Within(ctx context.Context, fn func(context.Context) error) error {
	token := uuid.NewString()
	ok, retry, err := l.acquire(ctx, token)
	if err != nil {
		return fmt.Errorf("rate limiter %q: %w", l.name, err)
	}
	if !ok {
		return worker.OverLimitError{Limiter: l.name, RetryIn: retry, Poll: l.kind == kindConcurrent}
	}
	if l.kind == kindConcurrent {
		defer func() {
			// Release even if ctx was cancelled mid-job.
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			_ = l.rdb.ZRem(rctx, l.key(), token).Err()
		}()
	}
	return fn(ctx)
}

// TryAcquire reports whether the caller is admitted right now. For Concurrent limiters the
// returned release func must be called when done; for the others it is a no-op.
func (l *Limiter) TryAcquire(ctx context.Context) (release func(), retryIn time.Duration, ok bool, err error) {
	token := uuid.NewString()
	ok, retryIn, err = l.acquire(ctx, token)
	if err != nil || !ok {
		return func() {}, retryIn, false, err
	}
	if l.kind != kindConcurrent {
		return func() {}, 0, true, nil
	}
	return func() {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = l.rdb.ZRem(rctx, l.key(), token).Err()
	}, 0, true, nil
}

func (l *Limiter) acquire(ctx context.Context, token string) (bool, time.Duration, error) {
	res, err := script.Run(ctx, l.rdb, []string{l.key()},
		string(l.kind), l.limit, l.span.Milliseconds(), time.Now().UnixMilli(), token).Slice()
	if err != nil {
		return false, 0, err
	}
	if len(res) != 2 {
		return false, 0, errors.New("unexpected rate_limit reply")
	}
	allowed, _ := res[0].(int64)
	waitMS, _ := res[1].(int64)
	return allowed == 1, time.Duration(waitMS) * time.Millisecond, nil
}

// Name returns the limiter name.
func (l *Limiter) Name() string { return strings.TrimPrefix(l.key(), keyPrefix) }
