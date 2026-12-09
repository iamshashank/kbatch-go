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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/scripts"
	"github.com/iamshashank/kbatch-go/worker"
)

const (
	keyPrefix              = "kb:rl:"
	EnvRedisURL            = protocol.EnvRateLimitRedisURL
	EnvRateLimitingEnabled = "KBATCH_RATE_LIMITING_ENABLED"
	cfgCacheTTL            = 2 * time.Second
)

// RuleOverride is a live per-limiter configuration stored in kb:cfg:ratelimits (via Web UI or API).
type RuleOverride struct {
	Name    string `json:"name"`
	Kind    string `json:"kind"`
	Limit   int    `json:"limit"`
	SpanMS  int64  `json:"span_ms"`
	Enabled bool   `json:"enabled"`
}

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
	disabled  atomic.Bool

	cfgMu       sync.RWMutex
	cfgSyncedAt time.Time
	clusterOn   bool
	rules       map[string]RuleOverride
}

func envRateLimitingDisabled() bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv(EnvRateLimitingEnabled)))
	return v == "0" || v == "false" || v == "off" || v == "no"
}

// New returns a Manager backed by rdb (single-node or Redis Cluster).
func New(rdb redis.UniversalClient) *Manager {
	m := &Manager{rdb: rdb, clusterOn: true}
	m.disabled.Store(envRateLimitingDisabled())
	return m
}

// NewFromURL dials a dedicated Redis or Redis Cluster (comma-separated URLs/addrs) for rate limiters.
// Call Close() when done to release connections.
func NewFromURL(rawURL string) (*Manager, error) {
	rdb, err := protocol.DialRedisUniversal(rawURL)
	if err != nil {
		return nil, err
	}
	m := &Manager{rdb: rdb, ownsRedis: true, clusterOn: true}
	m.disabled.Store(envRateLimitingDisabled())
	return m, nil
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

// SetDisabled toggles local rate-limiting bypass for all limiters created by this Manager.
// When disabled, Within runs fn immediately and TryAcquire succeeds with zero Redis calls.
func (m *Manager) SetDisabled(disabled bool) { m.disabled.Store(disabled) }

// Disabled reports whether rate limiting is locally disabled on this Manager.
func (m *Manager) Disabled() bool { return m.disabled.Load() }

// syncConfig refreshes kb:cfg:cluster["rate_limiting_enabled"] and kb:cfg:ratelimits at most
// once every cfgCacheTTL (2s) so hot paths pay zero extra Redis RTTs.
func (m *Manager) syncConfig(ctx context.Context) (bool, map[string]RuleOverride) {
	if m == nil || m.rdb == nil {
		return true, nil
	}
	now := time.Now()
	m.cfgMu.RLock()
	fresh := !m.cfgSyncedAt.IsZero() && now.Sub(m.cfgSyncedAt) < cfgCacheTTL
	on, rules := m.clusterOn, m.rules
	m.cfgMu.RUnlock()
	if fresh {
		return on, rules
	}

	rctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	pipe := m.rdb.Pipeline()
	enCmd := pipe.HGet(rctx, protocol.KeyCfgCluster, "rate_limiting_enabled")
	rulesCmd := pipe.HGetAll(rctx, protocol.KeyCfgRateLimits)
	_, _ = pipe.Exec(rctx)

	clusterOn := true
	if raw, err := enCmd.Result(); err == nil {
		v := strings.ToLower(strings.TrimSpace(raw))
		if v == "0" || v == "false" || v == "off" || v == "no" {
			clusterOn = false
		}
	}
	parsed := make(map[string]RuleOverride)
	if rawMap, err := rulesCmd.Result(); err == nil {
		for k, raw := range rawMap {
			var ro RuleOverride
			if json.Unmarshal([]byte(raw), &ro) == nil {
				if ro.Name == "" {
					ro.Name = k
				}
				parsed[k] = ro
			}
		}
	}

	m.cfgMu.Lock()
	m.cfgSyncedAt = now
	m.clusterOn = clusterOn
	m.rules = parsed
	m.cfgMu.Unlock()
	return clusterOn, parsed
}

// Limiter is one named limit. It is safe for concurrent use and cheap to create.
type Limiter struct {
	mgr   *Manager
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
	return &Limiter{mgr: m, rdb: m.rdb, name: name, kind: k, limit: limit, span: span}
}

func (l *Limiter) key() string { return keyPrefix + l.name }

// effective resolves whether this limiter is active and its effective (kind, limit, spanMS),
// honoring local Manager.Disabled(), cluster kb:cfg:cluster["rate_limiting_enabled"], and
// per-limiter overrides in kb:cfg:ratelimits.
func (l *Limiter) effective(ctx context.Context) (active bool, k kind, limit int, spanMS int64) {
	k = l.kind
	limit = l.limit
	spanMS = l.span.Milliseconds()
	if l.mgr != nil && l.mgr.Disabled() {
		return false, k, limit, spanMS
	}
	if l.mgr != nil {
		clusterOn, rules := l.mgr.syncConfig(ctx)
		if !clusterOn {
			return false, k, limit, spanMS
		}
		if ro, ok := rules[l.name]; ok {
			if !ro.Enabled {
				return false, k, limit, spanMS
			}
			if ro.Kind == string(kindConcurrent) || ro.Kind == string(kindWindow) || ro.Kind == string(kindBucket) {
				k = kind(ro.Kind)
			}
			if ro.Limit >= 1 {
				limit = ro.Limit
			}
			if ro.SpanMS >= 1 {
				spanMS = ro.SpanMS
			}
		}
	}
	return true, k, limit, spanMS
}

// Within runs fn if the limiter admits the caller, otherwise returns worker.OverLimitError.
// For a Concurrent limiter the slot is released when fn returns.
func (l *Limiter) Within(ctx context.Context, fn func(context.Context) error) error {
	active, k, limit, spanMS := l.effective(ctx)
	if !active {
		return fn(ctx)
	}
	token := uuid.NewString()
	ok, retry, err := l.acquire(ctx, token, k, limit, spanMS)
	if err != nil {
		return fmt.Errorf("rate limiter %q: %w", l.name, err)
	}
	if !ok {
		return worker.OverLimitError{Limiter: l.name, RetryIn: retry, Poll: k == kindConcurrent}
	}
	if k == kindConcurrent {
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
	active, k, limit, spanMS := l.effective(ctx)
	if !active {
		return func() {}, 0, true, nil
	}
	token := uuid.NewString()
	ok, retryIn, err = l.acquire(ctx, token, k, limit, spanMS)
	if err != nil || !ok {
		return func() {}, retryIn, false, err
	}
	if k != kindConcurrent {
		return func() {}, 0, true, nil
	}
	return func() {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = l.rdb.ZRem(rctx, l.key(), token).Err()
	}, 0, true, nil
}

func (l *Limiter) acquire(ctx context.Context, token string, k kind, limit int, spanMS int64) (bool, time.Duration, error) {
	res, err := script.Run(ctx, l.rdb, []string{l.key()},
		string(k), limit, spanMS, time.Now().UnixMilli(), token).Slice()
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
