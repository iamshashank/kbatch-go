package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/iamshashank/kbatch-go/argcrypt"
	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/runtimecfg"
	"github.com/iamshashank/kbatch-go/store"
	"github.com/iamshashank/kbatch-go/telemetry"
)

// PermanentError skips remaining retry attempts and routes the job straight to Dead Letter (DLT).
type PermanentError struct{ Err error }

func (e PermanentError) Error() string { return e.Err.Error() }
func (e PermanentError) Unwrap() error { return e.Err }
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return PermanentError{Err: err}
}

// RetryAfterError overrides exponential backoff with an explicit retry delay.
type RetryAfterError struct {
	Err   error
	Delay time.Duration
}

func (e RetryAfterError) Error() string { return e.Err.Error() }
func (e RetryAfterError) Unwrap() error { return e.Err }
func RetryAfter(delay time.Duration, err error) error {
	if err == nil {
		return nil
	}
	return RetryAfterError{Err: err, Delay: delay}
}

// MaxReschedules caps how often a job may be put back by a rate limiter before the over-limit
// error is treated like an ordinary failure (consuming attempts), matching Sidekiq Enterprise.
const MaxReschedules = 20

// OverLimitError is returned by rate limiters when a job may not run yet. The engine reschedules
// the job after RetryIn WITHOUT consuming a retry attempt (up to MaxReschedules times).
type OverLimitError struct {
	Limiter string
	RetryIn time.Duration
	// Poll marks RetryIn as a polling interval rather than the exact time capacity returns
	// (concurrent limiters cannot know when a holder finishes). The engine backs off further the
	// more often the job has already been bounced.
	Poll bool
}

func (e OverLimitError) Error() string {
	return fmt.Sprintf("rate limit %q exceeded; retry in %s", e.Limiter, e.RetryIn.Round(time.Millisecond))
}

// Middleware wraps job execution on the worker (server-side), like Sidekiq server middleware.
// Call next to run the rest of the chain and the handler; do not call it to skip the job.
// Returning an error from the chain triggers the normal retry / dead-letter rules.
type Middleware func(ctx context.Context, env *protocol.Envelope, next func(context.Context) error) error

// Job exposes typed arguments and execution metadata inside a Go handler.
type Job[T any] struct {
	Envelope *protocol.Envelope
	Args     T
}

type handlerEntry struct {
	spec protocol.HandlerSpec
	fn   func(ctx context.Context, env *protocol.Envelope) error
}

// HandlerOption configures a registered Go worker handler (replaces static YAML manifests!).
type HandlerOption func(*protocol.HandlerSpec)

func Queue(q string) HandlerOption {
	return func(s *protocol.HandlerSpec) { s.Queue = protocol.SanitizeName(q) }
}
func Priority(p int) HandlerOption       { return func(s *protocol.HandlerSpec) { s.Priority = p } }
func Fairness(lane string) HandlerOption { return func(s *protocol.HandlerSpec) { s.Fairness = lane } }
func MaxAttempts(n int) HandlerOption    { return func(s *protocol.HandlerSpec) { s.MaxAttempts = n } }
func Timeout(d time.Duration) HandlerOption {
	return func(s *protocol.HandlerSpec) { s.TimeoutMS = d.Milliseconds() }
}

// Encrypted marks the job type's arguments as encrypted at rest. Clients encrypt on enqueue (they
// need the keyring) and the engine decrypts just before the handler runs.
func Encrypted() HandlerOption { return func(s *protocol.HandlerSpec) { s.Encrypt = true } }
func Uniq(ttl time.Duration) HandlerOption {
	return func(s *protocol.HandlerSpec) {
		s.Uniq = true
		s.UniqMode = protocol.UniqModeUntilExecuted
		if ttl > 0 {
			s.UniqTTLMS = ttl.Milliseconds()
		}
	}
}

// UniqWhileExecuting deduplicates only while an identical job is actively running on a worker
// (0 bytes of Redis RAM for queued jobs on Kafka).
func UniqWhileExecuting(ttl time.Duration) HandlerOption {
	return func(s *protocol.HandlerSpec) {
		s.Uniq = true
		s.UniqMode = protocol.UniqModeWhileExecuting
		if ttl > 0 {
			s.UniqTTLMS = ttl.Milliseconds()
		}
	}
}

// Mux holds registered Go job handlers and auto-publishes their routing specs to Redis on boot.
type Mux struct {
	mu       sync.RWMutex
	handlers map[string]handlerEntry
	mws      []Middleware
}

// Use appends server middleware. The first added is the outermost. Register middleware before
// the engine starts.
func (m *Mux) Use(mw ...Middleware) {
	m.mu.Lock()
	for _, f := range mw {
		if f != nil {
			m.mws = append(m.mws, f)
		}
	}
	m.mu.Unlock()
}

func (m *Mux) chain(final func(context.Context, *protocol.Envelope) error) func(context.Context, *protocol.Envelope) error {
	m.mu.RLock()
	mws := m.mws
	m.mu.RUnlock()
	if len(mws) == 0 {
		return final
	}
	return func(ctx context.Context, env *protocol.Envelope) error {
		var run func(i int, c context.Context) error
		run = func(i int, c context.Context) error {
			if i == len(mws) {
				return final(c, env)
			}
			return mws[i](c, env, func(nc context.Context) error { return run(i+1, nc) })
		}
		return run(0, ctx)
	}
}

func NewMux() *Mux {
	return &Mux{handlers: make(map[string]handlerEntry)}
}

// Register binds a strongly-typed Go function to jobType.
func Register[T any](m *Mux, jobType string, fn func(ctx context.Context, job *Job[T]) error, opts ...HandlerOption) {
	spec := protocol.HandlerSpec{
		JobType:     jobType,
		Runtime:     protocol.RuntimeGo,
		Queue:       protocol.DefaultQueue,
		Priority:    protocol.DefaultPriority,
		MaxAttempts: 5,
		TimeoutMS:   (3 * time.Minute).Milliseconds(),
	}
	for _, o := range opts {
		if o != nil {
			o(&spec)
		}
	}

	wrapped := func(ctx context.Context, env *protocol.Envelope) error {
		var typed T
		if len(env.Args) > 0 {
			raw, err := json.Marshal(env.Args)
			if err != nil {
				return Permanent(fmt.Errorf("marshal args: %w", err))
			}
			if err := json.Unmarshal(raw, &typed); err != nil {
				return Permanent(fmt.Errorf("decode args for %s: %w", jobType, err))
			}
		}
		return fn(ctx, &Job[T]{Envelope: env, Args: typed})
	}

	m.mu.Lock()
	m.handlers[jobType] = handlerEntry{spec: spec, fn: wrapped}
	m.mu.Unlock()
}

func (m *Mux) Specs() []protocol.HandlerSpec {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]protocol.HandlerSpec, 0, len(m.handlers))
	for _, h := range m.handlers {
		out = append(out, h.spec)
	}
	return out
}

// Config configures a KBatch v2 Go Worker Pool.
// Note: Workers ONLY require Redis — zero Kafka consumers, zero Kafka producers, zero rebalances!
type Config struct {
	WorkerID         string
	Concurrency      int               // defaults to max(8, runtime.NumCPU()*2) — uses all pod CPUs even on 1 Kafka partition!
	Prefetch         int               // checkout multiplier per idle slot (default 1 = zero hoarding across pods)
	Queues           []string          // optional queue whitelist (empty = all queues for "go" runtime)
	LeaseTTL         time.Duration     // default 3m
	PollIdleBackoff  time.Duration     // default 25ms when queues are empty
	AckFlushInterval time.Duration     // default 50ms micro-batch flush
	DrainTimeout     time.Duration     // 0 = 30s; negative = unlimited (wait for every job, keep renewing leases)
	GlobalFairBudget int               // default 256
	Keyring          *argcrypt.Keyring // decrypts encrypted job args; defaults to $KBATCH_ENCRYPTION_KEYS
	Telemetry        *telemetry.Recorder
	Watcher          *runtimecfg.Watcher
}

// Engine executes jobs pulled from Redis bounded ready windows across a multi-core goroutine pool.
type Engine struct {
	rdb     redis.UniversalClient
	store   *store.Store
	uniq    *protocol.UniqLocker
	mux     *Mux
	cfg     Config
	rec     *telemetry.Recorder
	watcher *runtimecfg.Watcher
	ownsW   bool

	busySlots atomic.Int64
	inflight  sync.Map // jobID -> fence string

	quiet atomic.Bool // stop fetching new jobs, keep running and renewing in-flight ones
	hbSig chan struct{}

	ackMu  sync.Mutex
	ackBuf []store.AckItem
	ackSig chan struct{}
}

// Quiet makes the engine stop fetching new jobs while in-flight jobs keep running and keep their
// leases renewed (Sidekiq's TSTP). Use it at the start of a rolling restart, then cancel Run's
// context once the pod has been drained.
func (e *Engine) Quiet() {
	if e.quiet.CompareAndSwap(false, true) {
		select {
		case e.hbSig <- struct{}{}:
		default:
		}
	}
}

// Resume undoes Quiet.
func (e *Engine) Resume() {
	if e.quiet.CompareAndSwap(true, false) {
		select {
		case e.hbSig <- struct{}{}:
		default:
		}
	}
}

// IsQuiet reports whether the engine is currently not fetching.
func (e *Engine) IsQuiet() bool { return e.quiet.Load() }

// InFlight is the number of jobs currently leased by this engine.
func (e *Engine) InFlight() int { return int(e.busySlots.Load()) }

func NewEngine(rdb redis.UniversalClient, mux *Mux, cfg Config) *Engine {
	if cfg.WorkerID == "" {
		host, _ := os.Hostname()
		cfg.WorkerID = fmt.Sprintf("go:%s:%d:%s", host, os.Getpid(), uuid.NewString()[:8])
	}
	if cfg.Concurrency <= 0 {
		n := runtime.NumCPU() * 2
		if n < 8 {
			n = 8
		}
		cfg.Concurrency = n
	}
	if cfg.Prefetch <= 0 {
		cfg.Prefetch = 1
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 3 * time.Minute
	}
	if cfg.PollIdleBackoff <= 0 {
		cfg.PollIdleBackoff = 25 * time.Millisecond
	}
	if cfg.AckFlushInterval <= 0 {
		cfg.AckFlushInterval = 50 * time.Millisecond
	}
	if cfg.DrainTimeout == 0 {
		cfg.DrainTimeout = 30 * time.Second
	}
	if cfg.GlobalFairBudget <= 0 {
		cfg.GlobalFairBudget = 256
	}
	rec := cfg.Telemetry
	if rec == nil {
		rec = telemetry.NewRecorder(telemetry.Config{})
	}
	if cfg.Keyring == nil {
		kr, err := argcrypt.FromEnv()
		if err != nil {
			rec.Log(context.Background(), "err", err).Error("invalid " + argcrypt.EnvKeys + "; encrypted jobs will fail until fixed")
		}
		cfg.Keyring = kr
	}
	w := cfg.Watcher
	ownsW := false
	if w == nil {
		w = runtimecfg.NewWatcher(rdb, 30*time.Second)
		ownsW = true
	}
	ul := protocol.NewUniqLocker(rdb, 15*time.Minute, func(jobType, jobID string, err error) {
		rec.IncCounter(telemetry.MetricUniqFailedOpen, 1, map[string]string{"job_type": jobType})
	})
	return &Engine{
		rdb:     rdb,
		store:   store.New(rdb, rec),
		uniq:    ul,
		mux:     mux,
		cfg:     cfg,
		rec:     rec,
		watcher: w,
		ownsW:   ownsW,
		ackSig:  make(chan struct{}, 1),
		hbSig:   make(chan struct{}, 1),
	}
}

// Run auto-registers handlers in Redis, starts lease renewal + liveness heartbeats + micro-batched ack flusher,
// and saturates up to Concurrency goroutines until ctx is cancelled, draining gracefully on shutdown.
func (e *Engine) Run(ctx context.Context) error {
	if e.ownsW {
		e.watcher.Start(ctx)
		defer e.watcher.Stop()
	}

	if err := runtimecfg.RegisterHandlers(ctx, e.rdb, e.mux.Specs()); err != nil {
		e.rec.Log(ctx, "err", err).Warn("failed initial handler auto-registration")
	}

	lifeCtx, cancelLife := context.WithCancel(context.Background())
	defer cancelLife()

	var bgWG sync.WaitGroup
	bgWG.Add(3)
	go func() { defer bgWG.Done(); e.renewLoop(lifeCtx) }()
	go func() { defer bgWG.Done(); e.heartbeatLoop(lifeCtx) }()
	go func() { defer bgWG.Done(); e.ackFlushLoop(lifeCtx) }()

	sem := make(chan struct{}, e.cfg.Concurrency)
	var jobWG sync.WaitGroup

	e.rec.SetGauge(telemetry.MetricWorkerTotalSlots, float64(e.cfg.Concurrency), map[string]string{"runtime": protocol.RuntimeGo})

	for {
		if ctx.Err() != nil {
			break
		}
		if e.quiet.Load() {
			select {
			case <-ctx.Done():
			case <-time.After(100 * time.Millisecond):
			}
			continue
		}
		idleSlots := e.cfg.Concurrency - int(e.busySlots.Load())
		if idleSlots <= 0 {
			select {
			case <-ctx.Done():
				break
			case <-time.After(2 * time.Millisecond):
				continue
			}
			break
		}

		pullCount := idleSlots * e.cfg.Prefetch
		if pullCount > 32 {
			pullCount = 32
		}

		// Not bound to ctx: a checkout cancelled mid-flight can still lease jobs in Redis, and those
		// must be executed here rather than wait out the full lease for reclaim.
		coCtx, coCancel := context.WithTimeout(context.Background(), 5*time.Second)
		jobs, err := e.store.CheckoutBatch(coCtx, store.CheckoutParams{
			Runtime:          protocol.RuntimeGo,
			WorkerID:         e.cfg.WorkerID,
			MaxCount:         pullCount,
			LeaseTTL:         e.cfg.LeaseTTL,
			DefaultWeight:    1.0,
			GlobalFairBudget: e.cfg.GlobalFairBudget,
			WeightSumHint:    e.watcher.WeightSumHint(),
			AllowedQueues:    e.cfg.Queues,
		})
		coCancel()
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			e.rec.Log(ctx, "err", err).Warn("checkout failed")
			select {
			case <-ctx.Done():
			case <-time.After(100 * time.Millisecond):
			}
			continue
		}
		if len(jobs) == 0 {
			select {
			case <-ctx.Done():
			case <-time.After(e.cfg.PollIdleBackoff):
			}
			continue
		}

		for _, cj := range jobs {
			e.inflight.Store(cj.JobID, cj.Fence)
			sem <- struct{}{}
			busy := e.busySlots.Add(1)
			e.rec.SetGauge(telemetry.MetricWorkerBusySlots, float64(busy), map[string]string{"runtime": protocol.RuntimeGo})

			jobWG.Add(1)
			go func(item store.CheckedOutJob) {
				defer jobWG.Done()
				defer func() {
					<-sem
					b := e.busySlots.Add(-1)
					e.rec.SetGauge(telemetry.MetricWorkerBusySlots, float64(b), map[string]string{"runtime": protocol.RuntimeGo})
				}()
				e.executeOne(lifeCtx, item)
			}(cj)
		}
	}

	// Graceful drain on shutdown.
	drained := make(chan struct{})
	go func() {
		jobWG.Wait()
		close(drained)
	}()
	if e.cfg.DrainTimeout < 0 {
		// Unlimited drain: lifeCtx stays alive so lease renewal, heartbeats and acks keep running
		// until the last job finishes. The orchestrator's termination grace period is the limit.
		<-drained
	} else {
		select {
		case <-drained:
		case <-time.After(e.cfg.DrainTimeout):
			e.rec.Log(context.Background(), "worker_id", e.cfg.WorkerID).Warn("drain timeout reached; cancelling handlers, unfinished leases will be reclaimed")
			cancelLife()
			select {
			case <-drained:
			case <-time.After(2 * time.Second):
			}
		}
	}

	cancelLife()
	bgWG.Wait()
	e.flushAcksNow(context.Background())
	_ = e.rdb.Del(context.Background(), protocol.KeyLiveWorkerPrefix+e.cfg.WorkerID).Err()
	return nil
}

func (e *Engine) executeOne(lifeCtx context.Context, item store.CheckedOutJob) {
	defer e.inflight.Delete(item.JobID)

	env, err := protocol.UnmarshalEnvelope(item.Payload)
	if err != nil {
		dltBytes, _ := json.Marshal(protocol.DLTRecord{
			ID:           item.JobID,
			Reason:       "corrupt_envelope",
			FailedAtMS:   time.Now().UnixMilli(),
			ErrorClass:   "UnmarshalError",
			ErrorMessage: err.Error(),
		})
		e.enqueueAck(store.AckItem{
			JobID:         item.JobID,
			Fence:         item.Fence,
			Status:        "dlt",
			OutboxPayload: dltBytes,
		})
		return
	}
	env.ID = item.JobID

	nowMS := time.Now().UnixMilli()
	if env.EnqueuedMS > 0 && nowMS >= env.EnqueuedMS {
		e.rec.ObserveHistogram(telemetry.MetricJobsQueueLatencyMS, float64(nowMS-env.EnqueuedMS), map[string]string{
			"queue": env.Queue,
		})
	}

	// 1. Instant cancelled-batch short-circuit (<50ms via Pub/Sub cache).
	if env.BatchID != "" && e.watcher.IsBatchCancelled(env.BatchID) {
		e.enqueueAck(store.AckItem{
			JobID:     env.ID,
			Fence:     item.Fence,
			Status:    "ok", // releases lease + uniq; ackBatchLua skips cancelled batch bitmaps
			UniqHexFP: env.UniqFP,
			UniqMode:  env.UniqMode,
			BatchID:   env.BatchID,
			BatchSeq:  env.BatchSeq,
		})
		return
	}

	// 2. Job deadline guard (exp_at / valid_till). Like Sidekiq Pro expiring jobs, an expired job
	// is skipped and counts as a batch SUCCESS: no handler run, no retry, no DLT entry.
	if env.ExpireAtMS > 0 && nowMS > env.ExpireAtMS {
		e.rec.IncCounter(telemetry.MetricJobsProcessed, 1, map[string]string{"queue": env.Queue, "status": "expired"})
		e.enqueueAck(store.AckItem{
			JobID:     env.ID,
			Fence:     item.Fence,
			Status:    store.StatusExpired,
			UniqHexFP: env.UniqFP,
			UniqMode:  env.UniqMode,
			BatchID:   env.BatchID,
			BatchSeq:  env.BatchSeq,
		})
		return
	}

	e.mux.mu.RLock()
	h, ok := e.mux.handlers[env.JobType]
	e.mux.mu.RUnlock()
	if !ok {
		dltBytes, _ := json.Marshal(protocol.DLTRecord{
			ID:           env.ID,
			Reason:       "unregistered_handler",
			FailedAtMS:   nowMS,
			ErrorClass:   "HandlerNotFoundError",
			ErrorMessage: "no Go handler registered for " + env.JobType,
			Envelope:     env,
		})
		e.enqueueAck(store.AckItem{
			JobID:         env.ID,
			Fence:         item.Fence,
			Status:        "dlt",
			UniqHexFP:     env.UniqFP,
			UniqMode:      env.UniqMode,
			OutboxPayload: dltBytes,
			BatchID:       env.BatchID,
			BatchSeq:      env.BatchSeq,
		})
		return
	}

	timeout := time.Duration(h.spec.TimeoutMS) * time.Millisecond
	if qCfg, hasQ := e.watcher.Queue(env.Queue); hasQ && qCfg.TimeoutMS > 0 {
		timeout = time.Duration(qCfg.TimeoutMS) * time.Millisecond
	}
	if timeout <= 0 {
		timeout = 3 * time.Minute
	}

	// 3. Execution-time uniqueness guard (uniq_mode == "while_executing"): 0 Redis bytes while queued!
	if env.UniqMode == protocol.UniqModeWhileExecuting && env.UniqFP != "" {
		uTTL := time.Duration(env.UniqTTLSec) * time.Second
		minTTL := max(timeout, e.cfg.LeaseTTL) + 30*time.Second
		if uTTL < minTTL {
			uTTL = minTTL
		}
		if !e.uniq.AcquireExec(lifeCtx, env.JobType, env.UniqFP, env.ID, uTTL) {
			e.rec.IncCounter(telemetry.MetricUniqDeduped, 1, map[string]string{"job_type": env.JobType})
			e.enqueueAck(store.AckItem{
				JobID:     env.ID,
				Fence:     item.Fence,
				Status:    "ok",
				UniqHexFP: env.UniqFP,
				UniqMode:  env.UniqMode,
				BatchID:   env.BatchID,
				BatchSeq:  env.BatchSeq,
			})
			return
		}
	}

	spanCtx, _, finishSpan := e.rec.StartSpan(lifeCtx, "kbatch.perform."+env.JobType, "CONSUMER", env.TraceParent, env.TraceState, map[string]string{
		"job.id":     env.ID,
		"job.type":   env.JobType,
		"job.queue":  env.Queue,
		"job.tenant": env.TenantID,
		"batch.id":   env.BatchID,
	})
	execCtx, cancelExec := context.WithTimeout(spanCtx, timeout)
	start := time.Now()

	var runErr error
	var stackTrace string
	func() {
		defer func() {
			if r := recover(); r != nil {
				stackTrace = string(debug.Stack())
				runErr = fmt.Errorf("panic: %v", r)
			}
		}()
		runErr = e.mux.chain(func(c context.Context, en *protocol.Envelope) error {
			run := en
			if argcrypt.IsEncrypted(en.Args) {
				// Decrypt only for the handler, on a copy: middleware (logging!) and the retry /
				// DLT envelopes built from env keep the encrypted form.
				plain, derr := e.cfg.Keyring.Decrypt(en.Args)
				if derr != nil {
					return fmt.Errorf("decrypt job args: %w", derr)
				}
				cp := *en
				cp.Args = plain
				run = &cp
			}
			return h.fn(c, run)
		})(execCtx, env)
	}()
	cancelExec()
	finishSpan(runErr)

	durMS := time.Since(start).Milliseconds()
	if durMS < 1 {
		durMS = 1
	}
	e.rec.ObserveHistogram(telemetry.MetricJobsDurationMS, float64(durMS), map[string]string{
		"job_type": env.JobType,
		"queue":    env.Queue,
	})

	if runErr == nil {
		e.rec.IncCounter(telemetry.MetricJobsProcessed, 1, map[string]string{"queue": env.Queue, "status": "ok"})
		e.enqueueAck(store.AckItem{
			JobID:      env.ID,
			Fence:      item.Fence,
			Status:     "ok",
			DurationMS: durMS,
			UniqHexFP:  env.UniqFP,
			UniqMode:   env.UniqMode,
			BatchID:    env.BatchID,
			BatchSeq:   env.BatchSeq,
		})
		return
	}

	// A rate limiter said "not yet": put the job back without consuming an attempt. After
	// MaxReschedules the over-limit error falls through and counts as an ordinary failure.
	var olErr OverLimitError
	if errors.As(runErr, &olErr) && env.Resched < MaxReschedules {
		delay := olErr.RetryIn
		if delay < time.Second {
			delay = time.Second
		}
		if olErr.Poll {
			delay += min(time.Duration(env.Resched)*2*time.Second, 30*time.Second)
		}
		delay += time.Duration(rand.Int64N(int64(delay/4) + int64(500*time.Millisecond)))
		re := *env
		re.Resched++
		re.RunAtMS = time.Now().Add(delay).UnixMilli()
		re.LastError = runErr.Error()
		re.LastErrCls = "OverLimitError"
		reBytes, _ := re.MarshalJSONBytes()
		e.rec.IncCounter(telemetry.MetricJobsProcessed, 1, map[string]string{"queue": env.Queue, "status": "resched"})
		e.enqueueAck(store.AckItem{
			JobID:         env.ID,
			Fence:         item.Fence,
			Status:        store.StatusResched,
			DurationMS:    durMS,
			UniqHexFP:     env.UniqFP,
			UniqMode:      env.UniqMode,
			OutboxPayload: reBytes,
			BatchID:       env.BatchID,
			BatchSeq:      env.BatchSeq,
		})
		return
	}

	// Failure classification: PermanentError or exhausted retries -> DLT; otherwise backoff retry!
	var permErr PermanentError
	isPermanent := errors.As(runErr, &permErr)
	nextAttempt := env.Attempt + 1

	if isPermanent || nextAttempt > env.MaxAttempts {
		reason := "retries_exhausted"
		if isPermanent {
			reason = "permanent_error"
		}
		dltBytes, _ := json.Marshal(protocol.DLTRecord{
			ID:           env.ID,
			Reason:       reason,
			FailedAtMS:   time.Now().UnixMilli(),
			ErrorClass:   fmt.Sprintf("%T", runErr),
			ErrorMessage: runErr.Error(),
			Backtrace:    stackTrace,
			Envelope:     env,
		})
		e.rec.IncCounter(telemetry.MetricJobsProcessed, 1, map[string]string{"queue": env.Queue, "status": "dlt"})
		e.enqueueAck(store.AckItem{
			JobID:         env.ID,
			Fence:         item.Fence,
			Status:        "dlt",
			DurationMS:    durMS,
			UniqHexFP:     env.UniqFP,
			UniqMode:      env.UniqMode,
			OutboxPayload: dltBytes,
			BatchID:       env.BatchID,
			BatchSeq:      env.BatchSeq,
		})
		return
	}

	delay := ComputeBackoff(nextAttempt)
	var raErr RetryAfterError
	if errors.As(runErr, &raErr) && raErr.Delay > 0 {
		delay = raErr.Delay
	}

	retryEnv := *env
	retryEnv.Attempt = nextAttempt
	retryEnv.RunAtMS = time.Now().Add(delay).UnixMilli()
	retryEnv.LastError = runErr.Error()
	retryEnv.LastErrCls = fmt.Sprintf("%T", runErr)
	retryBytes, _ := retryEnv.MarshalJSONBytes()

	e.rec.IncCounter(telemetry.MetricJobsProcessed, 1, map[string]string{"queue": env.Queue, "status": "retry"})
	e.enqueueAck(store.AckItem{
		JobID:         env.ID,
		Fence:         item.Fence,
		Status:        "retry",
		DurationMS:    durMS,
		UniqHexFP:     env.UniqFP,
		UniqMode:      env.UniqMode,
		OutboxPayload: retryBytes,
		BatchID:       env.BatchID,
		BatchSeq:      env.BatchSeq,
	})
}

func (e *Engine) enqueueAck(it store.AckItem) {
	e.ackMu.Lock()
	e.ackBuf = append(e.ackBuf, it)
	shouldSignal := len(e.ackBuf) >= 32
	e.ackMu.Unlock()
	if shouldSignal {
		select {
		case e.ackSig <- struct{}{}:
		default:
		}
	}
}

func (e *Engine) ackFlushLoop(ctx context.Context) {
	t := time.NewTicker(e.cfg.AckFlushInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.ackSig:
			e.flushAcksNow(ctx)
		case <-t.C:
			e.flushAcksNow(ctx)
		}
	}
}

func (e *Engine) flushAcksNow(ctx context.Context) {
	for {
		e.ackMu.Lock()
		if len(e.ackBuf) == 0 {
			e.ackMu.Unlock()
			return
		}
		n := len(e.ackBuf)
		if n > 64 {
			n = 64
		}
		chunk := make([]store.AckItem, n)
		copy(chunk, e.ackBuf[:n])
		e.ackBuf = e.ackBuf[n:]
		e.ackMu.Unlock()

		fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, err := e.store.AckBatch(fctx, chunk)
		cancel()
		if err != nil {
			// Put chunk back at the front so transient Redis blips never lose acks.
			e.ackMu.Lock()
			e.ackBuf = append(chunk, e.ackBuf...)
			e.ackMu.Unlock()
			return
		}
	}
}

func (e *Engine) renewLoop(ctx context.Context) {
	interval := e.cfg.LeaseTTL / 3
	if interval < time.Second {
		interval = time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			var pairs [][2]string
			e.inflight.Range(func(k, v interface{}) bool {
				pairs = append(pairs, [2]string{k.(string), v.(string)})
				return true
			})
			if len(pairs) > 0 {
				rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
				_, _ = e.store.RenewLeases(rctx, pairs, e.cfg.LeaseTTL)
				cancel()
			}
		}
	}
}

func (e *Engine) heartbeatLoop(ctx context.Context) {
	startedMS := time.Now().UnixMilli()
	hostname, _ := os.Hostname()
	writeHB := func() {
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		hb, _ := json.Marshal(map[string]interface{}{
			"worker_id":   e.cfg.WorkerID,
			"runtime":     protocol.RuntimeGo,
			"hostname":    hostname,
			"pid":         os.Getpid(),
			"busy_slots":  e.busySlots.Load(),
			"total_slots": e.cfg.Concurrency,
			"queues":      e.cfg.Queues,
			"quiet":       e.quiet.Load(),
			"rss_mb":      m.Sys / (1024 * 1024),
			"started_ms":  startedMS,
			"updated_ms":  time.Now().UnixMilli(),
		})
		_ = e.rdb.Set(ctx, protocol.KeyLiveWorkerPrefix+e.cfg.WorkerID, string(hb), 60*time.Second).Err()
	}
	writeHB()
	t := time.NewTicker(15 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			writeHB()
		case <-e.hbSig:
			writeHB()
		}
	}
}

// BackoffBase is the deterministic part of the retry delay: min(24h, 5s + attempt^4).
func BackoffBase(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	sec := 5.0 + math.Pow(float64(attempt), 4)
	if sec > 86400 {
		sec = 86400
	}
	return time.Duration(sec * float64(time.Second))
}

// ComputeBackoff is BackoffBase plus Sidekiq-style jitter, rand(0..9) * (attempt+1) seconds, so
// a burst of jobs that failed together (a downstream outage) do not all retry in the same second.
func ComputeBackoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	jitter := time.Duration(rand.IntN(10)*(attempt+1)) * time.Second
	d := BackoffBase(attempt) + jitter
	if d > 24*time.Hour {
		d = 24 * time.Hour
	}
	return d
}
