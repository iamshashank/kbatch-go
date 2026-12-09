package client

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/iamshashank/kbatch-go/argcrypt"
	"github.com/iamshashank/kbatch-go/kafkabus"
	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/runtimecfg"
	"github.com/iamshashank/kbatch-go/store"
	"github.com/iamshashank/kbatch-go/telemetry"
)

var (
	ErrEmptyJobType          = errors.New("kbatch: job_type must not be empty")
	ErrScheduleHorizonExceed = errors.New("kbatch: run_at exceeds max_schedule_horizon (14d)")
	// ErrSkipJob is returned by a ClientMiddleware to cancel one job: it is neither produced nor
	// counted in its batch, and its result reports Skipped.
	ErrSkipJob = errors.New("kbatch: job skipped by client middleware")
	// ErrNoEncryptionKeys is returned when a job needs encrypted args but no keyring is configured.
	ErrNoEncryptionKeys = errors.New("kbatch: encrypted args requested but no keys configured (" + argcrypt.EnvKeys + ")")
)

// ClientMiddleware runs on the enqueue side (like Sidekiq client middleware) once per job, after
// the envelope is built and before uniqueness is claimed and the job is produced. It may mutate
// env (args, queue, priority, trace headers). Return ErrSkipJob to cancel the job, or any other
// error to fail the whole enqueue call.
type ClientMiddleware func(ctx context.Context, env *protocol.Envelope) error

const MaxScheduleHorizon = 14 * 24 * time.Hour

// Config configures a KBatch v2 Client (only Brokers + RedisURL required; zero YAML manifests).
type Config struct {
	Brokers   []string
	RedisURL  string
	Redis     redis.UniversalClient
	// RateLimitRedisURL optionally points distributed rate limiters at a dedicated Redis or
	// comma-separated Redis Cluster (default: $KBATCH_RATE_LIMIT_REDIS_URL; empty reuses Redis).
	RateLimitRedisURL string
	RateLimitRedis    redis.UniversalClient
	Producer          kafkabus.Producer
	Telemetry         *telemetry.Recorder
	Watcher           *runtimecfg.Watcher
	// Keyring encrypts job args for handlers marked Encrypted (default: $KBATCH_ENCRYPTION_KEYS).
	Keyring *argcrypt.Keyring
	// DisableSpill makes a failed Kafka produce return an error instead of spilling the job to the
	// Redis outbox (see Spooled).
	DisableSpill bool
	// MaxSpillSize caps how many items client spill will buffer in kb:outbox:callbacks while Kafka
	// is down (<= 0 defaults to 100,000) so Redis coordinator memory cannot be exhausted.
	MaxSpillSize int
	// Middleware is the initial client middleware chain; more can be added with Use.
	Middleware []ClientMiddleware
}

// Client is the stateless Producer & Batch handle for Go applications.
type Client struct {
	rdb         redis.UniversalClient
	ownsRedis   bool
	rlRdb       redis.UniversalClient
	ownsRLRedis bool
	prod        kafkabus.Producer
	ownsProd    bool
	store     *store.Store
	uniq      *protocol.UniqLocker
	watcher   *runtimecfg.Watcher
	ownsWatch bool
	rec       *telemetry.Recorder

	keyring      *argcrypt.Keyring
	noSpill      bool
	maxSpillSize int
	mwMu         sync.RWMutex
	middleware   []ClientMiddleware
}

// Use appends client middleware (first added runs first).
func (c *Client) Use(mw ...ClientMiddleware) {
	c.mwMu.Lock()
	for _, m := range mw {
		if m != nil {
			c.middleware = append(c.middleware, m)
		}
	}
	c.mwMu.Unlock()
}

// NewFromEnv initializes a Client using KBATCH_BROKERS (default localhost:9092)
// and KBATCH_REDIS_URL (default redis://localhost:6379/0).
func NewFromEnv(ctx context.Context) (*Client, error) {
	brokersRaw := os.Getenv("KBATCH_BROKERS")
	var brokers []string
	for _, b := range strings.Split(brokersRaw, ",") {
		if strings.TrimSpace(b) != "" {
			brokers = append(brokers, strings.TrimSpace(b))
		}
	}
	if len(brokers) == 0 {
		brokers = []string{"localhost:9092"}
	}
	redisURL := os.Getenv("KBATCH_REDIS_URL")
	if redisURL == "" {
		redisURL = "redis://localhost:6379/0"
	}
	return New(ctx, Config{
		Brokers:           brokers,
		RedisURL:          redisURL,
		RateLimitRedisURL: strings.TrimSpace(os.Getenv(protocol.EnvRateLimitRedisURL)),
	})
}

func New(ctx context.Context, cfg Config) (*Client, error) {
	rec := cfg.Telemetry
	if rec == nil {
		rec = telemetry.NewRecorder(telemetry.Config{})
	}

	rdb := cfg.Redis
	ownsRedis := false
	if rdb == nil {
		u := cfg.RedisURL
		if u == "" {
			u = "redis://localhost:6379/0"
		}
		opt, err := redis.ParseURL(u)
		if err != nil {
			return nil, err
		}
		rdb = redis.NewClient(opt)
		ownsRedis = true
	}

	rlRdb := cfg.RateLimitRedis
	ownsRLRedis := false
	if rlRdb == nil {
		if u := strings.TrimSpace(cfg.RateLimitRedisURL); u != "" {
			var rerr error
			rlRdb, rerr = protocol.DialRedisUniversal(u)
			if rerr != nil {
				if ownsRedis {
					_ = rdb.Close()
				}
				return nil, rerr
			}
			ownsRLRedis = true
		} else {
			rlRdb = rdb
		}
	}

	prod := cfg.Producer
	ownsProd := false
	if prod == nil {
		fb, err := kafkabus.NewFranzBus(cfg.Brokers)
		if err != nil {
			if ownsRLRedis {
				_ = rlRdb.Close()
			}
			if ownsRedis {
				_ = rdb.Close()
			}
			return nil, err
		}
		prod = fb
		ownsProd = true
	}

	watcher := cfg.Watcher
	ownsWatch := false
	if watcher == nil {
		watcher = runtimecfg.NewWatcher(rdb, 30*time.Second)
		watcher.Start(ctx)
		ownsWatch = true
	}

	ul := protocol.NewUniqLocker(rdb, 24*time.Hour, func(jobType, jobID string, err error) {
		rec.IncCounter(telemetry.MetricUniqFailedOpen, 1, map[string]string{"job_type": jobType})
		rec.Log(ctx, "job_type", jobType, "job_id", jobID, "err", err).Warn("uniq claim failed open")
	})

	kr := cfg.Keyring
	if kr == nil {
		var kerr error
		kr, kerr = argcrypt.FromEnv()
		if kerr != nil {
			rec.Log(ctx, "err", kerr).Error("invalid " + argcrypt.EnvKeys + "; encrypted enqueues will fail")
		}
	}

	return &Client{
		keyring:      kr,
		noSpill:      cfg.DisableSpill,
		maxSpillSize: cfg.MaxSpillSize,
		middleware:   append([]ClientMiddleware(nil), cfg.Middleware...),
		rdb:         rdb,
		ownsRedis:   ownsRedis,
		rlRdb:       rlRdb,
		ownsRLRedis: ownsRLRedis,
		prod:        prod,
		ownsProd:    ownsProd,
		store:       store.New(rdb, rec),
		uniq:        ul,
		watcher:     watcher,
		ownsWatch:   ownsWatch,
		rec:         rec,
	}, nil
}

func (c *Client) Redis() redis.UniversalClient          { return c.rdb }
func (c *Client) RateLimitRedis() redis.UniversalClient { return c.rlRdb }
func (c *Client) Store() *store.Store                   { return c.store }
func (c *Client) Watcher() *runtimecfg.Watcher          { return c.watcher }
func (c *Client) Telemetry() *telemetry.Recorder        { return c.rec }
func (c *Client) Producer() kafkabus.Producer           { return c.prod }

func (c *Client) Close() error {
	if c.ownsWatch && c.watcher != nil {
		c.watcher.Stop()
	}
	if c.ownsProd && c.prod != nil {
		c.prod.Close()
	}
	var firstErr error
	if c.ownsRLRedis && c.rlRdb != nil {
		firstErr = c.rlRdb.Close()
	}
	if c.ownsRedis && c.rdb != nil {
		if err := c.rdb.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// JobOption customizes an individual enqueued or batch-pushed job.
type JobOption func(*jobOptions)

type jobOptions struct {
	id          string
	runtime     string
	queue       string
	priority    *int
	fairness    string
	tenantID    string
	maxAttempts *int
	uniq        *bool
	uniqMode    string
	uniqTTL     time.Duration
	runAt       time.Time
	expireAt    time.Time
	encrypt     *bool
}

func WithJobID(id string) JobOption        { return func(o *jobOptions) { o.id = id } }
func WithRuntime(rt string) JobOption      { return func(o *jobOptions) { o.runtime = rt } }
func WithQueue(q string) JobOption         { return func(o *jobOptions) { o.queue = q } }
func WithPriority(p int) JobOption         { return func(o *jobOptions) { o.priority = &p } }
func WithFairness(lane string) JobOption   { return func(o *jobOptions) { o.fairness = lane } }
func WithTenant(tenantID string) JobOption { return func(o *jobOptions) { o.tenantID = tenantID } }
func WithMaxAttempts(n int) JobOption      { return func(o *jobOptions) { o.maxAttempts = &n } }
func WithUniq(ttl time.Duration) JobOption {
	b := true
	return func(o *jobOptions) { o.uniq = &b; o.uniqMode = protocol.UniqModeUntilExecuted; o.uniqTTL = ttl }
}
// WithUniqWhileExecuting deduplicates only while an identical job is actively executing on a worker
// (0 bytes of Redis RAM while jobs wait in Kafka backlogs or delay tiers).
func WithUniqWhileExecuting(ttl time.Duration) JobOption {
	b := true
	return func(o *jobOptions) { o.uniq = &b; o.uniqMode = protocol.UniqModeWhileExecuting; o.uniqTTL = ttl }
}
func WithoutUniq() JobOption              { b := false; return func(o *jobOptions) { o.uniq = &b } }
func WithRunAt(t time.Time) JobOption     { return func(o *jobOptions) { o.runAt = t } }
func WithDelay(d time.Duration) JobOption { return func(o *jobOptions) { o.runAt = time.Now().Add(d) } }
func WithExpireAt(t time.Time) JobOption  { return func(o *jobOptions) { o.expireAt = t } }

// WithEncryptedArgs encrypts this job's args at rest even if its handler is not marked Encrypted.
func WithEncryptedArgs() JobOption { b := true; return func(o *jobOptions) { o.encrypt = &b } }

// WithoutEncryptedArgs sends this job's args in plaintext even if its handler is marked Encrypted.
func WithoutEncryptedArgs() JobOption { b := false; return func(o *jobOptions) { o.encrypt = &b } }

// JobInput represents one item in EnqueueMany or Batch.PushMany.
type JobInput struct {
	JobType string
	Args    interface{} // struct or map[string]interface{}
	Options []JobOption
}

// EnqueueResult reports the outcome of Enqueue / EnqueueMany.
type EnqueueResult struct {
	JobID     string
	Deduped   bool // true if skipped because an identical uniq job is already active
	Topic     string
	Partition int32
	Offset    int64
	Err       error // non-nil if this job was neither written to Kafka nor spilled to the outbox
	// Spooled is true when Kafka rejected the produce and the job was durably spilled to the Redis
	// outbox instead; the control plane forwards it to Kafka as soon as the cluster recovers. The
	// job counts as accepted (Delivered) and keeps its place in its batch.
	Spooled bool
	Skipped bool // cancelled by a ClientMiddleware (ErrSkipJob)
}

// Delivered reports whether the job was durably accepted (by Kafka, or spilled to the Redis outbox).
func (r EnqueueResult) Delivered() bool { return !r.Deduped && !r.Skipped && r.Err == nil }

var errNotProduced = errors.New("kbatch: job not produced")

// Enqueue publishes a single standalone job (or delayed job when WithDelay / WithRunAt is passed).
func (c *Client) Enqueue(ctx context.Context, jobType string, args interface{}, opts ...JobOption) (EnqueueResult, error) {
	results, err := c.EnqueueMany(ctx, []JobInput{{JobType: jobType, Args: args, Options: opts}})
	if err != nil {
		return EnqueueResult{}, err
	}
	return results[0], nil
}

// EnqueueIn schedules a delayed job to run after delay via unified kbatch.delayed (zero client dual-write).
func (c *Client) EnqueueIn(ctx context.Context, delay time.Duration, jobType string, args interface{}, opts ...JobOption) (EnqueueResult, error) {
	opts = append(opts, WithDelay(delay))
	return c.Enqueue(ctx, jobType, args, opts...)
}

// EnqueueMany validates, claims pipelined uniqueness locks, injects W3C traceparent,
// and publishes up to thousands of jobs in 500-record Kafka batches.
func (c *Client) EnqueueMany(ctx context.Context, inputs []JobInput) ([]EnqueueResult, error) {
	return c.publishJobs(ctx, "", 0, inputs)
}

func (c *Client) publishJobs(ctx context.Context, batchID string, seqStart int64, inputs []JobInput) ([]EnqueueResult, error) {
	out := make([]EnqueueResult, len(inputs))
	if len(inputs) == 0 {
		return out, nil
	}

	for i := range out {
		out[i].Err = errNotProduced
	}

	spanCtx, sc, finishSpan := c.rec.StartSpan(ctx, "kbatch.produce", "PRODUCER", "", "", map[string]string{
		"batch_size": strconv.Itoa(len(inputs)),
		"batch_id":   batchID,
	})
	var retErr error
	defer func() { finishSpan(retErr) }()

	now := time.Now()
	nowMS := now.UnixMilli()

	c.mwMu.RLock()
	mws := c.middleware
	c.mwMu.RUnlock()

	envs := make([]*protocol.Envelope, len(inputs))
	encrypt := make([]bool, len(inputs))
	isUniq := make([]bool, len(inputs))
	uniqTTLs := make([]time.Duration, len(inputs))
	var uniqClaims []protocol.UniqClaimItem
	var uniqIndices []int

	for i, in := range inputs {
		jt := strings.TrimSpace(in.JobType)
		if jt == "" {
			retErr = ErrEmptyJobType
			return nil, retErr
		}
		var jo jobOptions
		for _, fn := range in.Options {
			if fn != nil {
				fn(&jo)
			}
		}

		argsMap, err := toArgsMap(in.Args)
		if err != nil {
			retErr = err
			return nil, retErr
		}

		spec, hasSpec := c.watcher.Handler(jt)
		rt := jo.runtime
		if rt == "" {
			if hasSpec && spec.Runtime != "" {
				rt = spec.Runtime
			} else if strings.Contains(jt, "::") {
				// Idiomatic Ruby class name convention (e.g. "Orders::SyncWorker") routes to Ruby automatically!
				rt = protocol.RuntimeRuby
			} else {
				rt = protocol.RuntimeGo
			}
		}

		q := jo.queue
		if q == "" {
			if hasSpec && spec.Queue != "" {
				q = spec.Queue
			} else if !hasSpec && jo.runtime == "" && !strings.Contains(jt, "::") {
				q = protocol.DefaultQueue
			} else {
				q = protocol.DefaultQueue
			}
		}

		prio := protocol.DefaultPriority
		if hasSpec && spec.Priority > 0 {
			prio = spec.Priority
		}
		if jo.priority != nil {
			prio = *jo.priority
		}

		fair := jo.fairness
		if fair == "" && hasSpec {
			fair = spec.Fairness
		}

		maxAtt := 5
		if hasSpec && spec.MaxAttempts > 0 {
			maxAtt = spec.MaxAttempts
		}
		if jo.maxAttempts != nil {
			maxAtt = *jo.maxAttempts
		}

		useUniq := hasSpec && spec.Uniq
		if jo.uniq != nil {
			useUniq = *jo.uniq
		}
		uMode := jo.uniqMode
		if uMode == "" && hasSpec {
			uMode = spec.UniqMode
		}
		if uMode != protocol.UniqModeWhileExecuting {
			uMode = protocol.UniqModeUntilExecuted
		}
		uTTL := jo.uniqTTL
		if uTTL <= 0 && hasSpec && spec.UniqTTLMS > 0 {
			uTTL = time.Duration(spec.UniqTTLMS) * time.Millisecond
		}
		if uTTL <= 0 {
			if uMode == protocol.UniqModeWhileExecuting {
				uTTL = 15 * time.Minute
			} else {
				uTTL = 24 * time.Hour
			}
		}

		jid := jo.id
		if jid == "" {
			jid = uuid.NewString()
		}

		var runAtMS int64
		if !jo.runAt.IsZero() && jo.runAt.After(now) {
			if jo.runAt.Sub(now) > MaxScheduleHorizon {
				retErr = ErrScheduleHorizonExceed
				return nil, retErr
			}
			runAtMS = jo.runAt.UnixMilli()
		}

		var expAtMS int64
		if !jo.expireAt.IsZero() {
			expAtMS = jo.expireAt.UnixMilli()
		}

		env := &protocol.Envelope{
			Version:     protocol.WireVersion,
			ID:          jid,
			JobType:     jt,
			Runtime:     rt,
			Queue:       protocol.SanitizeName(q),
			Priority:    prio,
			Fairness:    fair,
			TenantID:    jo.tenantID,
			Args:        argsMap,
			BatchID:     batchID,
			Attempt:     0,
			MaxAttempts: maxAtt,
			RunAtMS:     runAtMS,
			ExpireAtMS:  expAtMS,
			EnqueuedMS:  nowMS,
			TraceParent: sc.FormatTraceParent(),
			TraceState:  sc.TraceState,
		}
		envs[i] = env
		out[i].JobID = jid
		isUniq[i] = useUniq
		uniqTTLs[i] = uTTL

		skip := false
		for _, mw := range mws {
			if merr := mw(spanCtx, env); merr != nil {
				if errors.Is(merr, ErrSkipJob) {
					skip = true
					break
				}
				retErr = merr
				return nil, retErr
			}
		}
		if skip {
			out[i].Skipped = true
			out[i].Err = nil
			continue
		}
		out[i].JobID = env.ID

		wantEnc := hasSpec && spec.Encrypt
		if jo.encrypt != nil {
			wantEnc = *jo.encrypt
		}
		if wantEnc {
			if c.keyring == nil {
				retErr = ErrNoEncryptionKeys
				return nil, retErr
			}
			encrypt[i] = true
		}

		if useUniq {
			if uMode == protocol.UniqModeWhileExecuting {
				// 0 Redis bytes at enqueue time: worker acquires lock on checkout/start.
				_, hexFP := protocol.UniqDigest(env.JobType, env.Args)
				env.UniqFP = hexFP
				env.UniqMode = protocol.UniqModeWhileExecuting
				env.UniqTTLSec = int64(uTTL.Seconds())
			} else {
				uniqIndices = append(uniqIndices, i)
				uniqClaims = append(uniqClaims, protocol.UniqClaimItem{
					JobType: env.JobType,
					Args:    env.Args, // plaintext: dedupe must see the real args
					JobID:   env.ID,
					TTL:     uTTL,
				})
			}
		}
	}

	// Claim uniqueness locks in one pipelined batch before reserving batch seq or producing to Kafka.
	if len(uniqClaims) > 0 {
		claimRes := c.uniq.ClaimMany(spanCtx, uniqClaims)
		for k, idx := range uniqIndices {
			envs[idx].UniqFP = claimRes[k].HexFP
			if !claimRes[k].Acquired {
				out[idx].Deduped = true
				out[idx].Err = nil
				c.rec.IncCounter(telemetry.MetricUniqDeduped, 1, map[string]string{"job_type": envs[idx].JobType})
			}
		}
	}

	// Build Kafka records for non-deduped items, assigning contiguous batch_seq when part of a Batch.
	var toProduce []*kafkabus.Record
	var prodIndices []int
	nextSeq := seqStart

	for i, env := range envs {
		if out[i].Deduped || out[i].Skipped {
			continue
		}
		if encrypt[i] {
			encArgs, eerr := c.keyring.Encrypt(env.Args)
			if eerr != nil {
				c.releaseUnproduced(spanCtx, envs, out)
				retErr = eerr
				return out, retErr
			}
			env.Args = encArgs
		}
		if batchID != "" {
			env.BatchSeq = nextSeq
			nextSeq++
		}
		topic := ResolveTargetTopicAt(env, nowMS)
		out[i].Topic = topic

		val, err := env.MarshalJSONBytes()
		if err != nil {
			c.releaseUnproduced(spanCtx, envs, out)
			retErr = err
			return out, retErr
		}
		partKey := env.ID
		if env.TenantID != "" {
			partKey = env.TenantID
		}
		toProduce = append(toProduce, &kafkabus.Record{
			Topic:     topic,
			Key:       []byte(partKey),
			Value:     val,
			Partition: -1,
		})
		prodIndices = append(prodIndices, i)
	}

	if len(toProduce) == 0 {
		return out, nil
	}

	outcomes, prodErr := c.prod.ProduceBatch(spanCtx, toProduce)
	var failed []int // indices into toProduce / prodIndices
	for k := range toProduce {
		var o kafkabus.ProduceOutcome
		if k < len(outcomes) {
			o = outcomes[k]
		} else {
			o.Err = errNotProduced
		}
		origIdx := prodIndices[k]
		env := envs[origIdx]
		if o.Err != nil {
			out[origIdx].Err = o.Err
			failed = append(failed, k)
			continue
		}
		out[origIdx].Err = nil
		out[origIdx].Partition = o.Partition
		out[origIdx].Offset = o.Offset
		c.rec.IncCounter(telemetry.MetricJobsEnqueued, 1, map[string]string{
			"queue":   env.Queue,
			"runtime": env.Runtime,
		})
	}

	// Kafka rejected some records: spill them to the Redis callbacks outbox so the job is not
	// lost. The control plane forwards that outbox to the right job topic once Kafka recovers
	// (at-least-once: a produce that timed out but actually landed can run twice, so handlers
	// must stay idempotent, as they must for retries anyway).
	if len(failed) > 0 && !c.noSpill {
		c.spill(spanCtx, toProduce, prodIndices, failed, envs, out)
		stillFailed := false
		for _, k := range failed {
			if out[prodIndices[k]].Err != nil {
				stillFailed = true
				break
			}
		}
		if !stillFailed {
			prodErr = nil
		}
	}

	c.releaseUnproduced(spanCtx, envs, out)
	retErr = prodErr
	return out, prodErr
}

// spill pushes the failed records to kb:outbox:callbacks via spill_outbox.lua, atomically
// enforcing MaxSpillSize (default 100,000) so a prolonged Kafka outage never exhausts Redis RAM.
func (c *Client) spill(ctx context.Context, recs []*kafkabus.Record, prodIndices, failed []int, envs []*protocol.Envelope, out []EnqueueResult) {
	// A cancelled / timed-out caller context is usually why produce failed; the spill itself must
	// still be attempted.
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	payloads := make([]string, len(failed))
	for i, k := range failed {
		payloads[i] = string(recs[k].Value)
	}
	accepted, err := c.store.SpillOutbox(sctx, c.maxSpillSize, payloads)
	if err != nil || accepted <= 0 {
		return // spill failed or buffer full: caller sees the original produce error
	}
	for i := 0; i < accepted && i < len(failed); i++ {
		idx := prodIndices[failed[i]]
		out[idx].Err = nil
		out[idx].Spooled = true
		c.rec.IncCounter(telemetry.MetricJobsSpooled, 1, map[string]string{"queue": envs[idx].Queue})
	}
}

// releaseUnproduced frees uniqueness locks claimed for jobs that never reached Kafka.
func (c *Client) releaseUnproduced(ctx context.Context, envs []*protocol.Envelope, out []EnqueueResult) {
	var rel [][2]string
	for i, env := range envs {
		if env != nil && env.UniqFP != "" && env.UniqMode != protocol.UniqModeWhileExecuting && !out[i].Deduped && out[i].Err != nil {
			rel = append(rel, [2]string{env.UniqFP, env.ID})
		}
	}
	if len(rel) > 0 {
		c.uniq.ReleaseMany(ctx, rel)
	}
}

// ResolveTargetTopic maps an Envelope to its Kafka topic at the current wall clock.
func ResolveTargetTopic(env *protocol.Envelope) string {
	return ResolveTargetTopicAt(env, time.Now().UnixMilli())
}

// ResolveTargetTopicAt maps an Envelope to its Kafka topic at nowMS:
// - Long-horizon scheduled/retry jobs -> kbatch.sched.* / kbatch.retry.* fixed-step tier topics
// - Near-horizon delayed jobs (<2m sched / <15s retry) -> kbatch.delayed precision wheel
// - Fair jobs -> kbatch.fair.time or kbatch.fair.throughput
// - Plain/priority jobs -> kbatch.jobs.<queue>
func ResolveTargetTopicAt(env *protocol.Envelope, nowMS int64) string {
	if env.RunAtMS > nowMS {
		return protocol.RouteDelayedTopic(env, nowMS)
	}
	if ft := protocol.FairTopicForRuntime(env.Fairness, env.Runtime); ft != "" {
		return ft
	}
	return protocol.JobsTopicForRuntime(env.Queue, env.Runtime)
}

func toArgsMap(v interface{}) (map[string]interface{}, error) {
	if v == nil {
		return map[string]interface{}{}, nil
	}
	if m, ok := v.(map[string]interface{}); ok {
		return m, nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var m map[string]interface{}
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	if m == nil {
		m = map[string]interface{}{}
	}
	return m, nil
}
