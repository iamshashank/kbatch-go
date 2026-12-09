package control

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/iamshashank/kbatch-go/kafkabus"
	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/runtimecfg"
	"github.com/iamshashank/kbatch-go/store"
	"github.com/iamshashank/kbatch-go/telemetry"
)

// FeederTopicsRegex selects every topic the feeder owns.
const FeederTopicsRegex = `^kbatch\.(jobs\..+|fair\.(time|throughput)(\.(go|ruby))?|delayed)$`

const maxRawDLTBytes = 64 << 10

// FeederConfig tunes the Kafka -> Bounded Redis Ready Window feeder.
type FeederConfig struct {
	ConsumerGroup        string
	DefaultPlainWindow   int           // default 5000 ready items per plain queue
	DefaultTenantWindow  int           // default 500 ready items per tenant in WFQ
	DefaultDelayedWindow int           // default 50000 near-horizon pointers in kb:sched:pending
	PollBatchMax         int           // default 500 records per poll
	BackpressureRecheck  time.Duration // default 200ms before a paused partition re-probes its window
	TopicDiscovery       time.Duration // default 10s metadata refresh so new kbatch.jobs.* topics are consumed quickly
	// RedisWaitReplicas > 0 makes the feeder commit Kafka offsets only after that many Redis
	// replicas acknowledged the ingested jobs, so a primary failover cannot lose jobs that Kafka
	// already considers consumed. RedisWaitTimeout bounds each wait (default 1s).
	RedisWaitReplicas int
	RedisWaitTimeout  time.Duration
	// MaxRedisMemoryRatio pauses Kafka -> Redis ingestion when Redis used_memory crosses this
	// fraction of Redis maxmemory (default 0.80; set < 0 to disable), reserving 20% headroom so
	// worker ACKs and lease renewals never hit Redis OOM under maxmemory-policy noeviction.
	MaxRedisMemoryRatio float64
	// MaxRedisMemoryBytes optionally sets an explicit byte limit (or via $KBATCH_MAX_REDIS_MEMORY_MB)
	// when Redis maxmemory is 0 / unmanaged.
	MaxRedisMemoryBytes int64
	// MemSampleFn overrides Redis INFO memory sampling in deterministic unit tests.
	MemSampleFn func(ctx context.Context) (usedBytes, maxBytes int64, err error)
}

// Feeder consumes Kafka topics (kbatch.jobs.*, kbatch.fair.*, kbatch.delayed) and pushes
// jobs into bounded Redis ready windows or the delayed pointer index, pausing Kafka partitions
// whenever a Redis window reaches capacity or Redis memory crosses the 80% circuit breaker.
//
// Delivery contract: a Kafka offset is committed only after the record it covers is durably
// in Redis (ready list, delay index, or DLT outbox). Redis-side per-partition offsets make
// redelivery after a crash or rebalance idempotent.
type Feeder struct {
	st      *store.Store
	watcher *runtimecfg.Watcher
	rec     *telemetry.Recorder
	cfg     FeederConfig

	memMu       sync.Mutex
	memChecked  time.Time
	memTripped  atomic.Bool
}

func NewFeeder(st *store.Store, watcher *runtimecfg.Watcher, rec *telemetry.Recorder, cfg FeederConfig) *Feeder {
	if cfg.ConsumerGroup == "" {
		cfg.ConsumerGroup = "kbatch-v2-feeder"
	}
	if cfg.DefaultPlainWindow <= 0 {
		cfg.DefaultPlainWindow = 5000
	}
	if cfg.DefaultTenantWindow <= 0 {
		cfg.DefaultTenantWindow = 500
	}
	if cfg.DefaultDelayedWindow <= 0 {
		cfg.DefaultDelayedWindow = 50000
	}
	if cfg.PollBatchMax <= 0 {
		cfg.PollBatchMax = 500
	}
	if cfg.BackpressureRecheck <= 0 {
		cfg.BackpressureRecheck = 200 * time.Millisecond
	}
	if cfg.TopicDiscovery <= 0 {
		cfg.TopicDiscovery = 10 * time.Second
	}
	if cfg.MaxRedisMemoryRatio == 0 {
		cfg.MaxRedisMemoryRatio = 0.80
	}
	if cfg.MaxRedisMemoryBytes <= 0 {
		if mbStr := strings.TrimSpace(os.Getenv("KBATCH_MAX_REDIS_MEMORY_MB")); mbStr != "" {
			if mb, err := strconv.ParseInt(mbStr, 10, 64); err == nil && mb > 0 {
				cfg.MaxRedisMemoryBytes = mb << 20
			}
		}
	}
	return &Feeder{st: st, watcher: watcher, rec: rec, cfg: cfg}
}

// IsMemoryBackpressured reports whether the Redis high-watermark circuit breaker is currently active.
func (f *Feeder) IsMemoryBackpressured(ctx context.Context) bool {
	if f.cfg.MaxRedisMemoryRatio < 0 && f.cfg.MaxRedisMemoryBytes <= 0 {
		return false
	}
	f.memMu.Lock()
	defer f.memMu.Unlock()
	if f.cfg.MemSampleFn == nil && time.Since(f.memChecked) < 500*time.Millisecond {
		return f.memTripped.Load()
	}
	f.memChecked = time.Now()

	var used, maxm int64
	var err error
	if f.cfg.MemSampleFn != nil {
		used, maxm, err = f.cfg.MemSampleFn(ctx)
	} else {
		used, maxm, err = sampleRedisMemory(ctx, f.st.RDB)
	}
	if err != nil {
		return f.memTripped.Load()
	}
	if f.cfg.MaxRedisMemoryBytes > 0 && (maxm <= 0 || f.cfg.MaxRedisMemoryBytes < maxm) {
		maxm = f.cfg.MaxRedisMemoryBytes
	}
	if maxm <= 0 {
		f.memTripped.Store(false)
		if f.rec != nil {
			f.rec.SetGauge(telemetry.MetricRedisBackpressure, 0, nil)
		}
		return false
	}

	ratio := f.watcher.ClusterFloat("max_redis_memory_ratio", f.cfg.MaxRedisMemoryRatio)
	if ratio <= 0 || ratio >= 1 {
		ratio = 0.80
	}
	tripBytes := int64(float64(maxm) * ratio)
	clearBytes := int64(float64(tripBytes) * 0.95) // 5% hysteresis prevents partition pause flapping

	wasTripped := f.memTripped.Load()
	nowTripped := wasTripped
	if !wasTripped && used >= tripBytes {
		nowTripped = true
	} else if wasTripped && used <= clearBytes {
		nowTripped = false
	}
	f.memTripped.Store(nowTripped)

	if f.rec != nil {
		g := 0.0
		if nowTripped {
			g = 1.0
		}
		f.rec.SetGauge(telemetry.MetricRedisBackpressure, g, nil)
	}
	if nowTripped && !wasTripped {
		pushAlertOnce(ctx, f.st, fmt.Sprintf("redis_mem_bp:%d", time.Now().Unix()/300), map[string]interface{}{
			"type":       "redis_memory_backpressure",
			"used_bytes": used,
			"max_bytes":  maxm,
			"ratio":      float64(used) / float64(maxm),
		})
	}
	return nowTripped
}

func sampleRedisMemory(ctx context.Context, rdb redis.UniversalClient) (usedBytes, maxBytes int64, err error) {
	sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	info, err := rdb.Info(sctx, "memory").Result()
	if err != nil {
		return 0, 0, err
	}
	for _, line := range strings.Split(info, "\n") {
		k, v, ok := strings.Cut(strings.TrimSpace(line), ":")
		if !ok {
			continue
		}
		switch k {
		case "used_memory":
			usedBytes, _ = strconv.ParseInt(v, 10, 64)
		case "maxmemory":
			maxBytes, _ = strconv.ParseInt(v, 10, 64)
		}
	}
	return usedBytes, maxBytes, nil
}

// RawOffsetRecord represents one message from a single Kafka (topic, partition).
type RawOffsetRecord struct {
	Offset int64
	Value  []byte
}

type decodedRecord struct {
	offset  int64
	raw     []byte
	env     *protocol.Envelope
	corrupt error
	skip    bool // belongs to a cancelled batch
}

func (f *Feeder) decode(topic string, partition int32, recs []RawOffsetRecord) []decodedRecord {
	out := make([]decodedRecord, len(recs))
	for i, r := range recs {
		d := decodedRecord{offset: r.Offset, raw: r.Value}
		env, err := protocol.UnmarshalEnvelope(r.Value)
		switch {
		case err != nil:
			d.corrupt = err
		case strings.TrimSpace(env.JobType) == "":
			d.corrupt = fmt.Errorf("envelope has no job type")
		default:
			if env.ID == "" {
				// Third-party producers may omit ids; a stable id keeps leases and acks addressable.
				env.ID = fmt.Sprintf("kafka-%s-%d-%d", topic, partition, r.Offset)
				if b, merr := env.MarshalJSONBytes(); merr == nil {
					d.raw = b
				}
			}
			d.env = env
			d.skip = env.BatchID != "" && f.watcher.IsBatchCancelled(env.BatchID)
		}
		out[i] = d
	}
	return out
}

// IngestPartitionSlice processes an ordered slice of records from one (topic, partition).
// Returns (acceptedCount, windowFull, highestAcceptedOffset, err). When windowFull is true the
// caller must resume consumption at highestAcceptedOffset+1.
func (f *Feeder) IngestPartitionSlice(ctx context.Context, topic string, partition int32, recs []RawOffsetRecord) (int, bool, int64, error) {
	if len(recs) == 0 {
		return 0, false, -1, nil
	}
	if f.IsMemoryBackpressured(ctx) {
		return 0, true, -1, nil
	}
	decoded := f.decode(topic, partition, recs)

	var (
		accepted int
		full     bool
		highest  int64 = -1
		err      error
	)
	switch topic {
	case protocol.TopicDelayed:
		accepted, full, highest, err = f.ingestDelayed(ctx, partition, decoded)
	case protocol.TopicFairTime, protocol.TopicFairThroughput,
		protocol.TopicFairTimeGo, protocol.TopicFairTimeRuby,
		protocol.TopicFairThruGo, protocol.TopicFairThruRuby:
		accepted, full, highest, err = f.ingestFair(ctx, topic, partition, decoded)
	default:
		accepted, full, highest, err = f.ingestPlain(ctx, topic, partition, decoded)
	}
	if err != nil {
		return accepted, false, highest, err
	}
	if derr := f.deadLetterCorrupt(ctx, topic, partition, decoded, highest); derr != nil {
		return accepted, false, -1, derr
	}
	if f.rec != nil && accepted > 0 {
		f.rec.IncCounter(telemetry.MetricFeederIngested, int64(accepted), map[string]string{"topic": topic})
	}
	return accepted, full, highest, nil
}

func (f *Feeder) ingestDelayed(ctx context.Context, partition int32, decoded []decodedRecord) (int, bool, int64, error) {
	entries := make([]store.DelayedPointerEntry, 0, len(decoded))
	for _, d := range decoded {
		if d.env == nil || d.skip {
			continue
		}
		runAt := d.env.RunAtMS
		if runAt <= 0 {
			runAt = time.Now().UnixMilli()
		}
		entries = append(entries, store.DelayedPointerEntry{
			Offset:  d.offset,
			RunAtMS: runAt,
			Member:  protocol.SchedMember(partition, d.offset, d.env),
		})
	}
	last := decoded[len(decoded)-1].offset
	if len(entries) == 0 {
		return 0, false, last, nil
	}
	res, err := f.st.IndexDelayedBatch(ctx, partition, f.watcher.ClusterInt("default_delayed_window", f.cfg.DefaultDelayedWindow), entries)
	if err != nil {
		return 0, false, -1, err
	}
	if res.WindowFull {
		return res.Accepted, true, res.HighestOffset, nil
	}
	return res.Accepted, false, last, nil
}

func (f *Feeder) ingestFair(ctx context.Context, topic string, partition int32, decoded []decodedRecord) (int, bool, int64, error) {
	lane, _ := protocol.IsFairTopic(topic)
	if lane == "" {
		lane = protocol.FairTime
	}
	fairRecs := make([]store.FairIngestRecord, 0, len(decoded))
	for _, d := range decoded {
		if d.env == nil || d.skip {
			continue
		}
		rt := d.env.Runtime
		if rt != protocol.RuntimeRuby {
			rt = protocol.RuntimeGo
		}
		tnt := d.env.TenantID
		if tnt == "" {
			tnt = "default"
		}
		fairRecs = append(fairRecs, store.FairIngestRecord{
			Offset:     d.offset,
			Runtime:    rt,
			TenantID:   tnt,
			FramedItem: store.FormatReadyItem(d.env, protocol.EncodeForRedis(d.raw)),
		})
	}
	last := decoded[len(decoded)-1].offset
	if len(fairRecs) == 0 {
		return 0, false, last, nil
	}
	res, err := f.st.IngestFairBatch(ctx, topic, partition, lane, f.watcher.ClusterInt("default_tenant_window", f.cfg.DefaultTenantWindow), fairRecs)
	if err != nil {
		return 0, false, -1, err
	}
	if res.WindowFull {
		return res.Accepted, true, res.HighestOffset, nil
	}
	return res.Accepted, false, last, nil
}

// ingestPlain groups contiguous runs that share (runtime, queue, priority) so each Lua call
// targets one ready list while the per-partition offset stays strictly monotonic.
func (f *Feeder) ingestPlain(ctx context.Context, topic string, partition int32, decoded []decodedRecord) (int, bool, int64, error) {
	defaultQ := protocol.QueueFromJobsTopic(topic)
	type route struct {
		rt   string
		q    string
		prio int
	}
	routeOf := func(env *protocol.Envelope) route {
		rt := env.Runtime
		if rt != protocol.RuntimeRuby {
			rt = protocol.RuntimeGo
		}
		q := env.Queue
		if q == "" {
			q = defaultQ
		}
		return route{rt: rt, q: protocol.SanitizeName(q), prio: env.Priority}
	}

	total := 0
	var highest int64 = -1
	idx := 0
	for idx < len(decoded) {
		d := decoded[idx]
		if d.env == nil || d.skip {
			highest = maxInt64(highest, d.offset)
			idx++
			continue
		}
		r0 := routeOf(d.env)
		var run []store.PlainIngestRecord
		for idx < len(decoded) {
			cur := decoded[idx]
			if cur.env == nil {
				break
			}
			if !cur.skip {
				if routeOf(cur.env) != r0 {
					break
				}
				run = append(run, store.PlainIngestRecord{
					Offset:     cur.offset,
					FramedItem: store.FormatReadyItem(cur.env, protocol.EncodeForRedis(cur.raw)),
				})
			}
			idx++
		}
		if len(run) == 0 {
			highest = maxInt64(highest, decoded[idx-1].offset)
			continue
		}
		wCap := f.watcher.ClusterInt("default_plain_window", f.cfg.DefaultPlainWindow)
		if qCfg, ok := f.watcher.Queue(r0.q); ok && qCfg.WindowMax > 0 {
			wCap = qCfg.WindowMax
		}
		res, err := f.st.IngestPlainBatch(ctx, topic, partition, r0.rt, r0.prio, r0.q, wCap, run)
		if err != nil {
			return total, false, highest, err
		}
		total += res.Accepted
		if res.WindowFull {
			return total, true, maxInt64(highest, res.HighestOffset), nil
		}
		highest = maxInt64(highest, decoded[idx-1].offset)
	}
	return total, false, highest, nil
}

// deadLetterCorrupt parks undecodable records (only those the commit point will pass) on the DLT
// outbox so they are visible in the UI and archived on kbatch.dead_letter instead of vanishing.
func (f *Feeder) deadLetterCorrupt(ctx context.Context, topic string, partition int32, decoded []decodedRecord, highest int64) error {
	var items []store.AckItem
	nowMS := time.Now().UnixMilli()
	for _, d := range decoded {
		if d.corrupt == nil || d.offset > highest {
			continue
		}
		raw := d.raw
		if len(raw) > maxRawDLTBytes {
			raw = raw[:maxRawDLTBytes]
		}
		src := fmt.Sprintf("%s/%d/%d", topic, partition, d.offset)
		b, _ := json.Marshal(protocol.DLTRecord{
			ID:           "corrupt:" + src,
			Reason:       "corrupt_record",
			FailedAtMS:   nowMS,
			ErrorClass:   "EnvelopeDecodeError",
			ErrorMessage: d.corrupt.Error(),
			Source:       src,
			Raw:          string(raw),
		})
		items = append(items, store.AckItem{JobID: "corrupt:" + src, Status: store.StatusDLTExternal, OutboxPayload: b})
		if f.rec != nil {
			f.rec.IncCounter(telemetry.MetricFeederCorrupt, 1, map[string]string{"topic": topic})
			f.rec.Log(ctx, "topic", topic, "partition", partition, "offset", d.offset, "err", d.corrupt).Error("corrupt kafka record moved to dead letter")
		}
	}
	if len(items) == 0 {
		return nil
	}
	_, err := f.st.AckBatch(ctx, items)
	return err
}

func firstCommitErr(resp *kmsg.OffsetCommitResponse, err error) error {
	if err != nil || resp == nil {
		return err
	}
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			if perr := kerr.ErrorForCode(p.ErrorCode); perr != nil {
				return fmt.Errorf("%s/%d: %w", t.Topic, p.Partition, perr)
			}
		}
	}
	return nil
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

// RunKafkaLoop consumes from live Kafka until ctx is cancelled, rebuilding the consumer after
// any session failure so a broker outage never silently stops ingestion.
func (f *Feeder) RunKafkaLoop(ctx context.Context, brokers []string) error {
	const maxBackoff = 30 * time.Second
	backoff := time.Second
	for {
		started := time.Now()
		err := f.runKafkaSession(ctx, brokers)
		if ctx.Err() != nil {
			return nil
		}
		if time.Since(started) > time.Minute {
			backoff = time.Second // the session was healthy; this is a fresh failure
		}
		if f.rec != nil {
			f.rec.IncCounter(telemetry.MetricFeederErrors, 1, map[string]string{"stage": "session"})
			f.rec.Log(ctx, "err", err, "retry_in", backoff.String()).Error("feeder kafka session ended; restarting")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

type tpKey struct {
	t string
	p int32
}

// heldTail is the not-yet-accepted remainder of a slice whose Redis window was full (or whose
// ingest failed). Its partition stays paused until the tail is fully in Redis. Kafka offsets are
// never rewound inside a live session: franz-go's SetOffsets is unsafe inside a group poll loop
// and was observed to stall partitions permanently.
type heldTail struct {
	recs    []*kgo.Record
	retryAt time.Time
}

func (f *Feeder) runKafkaSession(ctx context.Context, brokers []string) error {
	var (
		adm       *kadm.Client
		mu        sync.Mutex // guards held/committed against revoke callbacks
		held      = make(map[tpKey]*heldTail)
		committed = make(map[tpKey]int64)
	)
	// A revoked partition's held tail is dropped (never committed, so the next owner re-reads it)
	// and its pause cleared, because franz-go keeps partitions paused across rebalances.
	dropPartitions := func(cl *kgo.Client, parts map[string][]int32) {
		mu.Lock()
		defer mu.Unlock()
		for t, ps := range parts {
			for _, p := range ps {
				delete(held, tpKey{t: t, p: p})
				delete(committed, tpKey{t: t, p: p})
			}
		}
		cl.ResumeFetchPartitions(parts)
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(f.cfg.ConsumerGroup),
		kgo.ConsumeTopics(FeederTopicsRegex),
		kgo.ConsumeRegex(),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.MetadataMinAge(min(f.cfg.TopicDiscovery, 5*time.Second)),
		kgo.MetadataMaxAge(f.cfg.TopicDiscovery),
		kgo.OnPartitionsAssigned(func(actx context.Context, _ *kgo.Client, assigned map[string][]int32) {
			f.reconcileAssigned(actx, adm, assigned)
		}),
		kgo.OnPartitionsRevoked(func(_ context.Context, c *kgo.Client, revoked map[string][]int32) {
			dropPartitions(c, revoked)
		}),
		kgo.OnPartitionsLost(func(_ context.Context, c *kgo.Client, lost map[string][]int32) {
			dropPartitions(c, lost)
		}),
	)
	if err != nil {
		return err
	}
	adm = kadm.NewClient(cl)
	defer cl.Close()

	for {
		if ctx.Err() != nil {
			return nil
		}

		mu.Lock()
		pollTimeout := f.cfg.BackpressureRecheck + time.Second
		if len(held) > 0 {
			pollTimeout = f.cfg.BackpressureRecheck
		}
		mu.Unlock()

		pollCtx, cancelPoll := context.WithTimeout(ctx, pollTimeout)
		fetches := cl.PollRecords(pollCtx, f.watcher.ClusterInt("poll_batch_max", f.cfg.PollBatchMax))
		cancelPoll()
		if fetches.IsClientClosed() {
			return fmt.Errorf("kafka client closed")
		}
		if ctx.Err() != nil {
			cl.AllowRebalance()
			return nil
		}
		fetches.EachError(func(t string, p int32, ferr error) {
			if ferr == context.DeadlineExceeded || ferr == context.Canceled {
				return
			}
			if f.rec != nil {
				f.rec.IncCounter(telemetry.MetricFeederErrors, 1, map[string]string{"stage": "fetch", "topic": t})
				f.rec.Log(ctx, "topic", t, "partition", p, "err", ferr).Warn("feeder fetch error")
			}
		})

		mu.Lock()
		commits := make(map[string]map[int32]kgo.EpochOffset)
		fetches.EachPartition(func(fp kgo.FetchTopicPartition) {
			if len(fp.Records) == 0 {
				return
			}
			k := tpKey{t: fp.Topic, p: fp.Partition}
			if h, ok := held[k]; ok {
				// Only reachable if a fetch raced the pause; keep strictly newer records in order.
				last := h.recs[len(h.recs)-1].Offset
				for _, r := range fp.Records {
					if r.Offset > last {
						h.recs = append(h.recs, r)
					}
				}
				return
			}
			rest, failed := f.ingestHead(ctx, k, fp.Records, fp.HighWatermark, commits, committed)
			if len(rest) > 0 {
				held[k] = &heldTail{recs: rest, retryAt: f.retryAt(failed)}
				cl.PauseFetchPartitions(map[string][]int32{k.t: {k.p}})
			}
		})

		now := time.Now()
		for k, h := range held {
			if now.Before(h.retryAt) {
				continue
			}
			rest, failed := f.ingestHead(ctx, k, h.recs, -1, commits, committed)
			if len(rest) == 0 {
				delete(held, k)
				cl.ResumeFetchPartitions(map[string][]int32{k.t: {k.p}})
				continue
			}
			h.recs = rest
			h.retryAt = f.retryAt(failed)
		}

		if len(commits) > 0 && !f.replicated(ctx) {
			commits = nil
		}
		if len(commits) > 0 {
			cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			var commitErr error
			cl.CommitOffsetsSync(cctx, commits, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
				commitErr = firstCommitErr(resp, err)
			})
			cancel()
			if commitErr != nil {
				if f.rec != nil {
					// Not fatal: the Redis offsets dedupe whatever is redelivered after a failed commit.
					f.rec.IncCounter(telemetry.MetricFeederErrors, 1, map[string]string{"stage": "commit"})
					f.rec.Log(ctx, "err", commitErr).Warn("feeder offset commit failed")
				}
			} else {
				for t, ps := range commits {
					for p, eo := range ps {
						committed[tpKey{t: t, p: p}] = eo.Offset
					}
				}
			}
		}
		mu.Unlock()
		cl.AllowRebalance()
	}
}

// replicated reports whether every Redis write so far reached RedisWaitReplicas replicas. WAIT only
// covers the calling connection's writes, so a probe write is pipelined on the same connection:
// replication is ordered, so a replica that has the probe has every earlier write from any client.
func (f *Feeder) replicated(ctx context.Context) bool {
	if f.cfg.RedisWaitReplicas <= 0 {
		return true
	}
	timeout := f.cfg.RedisWaitTimeout
	if timeout <= 0 {
		timeout = time.Second
	}
	var wait *redis.Cmd
	_, err := f.st.RDB.Pipelined(ctx, func(p redis.Pipeliner) error {
		p.Incr(ctx, "kb:feeder:wait_probe")
		wait = p.Do(ctx, "WAIT", f.cfg.RedisWaitReplicas, timeout.Milliseconds())
		return nil
	})
	acked, _ := wait.Int64()
	if err == nil && acked >= int64(f.cfg.RedisWaitReplicas) {
		return true
	}
	if f.rec != nil {
		f.rec.IncCounter(telemetry.MetricFeederErrors, 1, map[string]string{"stage": "redis_wait"})
		f.rec.Log(ctx, "acked", acked, "want", f.cfg.RedisWaitReplicas, "err", err).Warn("redis replicas lagging; deferring Kafka commit")
	}
	return false
}

// ingestHead pushes recs into Redis and returns the suffix that was not accepted (window full or
// ingest error) plus whether the ingest errored. Accepted records are queued for commit; commits
// never move backwards.
func (f *Feeder) ingestHead(ctx context.Context, k tpKey, recs []*kgo.Record, highWatermark int64,
	commits map[string]map[int32]kgo.EpochOffset, committed map[tpKey]int64) ([]*kgo.Record, bool) {
	slice := make([]RawOffsetRecord, len(recs))
	for i, kr := range recs {
		slice[i] = RawOffsetRecord{Offset: kr.Offset, Value: kr.Value}
	}
	_, full, highestOff, ierr := f.IngestPartitionSlice(ctx, k.t, k.p, slice)
	n := len(recs)
	switch {
	case ierr != nil:
		n = 0 // Redis offsets make re-ingesting anything that did land idempotent
		if f.rec != nil {
			f.rec.IncCounter(telemetry.MetricFeederErrors, 1, map[string]string{"stage": "ingest", "topic": k.t})
			f.rec.Log(ctx, "topic", k.t, "partition", k.p, "err", ierr).Error("feeder ingest failed; holding records for retry")
		}
	case full:
		n = sort.Search(len(recs), func(i int) bool { return recs[i].Offset > highestOff })
		if f.rec != nil {
			f.rec.IncCounter(telemetry.MetricFeederPaused, 1, map[string]string{"topic": k.t})
		}
	}
	if n > 0 {
		last := recs[n-1]
		if prev, ok := committed[k]; !ok || last.Offset+1 > prev {
			if commits[k.t] == nil {
				commits[k.t] = make(map[int32]kgo.EpochOffset)
			}
			commits[k.t][k.p] = kgo.EpochOffset{Epoch: last.LeaderEpoch, Offset: last.Offset + 1}
		}
	}
	if highWatermark > 0 && f.rec != nil {
		lag := highWatermark - recs[len(recs)-1].Offset - 1
		if n < len(recs) {
			lag = highWatermark - recs[n].Offset
		}
		f.rec.SetGauge(telemetry.MetricKafkaPartitionLag, float64(lag), map[string]string{"topic": k.t, "partition": fmt.Sprint(k.p)})
	}
	return recs[n:], ierr != nil
}

func (f *Feeder) retryAt(failed bool) time.Time {
	delay := f.cfg.BackpressureRecheck
	if failed && delay < time.Second {
		delay = time.Second
	}
	return time.Now().Add(delay)
}

// reconcileAssigned clears Redis-side partition offsets that are at or beyond the partition's
// log end. That only happens when a topic was deleted and recreated (offsets restart at 0);
// without this every new record would be mistaken for an already-ingested redelivery.
func (f *Feeder) reconcileAssigned(ctx context.Context, adm *kadm.Client, assigned map[string][]int32) {
	if adm == nil || len(assigned) == 0 {
		return
	}
	topics := make([]string, 0, len(assigned))
	for t := range assigned {
		topics = append(topics, t)
	}
	lctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ends, err := adm.ListEndOffsets(lctx, topics...)
	if err != nil {
		if f.rec != nil {
			f.rec.Log(ctx, "err", err).Warn("feeder could not list end offsets on assignment")
		}
		return
	}
	ends.Each(func(lo kadm.ListedOffset) {
		if lo.Err != nil {
			return
		}
		stored, ok, gerr := f.st.FeederOffset(lctx, lo.Topic, lo.Partition)
		if gerr != nil || !ok || stored < lo.Offset {
			return
		}
		if rerr := f.st.ResetFeederOffset(lctx, lo.Topic, lo.Partition); rerr == nil && f.rec != nil {
			f.rec.IncCounter(telemetry.MetricFeederOffsetReset, 1, map[string]string{"topic": lo.Topic})
			f.rec.Log(ctx, "topic", lo.Topic, "partition", lo.Partition, "stored_offset", stored, "log_end", lo.Offset).
				Warn("redis feeder offset beyond kafka log end (topic recreated?); reset")
		}
	})
}

// DrainMemoryBusOnce drains all feeder topics in a MemoryBus into Feeder (used by fast deterministic integration tests).
func (f *Feeder) DrainMemoryBusOnce(ctx context.Context, mb *kafkabus.MemoryBus, cursors map[string]int64) error {
	for _, topic := range mb.Topics() {
		if topic == protocol.TopicDeadLetter || topic == protocol.TopicConfig ||
			protocol.IsRetryTierTopic(topic) || protocol.IsSchedTierTopic(topic) {
			continue
		}
		cur := cursors[topic]
		rawSlice, next := mb.ReadPartitionSlice(topic, 0, cur, f.cfg.PollBatchMax)
		if len(rawSlice) == 0 {
			continue
		}
		recs := make([]RawOffsetRecord, len(rawSlice))
		for i, b := range rawSlice {
			recs[i] = RawOffsetRecord{Offset: cur + int64(i), Value: b}
		}
		_, full, highest, err := f.IngestPartitionSlice(ctx, topic, 0, recs)
		if err != nil {
			return err
		}
		if full {
			if highest >= cur {
				cursors[topic] = highest + 1
			}
		} else {
			cursors[topic] = next
		}
	}
	return nil
}
