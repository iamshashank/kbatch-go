package telemetry

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Metric names (vendor-neutral, exported to Prometheus, DogStatsD/Datadog, OTLP/NewRelic, and Redis UI buckets).
const (
	MetricJobsEnqueued       = "kbatch.jobs.enqueued"
	MetricJobsProcessed      = "kbatch.jobs.processed"
	MetricJobsDurationMS     = "kbatch.jobs.duration_ms"
	MetricJobsQueueLatencyMS = "kbatch.jobs.queue_latency_ms"
	MetricFeederIngested     = "kbatch.feeder.ingested"
	MetricFeederPaused       = "kbatch.feeder.partition_paused"
	MetricKafkaPartitionLag  = "kbatch.kafka.partition_lag"
	MetricRedisWindowFill    = "kbatch.redis.window_fill_ratio"
	MetricRedisLuaDurationMS = "kbatch.redis.lua_duration_ms"
	MetricWorkerBusySlots    = "kbatch.worker.busy_slots"
	MetricWorkerTotalSlots   = "kbatch.worker.total_slots"
	MetricBatchesCreated     = "kbatch.batches.created"
	MetricBatchesCompleted   = "kbatch.batches.completed"
	MetricCronFired          = "kbatch.cron.fired"
	MetricTenantThrottled    = "kbatch.fairness.tenant_mitigated"
	MetricUniqDeduped        = "kbatch.uniq.deduped"
	MetricUniqFailedOpen     = "kbatch.uniq.failed_open"
	MetricJobsSpooled        = "kbatch.jobs.spooled" // Kafka produce failed; job spilled to the Redis outbox

	// Control-plane pipeline health: every hop a job takes between Kafka and a terminal state.
	MetricFeederCorrupt          = "kbatch.feeder.corrupt_records"
	MetricFeederErrors           = "kbatch.feeder.errors"
	MetricFeederOffsetReset      = "kbatch.feeder.offset_resets"
	MetricOutboxFlushed          = "kbatch.outbox.flushed"
	MetricOutboxRecovered        = "kbatch.outbox.recovered"
	MetricDelayedDispatched      = "kbatch.delayed.dispatched"
	MetricDelayedPayloadMissing  = "kbatch.delayed.payload_missing"
	MetricLeasesReclaimed        = "kbatch.leases.reclaimed"
	MetricControlLoopErrors      = "kbatch.control.loop_errors"
	MetricPipelineReadyDepth     = "kbatch.pipeline.ready_depth"
	MetricPipelineInflight       = "kbatch.pipeline.inflight"
	MetricPipelineScheduled      = "kbatch.pipeline.scheduled"
	MetricPipelineOutboxDepth    = "kbatch.pipeline.outbox_depth"
	MetricPipelineDLTIndexed     = "kbatch.pipeline.dlt_indexed"
	MetricPipelineWorkersLive    = "kbatch.pipeline.workers_live"
	MetricPipelineBatchesRunning = "kbatch.pipeline.batches_running"
	MetricPipelineQueueDepth     = "kbatch.pipeline.queue_depth" // gauge{queue}: ready jobs per queue
	MetricPipelineQueuePaused    = "kbatch.pipeline.queue_paused"
	MetricPipelineWorkerBusy     = "kbatch.pipeline.worker_busy_slots"  // gauge{runtime}, from worker heartbeats
	MetricPipelineWorkerTotal    = "kbatch.pipeline.worker_total_slots" // gauge{runtime}
	MetricPipelineWorkersQuiet   = "kbatch.pipeline.workers_quiet"      // gauge{runtime}: pods draining for a restart

	// Cluster-wide cumulative job counters read back from Redis (kb:stats:total, written by the
	// ack script), so they cover Go AND Ruby workers without scraping every worker pod.
	MetricClusterJobs          = "kbatch.cluster.jobs"            // counter{queue,status}
	MetricClusterJobsByType    = "kbatch.cluster.jobs_by_type"    // counter{job_type,status}
	MetricClusterJobDurationMS = "kbatch.cluster.job_duration_ms" // counter{queue}: sum of handler time
	MetricClusterSpooled       = "kbatch.cluster.jobs_spooled"    // counter: spilled to Redis by clients when Kafka was down

	// Cascading Kafka delay tiers & Redis memory circuit breaker.
	MetricRedisBackpressure     = "kbatch.redis.backpressure_active" // gauge: 1 when Feeder paused on >=80% Redis RAM
	MetricTierHopped            = "kbatch.tier.hopped"               // counter{topic}: records cascaded/dispatched from tier topics
	MetricPipelineRetriesTiered = "kbatch.pipeline.retries_tiered"   // gauge: retries waiting across kbatch.retry.* topics
	MetricPipelineSchedTiered   = "kbatch.pipeline.scheduled_tiered" // gauge: scheduled jobs waiting across kbatch.sched.* topics
)

// DefaultHistogramBucketsMS covers sub-millisecond Redis Lua calls up to 5-minute batch jobs.
var DefaultHistogramBucketsMS = []float64{
	0.5, 1, 2.5, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000, 300000,
}

// SpanContext represents a W3C Trace Context (00-<32hex traceID>-<16hex spanID>-<2hex flags>).
type SpanContext struct {
	TraceID    string
	SpanID     string
	TraceFlags byte
	TraceState string
}

type spanCtxKey struct{}

// ContextWithSpan attaches a SpanContext to ctx.
func ContextWithSpan(ctx context.Context, sc SpanContext) context.Context {
	return context.WithValue(ctx, spanCtxKey{}, sc)
}

// SpanFromContext extracts a SpanContext from ctx if present.
func SpanFromContext(ctx context.Context) (SpanContext, bool) {
	if ctx == nil {
		return SpanContext{}, false
	}
	sc, ok := ctx.Value(spanCtxKey{}).(SpanContext)
	return sc, ok && sc.TraceID != ""
}

// ParseTraceParent parses a W3C traceparent header ("00-<32hex>-<16hex>-<2hex>").
func ParseTraceParent(tp, ts string) (SpanContext, bool) {
	parts := strings.Split(strings.TrimSpace(tp), "-")
	if len(parts) != 4 || len(parts[1]) != 32 || len(parts[2]) != 16 || len(parts[3]) != 2 {
		return SpanContext{}, false
	}
	if _, err := hex.DecodeString(parts[1]); err != nil {
		return SpanContext{}, false
	}
	if _, err := hex.DecodeString(parts[2]); err != nil {
		return SpanContext{}, false
	}
	fb, err := hex.DecodeString(parts[3])
	if err != nil || len(fb) != 1 {
		return SpanContext{}, false
	}
	return SpanContext{
		TraceID:    strings.ToLower(parts[1]),
		SpanID:     strings.ToLower(parts[2]),
		TraceFlags: fb[0],
		TraceState: ts,
	}, true
}

// FormatTraceParent formats a W3C traceparent string.
func (sc SpanContext) FormatTraceParent() string {
	if sc.TraceID == "" || sc.SpanID == "" {
		return ""
	}
	return fmt.Sprintf("00-%s-%s-%02x", sc.TraceID, sc.SpanID, sc.TraceFlags)
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// CompletedSpan is emitted to registered TracerHooks and optional OTLP HTTP exporter
// (compatible with New Relic OTLP, Datadog Agent OTLP, and Grafana Tempo).
type CompletedSpan struct {
	Name         string
	Kind         string // "PRODUCER" | "CONSUMER" | "INTERNAL"
	TraceID      string
	SpanID       string
	ParentSpanID string
	StartTime    time.Time
	EndTime      time.Time
	Attributes   map[string]string
	Err          error
}

// Sink receives metrics & spans (implemented by DogStatsD, OTLP HTTP, New Relic / Datadog custom bridges).
type Sink interface {
	IncCounter(name string, delta int64, tags map[string]string)
	SetGauge(name string, val float64, tags map[string]string)
	ObserveHistogram(name string, val float64, tags map[string]string)
	RecordSpan(span CompletedSpan)
	Close() error
}

type counterEntry struct {
	name string
	tags map[string]string
	val  atomic.Int64
}

type gaugeEntry struct {
	name string
	tags map[string]string
	bits atomic.Uint64
}

type histEntry struct {
	name      string
	tags      map[string]string
	buckets   []float64
	counts    []atomic.Uint64 // len(buckets)+1 (+Inf)
	sumMicros atomic.Int64
	total     atomic.Uint64
}

// Recorder is the central low-overhead observability hub for KBatch Go Client, Worker, and Control Plane.
type Recorder struct {
	ServiceName string
	Env         string
	Logger      *slog.Logger

	mu       sync.RWMutex
	counters map[string]*counterEntry
	gauges   map[string]*gaugeEntry
	hists    map[string]*histEntry
	sinks    []Sink
}

// Config configures observability exporters from code or environment variables.
type Config struct {
	ServiceName    string // default KBATCH_SERVICE_NAME or "kbatch"
	Env            string // default KBATCH_ENV / DD_ENV / NEW_RELIC_ENVIRONMENT or "production"
	DogStatsDAddr  string // default KBATCH_DOGSTATSD_ADDR / DD_AGENT_HOST:8125
	OTLPEndpoint   string // default OTEL_EXPORTER_OTLP_ENDPOINT (e.g. https://otlp.nr-data.net or http://localhost:4318)
	OTLPHeaders    string // default OTEL_EXPORTER_OTLP_HEADERS (e.g. api-key=<NEW_RELIC_LICENSE_KEY>)
	PrometheusAddr string // default KBATCH_METRICS_ADDR (e.g. ":9090" exposes /metrics and /healthz)
	Logger         *slog.Logger
	ExtraSinks     []Sink
}

// NewRecorder creates a Recorder wired from Config + standard NewRelic / Datadog / OTel env vars.
func NewRecorder(cfg Config) *Recorder {
	svc := firstNonEmpty(cfg.ServiceName, os.Getenv("KBATCH_SERVICE_NAME"), os.Getenv("OTEL_SERVICE_NAME"), os.Getenv("DD_SERVICE"), "kbatch")
	env := firstNonEmpty(cfg.Env, os.Getenv("KBATCH_ENV"), os.Getenv("DD_ENV"), os.Getenv("NEW_RELIC_ENVIRONMENT"), "production")
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	}

	r := &Recorder{
		ServiceName: svc,
		Env:         env,
		Logger:      logger.With("service", svc, "env", env),
		counters:    make(map[string]*counterEntry),
		gauges:      make(map[string]*gaugeEntry),
		hists:       make(map[string]*histEntry),
	}

	dsdAddr := firstNonEmpty(cfg.DogStatsDAddr, os.Getenv("KBATCH_DOGSTATSD_ADDR"))
	if dsdAddr == "" && os.Getenv("DD_AGENT_HOST") != "" {
		port := firstNonEmpty(os.Getenv("DD_DOGSTATSD_PORT"), "8125")
		dsdAddr = os.Getenv("DD_AGENT_HOST") + ":" + port
	}
	if dsdAddr != "" {
		if sink, err := NewDogStatsDSink(dsdAddr, map[string]string{"service": svc, "env": env}); err == nil {
			r.sinks = append(r.sinks, sink)
		}
	}

	otlpURL := firstNonEmpty(cfg.OTLPEndpoint, os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
	otlpHdr := firstNonEmpty(cfg.OTLPHeaders, os.Getenv("OTEL_EXPORTER_OTLP_HEADERS"))
	if otlpURL == "" && os.Getenv("NEW_RELIC_LICENSE_KEY") != "" {
		otlpURL = "https://otlp.nr-data.net"
		otlpHdr = "api-key=" + os.Getenv("NEW_RELIC_LICENSE_KEY")
	}
	if otlpURL != "" {
		r.sinks = append(r.sinks, NewOTLPHTTPSink(otlpURL, otlpHdr, svc, env))
	}

	r.sinks = append(r.sinks, cfg.ExtraSinks...)
	return r
}

// StartSpan starts a distributed trace span, inheriting parent W3C context from ctx or explicit traceparent.
func (r *Recorder) StartSpan(ctx context.Context, name, kind, incomingTP, incomingTS string, attrs map[string]string) (context.Context, SpanContext, func(error)) {
	var parent SpanContext
	var hasParent bool
	if incomingTP != "" {
		parent, hasParent = ParseTraceParent(incomingTP, incomingTS)
	}
	if !hasParent {
		parent, hasParent = SpanFromContext(ctx)
	}

	traceID := parent.TraceID
	parentSpanID := ""
	if hasParent {
		parentSpanID = parent.SpanID
	} else {
		traceID = randomHex(16)
	}
	sc := SpanContext{
		TraceID:    traceID,
		SpanID:     randomHex(8),
		TraceFlags: 0x01,
		TraceState: parent.TraceState,
	}
	start := time.Now()
	childCtx := ContextWithSpan(ctx, sc)

	finish := func(err error) {
		if r == nil {
			return
		}
		sp := CompletedSpan{
			Name:         name,
			Kind:         kind,
			TraceID:      sc.TraceID,
			SpanID:       sc.SpanID,
			ParentSpanID: parentSpanID,
			StartTime:    start,
			EndTime:      time.Now(),
			Attributes:   attrs,
			Err:          err,
		}
		r.mu.RLock()
		sinks := r.sinks
		r.mu.RUnlock()
		for _, s := range sinks {
			s.RecordSpan(sp)
		}
	}
	return childCtx, sc, finish
}

// Log returns a trace-correlated structured slog.Logger with trace_id and span_id injected automatically.
func (r *Recorder) Log(ctx context.Context, kv ...any) *slog.Logger {
	base := slog.Default()
	if r != nil && r.Logger != nil {
		base = r.Logger
	}
	if sc, ok := SpanFromContext(ctx); ok {
		base = base.With("trace_id", sc.TraceID, "span_id", sc.SpanID)
	}
	if len(kv) > 0 {
		base = base.With(kv...)
	}
	return base
}

func (r *Recorder) IncCounter(name string, delta int64, tags map[string]string) {
	if r == nil || delta == 0 {
		return
	}
	key := seriesKey(name, tags)
	r.mu.RLock()
	ce := r.counters[key]
	sinks := r.sinks
	r.mu.RUnlock()
	if ce == nil {
		r.mu.Lock()
		ce = r.counters[key]
		if ce == nil {
			ce = &counterEntry{name: name, tags: cloneTags(tags)}
			r.counters[key] = ce
		}
		r.mu.Unlock()
	}
	ce.val.Add(delta)
	for _, s := range sinks {
		s.IncCounter(name, delta, tags)
	}
}

// SetCounterTotal sets a counter to an absolute, monotonically increasing value read from an
// external source of truth (Redis). Sinks are not notified: delta-based sinks (StatsD) would
// double count, so this only feeds the Prometheus /metrics page.
func (r *Recorder) SetCounterTotal(name string, total int64, tags map[string]string) {
	if r == nil {
		return
	}
	key := seriesKey(name, tags)
	r.mu.RLock()
	ce := r.counters[key]
	r.mu.RUnlock()
	if ce == nil {
		r.mu.Lock()
		ce = r.counters[key]
		if ce == nil {
			ce = &counterEntry{name: name, tags: cloneTags(tags)}
			r.counters[key] = ce
		}
		r.mu.Unlock()
	}
	ce.val.Store(total)
}

func (r *Recorder) SetGauge(name string, val float64, tags map[string]string) {
	if r == nil {
		return
	}
	key := seriesKey(name, tags)
	r.mu.RLock()
	ge := r.gauges[key]
	sinks := r.sinks
	r.mu.RUnlock()
	if ge == nil {
		r.mu.Lock()
		ge = r.gauges[key]
		if ge == nil {
			ge = &gaugeEntry{name: name, tags: cloneTags(tags)}
			r.gauges[key] = ge
		}
		r.mu.Unlock()
	}
	ge.bits.Store(float64ToBits(val))
	for _, s := range sinks {
		s.SetGauge(name, val, tags)
	}
}

func (r *Recorder) ObserveHistogram(name string, val float64, tags map[string]string) {
	if r == nil {
		return
	}
	key := seriesKey(name, tags)
	r.mu.RLock()
	he := r.hists[key]
	sinks := r.sinks
	r.mu.RUnlock()
	if he == nil {
		r.mu.Lock()
		he = r.hists[key]
		if he == nil {
			he = &histEntry{
				name:    name,
				tags:    cloneTags(tags),
				buckets: DefaultHistogramBucketsMS,
				counts:  make([]atomic.Uint64, len(DefaultHistogramBucketsMS)+1),
			}
			r.hists[key] = he
		}
		r.mu.Unlock()
	}
	idx := sort.SearchFloat64s(he.buckets, val)
	he.counts[idx].Add(1)
	he.total.Add(1)
	he.sumMicros.Add(int64(val * 1000))
	for _, s := range sinks {
		s.ObserveHistogram(name, val, tags)
	}
}

func (r *Recorder) Close() error {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	sinks := r.sinks
	r.mu.RUnlock()
	for _, s := range sinks {
		_ = s.Close()
	}
	return nil
}

func seriesKey(name string, tags map[string]string) string {
	if len(tags) == 0 {
		return name
	}
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(name)
	for _, k := range keys {
		b.WriteByte('|')
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(tags[k])
	}
	return b.String()
}

func cloneTags(t map[string]string) map[string]string {
	if len(t) == 0 {
		return nil
	}
	out := make(map[string]string, len(t))
	for k, v := range t {
		out[k] = v
	}
	return out
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
