# kbatch-go (v2)

[![CI](https://github.com/iamshashank/kbatch-go/actions/workflows/ci.yml/badge.svg)](https://github.com/iamshashank/kbatch-go/actions/workflows/ci.yml)
[![coverage](.github/badges/coverage.svg)](https://github.com/iamshashank/kbatch-go/actions/workflows/ci.yml)

High-throughput distributed background job, Sidekiq-Enterprise-style workflow batch, and multi-tenant Weighted Fair Queuing (WFQ) engine built on **Apache Kafka** (durable sequential disk backlogs) and **Redis 7+** (bounded dispatch windows, 3-bit-per-job batch completion bitmaps, atomic leases, and rate limiters)—with 100% wire & execution interoperability with [`kbatch-ruby`](../kbatch-ruby).

---

## Key Architecture & Enterprise Memory Guarantees

- **1 Kafka Partition Saturates 100+ Worker Pods at 100% CPU:** Workers never join a Kafka consumer group. Only `kbatch control` consumes Kafka into bounded Redis ready lists (`5,000` jobs/plain queue, `500` jobs/tenant), pausing Kafka partitions on backpressure while 100M+ job backlogs sit safely on Kafka disk.
- **Cascading Kafka Timing Wheel (`0 B` Redis RAM for Long Delays/Retries):** Retries `>= 15s` (`kbatch.retry.15s/2m/15m/2h`) and scheduled jobs `>= 2m` (`kbatch.sched.2m/15m/2h/24h`) wait on sequential Kafka tier topics with zero Redis footprint until entering the bounded `kb:sched:pending` (`<= 50,000`) precision head.
- **80% Redis RAM Circuit Breaker:** Feeders monitor Redis `used_memory / maxmemory` and automatically pause Kafka ingestion at `80%` (resuming at `76%` hysteresis) so worker ACKs, leases, and batch completions never hit `OOM`.
- **Two Uniqueness Modes (`Uniq` & `UniqWhileExecuting`):** Deduplicate across enqueue-to-completion (`OBJ_ENCODING_INT` compact tokens) or strictly while actively executing (`0 B` in Redis for queued jobs).
- **Full Observability:** W3C `traceparent` end-to-end distributed tracing, Prometheus `/metrics` (exporting both Go and Ruby cluster counters from Redis), DogStatsD UDP metrics (Datadog), and native OTLP/HTTP trace export (New Relic, Datadog Agent, Grafana Tempo).

> For the full cross-runtime deep dive into **Guarantees & Non-Guarantees**, **Single Topic vs. Multiple Topics Concurrency**, and **Prometheus / Grafana / New Relic Setup**, see [`kbatch-ruby/README.md`](../kbatch-ruby/README.md) alongside the Go reference below.

---

## Quickstart

### Prerequisites
- **Go 1.24+**
- **Apache Kafka 3.x+** (KRaft or ZooKeeper)
- **Redis 7.0+** configured with **`maxmemory-policy noeviction`** (so active leases and batch bitmaps are never evicted)

> **Want to try the full stack in 60 seconds?** Run `make up` in the companion `kbatch-demo` directory to launch Kafka, Redis, 2 Go control pods, 4 Go worker pods, a Rails app + Ruby worker, Prometheus, and Grafana (`http://localhost:3001/kbatch`).

### Environment Configuration

| Variable | Required | Default | Purpose |
|---|---|---|---|
| `KBATCH_BROKERS` | Yes | `localhost:9092` | Comma-separated Kafka broker addresses |
| `KBATCH_REDIS_URL` | Yes | `redis://localhost:6379/0` | Primary Redis 7+ URL (`redis://` or `rediss://`) |
| `KBATCH_RATE_LIMIT_REDIS_URL` | No | *(falls back to `KBATCH_REDIS_URL`)* | Dedicated Redis or comma-separated Redis Cluster seeds for high-RPS rate limiters |
| `KBATCH_ENCRYPTION_KEYS` | No | *(disabled)* | Comma-separated `id:base64_32byte_key` for AES-256-GCM arg encryption (first key encrypts, all decrypt) |
| `KBATCH_METRICS_ADDR` | No | `:9464` | Prometheus `/metrics` listen address for `kbatch control` |
| `KBATCH_TOPIC_REPLICATION` | No | `1` | Replication factor for auto-created `kbatch.*` Kafka topics |
| `KBATCH_FAIR_PARTITIONS` | No | `128` | Partition count for `kbatch.fair.time` & `kbatch.fair.throughput` on initial creation (**caps head-of-line-isolated parallel fair tenants at 128** by default) |

### 1. Run the Control Plane Daemon (2+ Pods Recommended for HA)
```bash
KBATCH_BROKERS=localhost:9092 \
KBATCH_REDIS_URL=redis://localhost:6379/0 \
KBATCH_METRICS_ADDR=:9464 \
go run ./cmd/kbatch control
```

### 2. Enqueue Jobs, Mixed Go + Ruby Batches & Run a Go Worker Pool
```go
package main

import (
	"context"
	"os/signal"
	"syscall"
	"time"

	"github.com/iamshashank/kbatch-go"
	"github.com/iamshashank/kbatch-go/worker"
)

type ExportArgs struct {
	SegmentID int `json:"segment_id"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cl, _ := kbatch.NewClientFromEnv(ctx)
	defer cl.Close()

	mux := kbatch.NewMux()
	kbatch.Register(mux, "segment.export", func(ctx context.Context, job *worker.Job[ExportArgs]) error {
		return nil
	},
		kbatch.Queue("exports"),
		kbatch.Fairness(kbatch.FairTime),
		kbatch.UniqWhileExecuting(10*time.Minute), // 0 Redis bytes while queued on Kafka!
	)

	// Enqueue standalone or mixed Go + Ruby batch
	b, _ := cl.CreateBatch(ctx, kbatch.BatchOptions{
		Description: "Nightly Export",
		OnSuccess:   &kbatch.CallbackSpec{JobType: "Orders::NotifyRubyWorker"},
		OnDeath:     &kbatch.CallbackSpec{JobType: "Alerts::BatchFailedWorker"},
	})
	_, _ = b.Push(ctx, "segment.export", ExportArgs{SegmentID: 42}, kbatch.WithTenant("acme"))
	_, _ = b.Seal(ctx)

	// Start Redis-polling worker pool with rolling-restart signal handling (TSTP/USR1 quiet, USR2 resume, TERM drain)
	srv := kbatch.NewWorker(cl.Redis(), mux, kbatch.WorkerConfig{Concurrency: 32, DrainTimeout: -1})
	_ = srv.RunWithSignals(ctx)
}
```

---

## Cookbook: Enqueue, Bulk, Batches, Cron & Cross-Runtime

All snippets below are compiled from [`examples/recipes/main.go`](examples/recipes/main.go) and can be run against a local stack:

```bash
export KBATCH_BROKERS=localhost:9092 KBATCH_REDIS_URL=redis://localhost:6379/0
go run ./examples/recipes enqueue   # | bulk | batch | cron | cross | worker
```

All recipes assume these imports and argument types:

```go
import (
	"github.com/iamshashank/kbatch-go"
	"github.com/iamshashank/kbatch-go/worker"
)

type ExportArgs struct {
	SegmentID int    `json:"segment_id"`
	Format    string `json:"format,omitempty"`
}

type CallbackArgs struct {
	BatchID string `json:"batch_id"`
	Event   string `json:"event"` // "success" | "complete" | "death"
	OrgID   int    `json:"org_id"`
}
```

### 1. Enqueue One-by-One (immediate, delayed, scheduled, expiring, unique, encrypted)

```go
func enqueueOneByOne(ctx context.Context, cl *kbatch.Client) error {
	// Immediate. The handler's queue / priority / retries are auto-discovered from kb:cfg:handlers.
	res, err := cl.Enqueue(ctx, "segment.export", ExportArgs{SegmentID: 42}, kbatch.WithTenant("acme"))
	if err != nil {
		return err
	}
	fmt.Println("job", res.JobID, "->", res.Topic, res.Partition, res.Offset)

	// Delayed: run in 5 minutes (routed through the cascading Kafka timing wheel, 0 B of Redis).
	if _, err = cl.EnqueueIn(ctx, 5*time.Minute, "segment.export", ExportArgs{SegmentID: 43}); err != nil {
		return err
	}

	// Scheduled for an absolute time (max horizon 14 days) with a deadline: if no worker starts it
	// within an hour of its run time it is skipped (counts as success, never retried).
	runAt := time.Now().Add(2 * time.Hour)
	if _, err = cl.Enqueue(ctx, "ledger.reconcile", map[string]any{"account_id": 9},
		kbatch.WithRunAt(runAt),
		kbatch.WithExpireAt(runAt.Add(time.Hour)),
	); err != nil {
		return err
	}

	// Unique until executed: a second identical enqueue is deduplicated while the first is queued/retrying.
	for i := 0; i < 2; i++ {
		r, err := cl.Enqueue(ctx, "segment.export", ExportArgs{SegmentID: 44}, kbatch.WithUniq(10*time.Minute))
		if err != nil {
			return err
		}
		fmt.Println("attempt", i, "deduped =", r.Deduped) // false, then true
	}

	// Unique while executing: 0 bytes of Redis while queued; only one worker runs it at a time.
	if _, err = cl.Enqueue(ctx, "segment.export", ExportArgs{SegmentID: 45}, kbatch.WithUniqWhileExecuting(10*time.Minute)); err != nil {
		return err
	}

	// Per-job overrides + explicit idempotency key + encrypted args at rest (needs KBATCH_ENCRYPTION_KEYS).
	_, err = cl.Enqueue(ctx, "demo.payment.charge", map[string]any{"card": "4242424242424242"},
		kbatch.WithJobID("charge-order-1001"),
		kbatch.WithQueue("payments"),
		kbatch.WithPriority(10),
		kbatch.WithMaxAttempts(3),
		kbatch.WithEncryptedArgs(),
	)
	return err
}
```

| Option | Meaning |
| :--- | :--- |
| `WithTenant(id)` | WFQ tenant for fair scheduling & tenant guard |
| `WithQueue` / `WithPriority` / `WithMaxAttempts` | Per-call override of the handler's registered options |
| `WithDelay(d)` / `WithRunAt(t)` / `EnqueueIn` | Delay up to 14 days (cascading Kafka timing wheel, `0 B` Redis) |
| `WithExpireAt(t)` | Skip (no retry, no DLT, batch counts it as success) if not started by then |
| `WithUniq(ttl)` / `WithUniqWhileExecuting(ttl)` | Deduplicate; `res.Deduped == true` when skipped |
| `WithEncryptedArgs()` | AES-256-GCM args at rest (`KBATCH_ENCRYPTION_KEYS`) |
| `WithJobID(id)` | Your own job id, usable as an idempotency key |
| `WithRuntime(kbatch.RuntimeRuby)` | Force the target runtime |

### 2. Bulk Enqueue (`EnqueueMany`)

One Redis pipeline for uniqueness locks plus 500-record Kafka batches. Results keep the input order; a Kafka outage spools jobs to the Redis outbox (`res.Spooled`) instead of failing them.

```go
func bulkEnqueue(ctx context.Context, cl *kbatch.Client) error {
	const total, chunk = 100_000, 5_000

	for start := 0; start < total; start += chunk {
		inputs := make([]kbatch.JobInput, 0, chunk)
		for id := start; id < start+chunk && id < total; id++ {
			inputs = append(inputs, kbatch.JobInput{
				JobType: "segment.export",
				Args:    ExportArgs{SegmentID: id},
				Options: []kbatch.JobOption{kbatch.WithTenant(fmt.Sprintf("tenant-%d", id%50)), kbatch.WithUniq(time.Hour)},
			})
		}
		results, err := cl.EnqueueMany(ctx, inputs)
		if err != nil {
			return err // transport-level failure; inspect results for per-job status
		}
		var ok, deduped, failed int
		for _, r := range results {
			switch {
			case r.Err != nil:
				failed++
			case r.Deduped:
				deduped++
			default:
				ok++ // Delivered(): in Kafka (or durably spooled in the Redis outbox)
			}
		}
		fmt.Printf("chunk@%d ok=%d deduped=%d failed=%d\n", start, ok, deduped, failed)
	}
	return nil
}
```

### 3. Batches with Callbacks (`Push`, `PushMany`, `Seal`, `Status`, `Cancel`)

```go
func batchWorkflow(ctx context.Context, cl *kbatch.Client) error {
	b, err := cl.CreateBatch(ctx, kbatch.BatchOptions{
		Description: "Nightly export for org 77",
		OnSuccess:   &kbatch.CallbackSpec{JobType: "batch.done", Args: map[string]interface{}{"org_id": 77}},
		OnComplete:  &kbatch.CallbackSpec{JobType: "Billing::AuditBatchWorker", Args: map[string]interface{}{"org_id": 77}}, // Ruby callback!
		OnDeath:     &kbatch.CallbackSpec{JobType: "Alerts::PagerDutyWorker", Args: map[string]interface{}{"severity": "high"}},
	})
	if err != nil {
		return err
	}

	// Single push...
	if _, err = b.Push(ctx, "segment.export", ExportArgs{SegmentID: 1}, kbatch.WithTenant("org_77")); err != nil {
		return err
	}

	// ...and bulk push (safe to call concurrently from many goroutines).
	inputs := make([]kbatch.JobInput, 0, 1000)
	for i := 2; i <= 1001; i++ {
		inputs = append(inputs, kbatch.JobInput{JobType: "segment.export", Args: ExportArgs{SegmentID: i}})
	}
	if _, err = b.PushMany(ctx, inputs); err != nil {
		return err
	}

	// Seal AFTER the last push: callbacks can only fire once the batch is sealed.
	if _, err = b.Seal(ctx); err != nil {
		return err
	}

	for {
		st, err := b.Status(ctx)
		if err != nil {
			return err
		}
		fmt.Printf("status=%s done=%d/%d failed=%d\n", st.Status, st.CompletedCount, st.TotalJobs, st.FailedCount)
		if st.Status == "success" || st.Status == "complete" || st.Status == "cancelled" {
			return nil
		}
		select {
		case <-ctx.Done():
			// Operator abort: stop every queued job across all Go + Ruby pods in <50ms.
			_, _ = b.Cancel(context.Background())
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}
```

Callbacks are ordinary job types in either language: `OnSuccess` fires when every job succeeded, `OnComplete` when every job reached a terminal state, `OnDeath` once, as soon as the first job is dead-lettered. Each callback receives `batch_id` and `event` merged into its `Args`. A batch must be sealed after the last push.

**Callback Queue / Dedicated Topic Routing:** Callbacks are staged to `kb:outbox:callbacks` and published to Kafka with queue precedence: `CallbackSpec.Queue` (per-batch override, like Sidekiq's `batch.callback_queue`) → the callback handler's registered `Queue` → `protocol.CallbacksQueue` (`"callbacks"` → `kbatch.jobs.<rt>.callbacks`). Using a dedicated `callbacks` queue keeps batch completion responsive even when regular job topics are backlogged.

### 4. Recurring Cron Schedules

Cluster-singleton, fired by `kbatch-control` (exactly one fire per minute across all pods), for Go or Ruby handlers, and shared with the Ruby `KBatch.upsert_cron` API and web console.

```go
func cronSchedules(ctx context.Context, cl *kbatch.Client) error {
	// Go handler, every night at 02:00 New York time.
	if err := cl.UpsertCron(ctx, kbatch.CronOptions{
		Name:          "nightly-export",
		Cron:          "0 2 * * *",
		Timezone:      "America/New_York",
		JobType:       "segment.export",
		Args:          map[string]interface{}{"segment_id": 42, "format": "csv"},
		TenantID:      "acme",
		MisfirePolicy: "fire_once", // "skip" | "backfill" (max 100 missed fires)
	}); err != nil {
		return err
	}

	// A Ruby handler, hourly. Runtime is inferred from the "Billing::ReconcileWorker" class name.
	if err := cl.UpsertCron(ctx, kbatch.CronOptions{
		Name:    "hourly-billing-reconcile",
		Cron:    "@hourly",
		JobType: "Billing::ReconcileWorker",
		Queue:   "billing",
		Args:    map[string]interface{}{"mode": "incremental"},
	}); err != nil {
		return err
	}

	// Inspect next / last fire.
	entries, err := cl.ListCrons(ctx)
	if err != nil {
		return err
	}
	for _, e := range entries {
		fmt.Printf("%-26s %-12s enabled=%v next=%s last_job=%s\n", e.Name, e.CronExpr, e.Enabled,
			time.UnixMilli(e.State.NextRunMS).Format(time.RFC3339), e.State.LastJobID)
	}

	// Pause / resume / delete.
	if _, err = cl.DisableCron(ctx, "nightly-export"); err != nil {
		return err
	}
	if _, err = cl.EnableCron(ctx, "nightly-export"); err != nil {
		return err
	}
	_, err = cl.DeleteCron(ctx, "hourly-billing-reconcile")
	return err
}
```

Expressions are standard 5-field cron or `@every_minute`, `@hourly`, `@daily`, `@weekly`, `@monthly`; `MisfirePolicy` is `fire_once` (default), `skip` or `backfill` (max 100). Invalid expressions, timezones and policies are rejected by `UpsertCron`.

### 5. Cross-Runtime (Go producing Ruby, polyglot batches)

```go
func crossRuntime(ctx context.Context, cl *kbatch.Client) error {
	// A job_type containing "::" routes to Ruby automatically; force it with WithRuntime otherwise.
	if _, err := cl.Enqueue(ctx, "Orders::SyncWorker", map[string]any{"order_id": 101}, kbatch.WithTenant("acme")); err != nil {
		return err
	}
	if _, err := cl.Enqueue(ctx, "legacy.sync", map[string]any{"order_id": 102}, kbatch.WithRuntime(kbatch.RuntimeRuby)); err != nil {
		return err
	}

	// One batch, two languages: Ruby legs + Go legs, callbacks in either language.
	b, err := cl.CreateBatch(ctx, kbatch.BatchOptions{
		Description: "End-of-day settlement",
		OnSuccess:   &kbatch.CallbackSpec{JobType: "Billing::SendReceiptWorker", Args: map[string]interface{}{"org_id": 77}},
		OnDeath:     &kbatch.CallbackSpec{JobType: "batch.done", Args: map[string]interface{}{"org_id": 77}},
	})
	if err != nil {
		return err
	}
	_, err = b.PushMany(ctx, []kbatch.JobInput{
		{JobType: "Billing::PrepareLedgerWorker", Args: map[string]any{"org_id": 77}},                                             // Ruby
		{JobType: "invoice.render_pdf", Args: map[string]any{"org_id": 77}, Options: []kbatch.JobOption{kbatch.WithQueue("pdf")}}, // Go
	})
	if err != nil {
		return err
	}
	_, err = b.Seal(ctx)
	return err
}
```

| Producer | Target handler | How to enqueue | How routing is decided |
| :--- | :--- | :--- | :--- |
| Ruby | Ruby | `Orders::SyncWorker.perform_async(args)` | Class helper uses its own `kbatch_options` |
| Ruby | Go | `KBatch.enqueue("segment.export", args)` | Auto-discovered from `kb:cfg:handlers` (published by Go workers on boot); force with `runtime: "go"` |
| Go | Go | `cl.Enqueue(ctx, "segment.export", args)` | Auto-discovered from `kb:cfg:handlers` |
| Go | Ruby | `cl.Enqueue(ctx, "Orders::SyncWorker", args)` | A `::` in the job type means Ruby; otherwise `kbatch.WithRuntime(kbatch.RuntimeRuby)` |

Rules that make cross-runtime safe: `args` is always a JSON **object**; Ruby handlers see **string keys** (`args["order_id"]`), Go handlers decode into a struct via `json` tags; uniqueness fingerprints, encryption keys (`KBATCH_ENCRYPTION_KEYS`), batches, callbacks and cron schedules are byte-compatible across both runtimes, so any combination works inside one batch.

The Ruby side of each pattern is in the [`kbatch-ruby` README](../kbatch-ruby/README.md#4-defining-workers--enqueuing-jobs) (sections 4, 5 and 11).

### 6. A Go Worker Pool (typed handlers, retries, permanent failures, callbacks)

```go
func runWorker(ctx context.Context, cl *kbatch.Client) error {
	mux := kbatch.NewMux()

	kbatch.Register(mux, "segment.export", func(ctx context.Context, job *worker.Job[ExportArgs]) error {
		env := job.Envelope // ID, TenantID, BatchID, Attempt, ...
		if job.Args.SegmentID <= 0 {
			return kbatch.Permanent(errors.New("invalid segment")) // straight to the dead-letter topic
		}
		if err := export(ctx, job.Args); err != nil {
			if env.Attempt < 2 {
				return kbatch.RetryAfter(30*time.Second, err) // custom delay, consumes 1 attempt
			}
			return err // default jittered exponential backoff up to MaxAttempts
		}
		return nil
	},
		kbatch.Queue("exports"),
		kbatch.Priority(20),
		kbatch.MaxAttempts(5),
		kbatch.Timeout(5*time.Minute),
		kbatch.Fairness(kbatch.FairTime),
		kbatch.UniqWhileExecuting(10*time.Minute),
	)

	// Batch callback handler: receives "batch_id" and "event" merged into args.
	kbatch.Register(mux, "batch.done", func(ctx context.Context, job *worker.Job[CallbackArgs]) error {
		log.Printf("batch %s finished event=%s org=%d", job.Args.BatchID, job.Args.Event, job.Args.OrgID)
		return nil
	}, kbatch.Queue("default"), kbatch.Priority(10))

	srv := kbatch.NewWorker(cl.Redis(), mux, kbatch.WorkerConfig{Concurrency: 32, DrainTimeout: -1})
	return srv.RunWithSignals(ctx)
}
```

- Return `kbatch.Permanent(err)` to skip remaining retries and dead-letter immediately.
- Return `kbatch.RetryAfter(d, err)` for an explicit delay (consumes one attempt).
- Any other error retries with jittered exponential backoff up to `MaxAttempts`, then dead-letters.
- `Fairness`, `UniqWhileExecuting`, `Encrypted`, `Timeout` are published to `kb:cfg:handlers`, so Ruby and Go producers pick them up automatically.

---

## Guarantees & Non-Guarantees (Summary)

- **Guaranteed:**
  - **At-least-once job execution** (`acks=-1` Kafka durability + fenced Redis leases + orphan lease reclaim on pod crash).
  - **Monotonic lease fencing** (`kb:fence:seq` blocks zombie workers from double-acking after lease expiry).
  - **Atomic batch convergence** (`3 bits/job` across `touchbit`/`okbit`/`failbit`, race-free `Seal`, immediate bitmap compaction on `success`).
  - **Bounded Redis memory** (capped ready & delayed windows, cascading Kafka delay tiers, $O(1)$ sliding-window rate limiters, cardinality caps, and 80% Redis RAM circuit breaker).
- **Explicitly NOT Guaranteed:**
  - **Not exactly-once side effects:** Handlers **must be idempotent** (worker crash before ACK, lease timeout, or producer spill during Kafka outage can re-run a handler).
  - **Not strict FIFO ordering:** Parallel worker goroutines/pods, retries, rate-limit reschedules, and WFQ fairness reorder execution.
  - **Not hard real-time dispatch:** `WithRunAt` / `WithDelay` guarantees *not before `run_at`*, subject to tier hop & feeder cadence.
  - **Uniqueness fails open on Redis outage:** `WithUniq` / `WithUniqWhileExecuting` prioritize availability if Redis is unreachable.
  - **Requires `maxmemory-policy noeviction` + AOF on Redis:** Evicting coordinator keys breaks batch/lease invariants.

---

## Concurrency: Single Topic vs. Multiple Topics

- **Single Topic (`kbatch.jobs.default`):**
  - Worker concurrency equals `Pods × WorkerConfig.Concurrency` regardless of whether the topic has `1` partition or `32` partitions, because workers lease jobs from Redis via `checkout_batch.lua`.
  - Increase Kafka partitions (`6–24`) only when single-topic ingest exceeds `~15k–25k jobs/sec` so multiple `kbatch control` pods parallelize Feeder ingestion.
- **Multiple Topics (`kbatch.jobs.critical`, `kbatch.jobs.orders`, `kbatch.jobs.bulk`):**
  - Isolates Kafka backpressure per queue: a 50M-job backlog on `kbatch.jobs.bulk` pauses only `bulk` once its 5,000-item Redis window fills, while `critical` (`kbatch.Priority(5)`) flows into Redis immediately and drains first.
  - Pin dedicated worker deployments to latency-sensitive topics via `WorkerConfig{Queues: []string{"critical", "orders"}}` or leave `Queues` empty to share capacity across all Go queues in priority order.

---

## Instrumentation: Prometheus, Grafana, New Relic & Datadog

- **Prometheus & Grafana:**
  Set `KBATCH_METRICS_ADDR=:9464` on `kbatch control`. Exposes `/metrics` and `/healthz`, including cluster-wide Go + Ruby counters (`kbatch_cluster_jobs_total{queue,status}`, `kbatch_cluster_job_duration_ms_total`), queue depths, Kafka lag, tiered retry/scheduled gauges (`kbatch_pipeline_retries_tiered`, `kbatch_pipeline_scheduled_tiered`), and circuit-breaker state (`kbatch_redis_backpressure_active`). Ready-made Grafana dashboard & alerts live in `kbatch-demo/monitoring`.
- **New Relic (Zero-Collector OTLP):**
  Set `NEW_RELIC_LICENSE_KEY=<ingest_key>` and `KBATCH_SERVICE_NAME=kbatch-worker` (optional `OTEL_EXPORTER_OTLP_ENDPOINT=https://otlp.eu01.nr-data.net` for EU). `telemetry.NewRecorder` automatically batches and ships W3C `PRODUCER` / `CONSUMER` spans to New Relic OTLP (`/v1/traces`) linked to upstream Rails/Go web traces!
- **Datadog (`DogStatsD` + OTLP):**
  Set `DD_AGENT_HOST=127.0.0.1` (or `KBATCH_DOGSTATSD_ADDR=127.0.0.1:8125`) and `OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318`.

---

## Distributed Rate Limiters (`limiter`)

`limiter.New(rdb)` (or `limiter.NewFromEnv(rdb)`) enforces cluster-wide rate limits shared across **all Go and Ruby worker pods** via a single atomic Lua script (`rate_limit.lua`):

```go
rl := limiter.New(rdb)
conc   := rl.Concurrent("partner-inflight", 15, 3*time.Minute) // max 15 in-flight; 3m crash lease
win    := rl.Window("partner-rpm", 500, time.Minute)           // max 500 in any rolling 60s
bucket := rl.Bucket("partner-hourly", 20000, time.Hour)        // max 20,000 per clock hour

err := conc.Within(ctx, func(ctx context.Context) error {
    return win.Within(ctx, func(ctx context.Context) error {
        return callPartnerAPI(ctx)
    })
})
```

| Limiter | What It Limits | Redis Structure & RAM | Boundary Behavior | Wait / Retry Behavior | Best Used For |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`Concurrent(name, limit, lease)`** | Max **simultaneous in-flight** holders across all pods. | ZSET (`kb:rl:<name>`) scored by lease expiry (`~80 B × limit`). | Releases immediately when `fn` returns; auto-reclaims after `lease` if a pod crashes. | Polls with jittered exponential backoff (`Poll: true`). | Protecting **DB connection pools**, **slow downstream services**, or **CPU/memory-heavy jobs** where parallelism is the bottleneck. |
| **`Window(name, limit, interval)`** | Max calls in **any rolling interval** (no boundary spikes). | $O(1)$ 25-sub-bucket Redis Hash (`<= 26` fields, `~260 B` constant RAM at any limit). | **Smooth — zero boundary burst.** Interpolates the oldest overlapping sub-bucket so `00:59` + `01:00` cannot double the rate. | Returns exact wait until the next sub-bucket frees capacity, plus jitter. | **Third-party REST / webhook APIs** (Stripe, Twilio, Slack) enforcing strict rolling RPM/RPS limits. |
| **`Bucket(name, limit, interval)`** | Max calls per **fixed epoch-aligned interval** (resets on the clock boundary). | Single Redis String counter (`kb:rl:<name>:<slot>`, `~64 B` RAM) with `PEXPIRE`. | **Hard reset at boundary.** Allows up to `2× limit` across a boundary, then blocks until the next slot. | Sleeps until the start of the next fixed interval, plus jitter. | **Hourly / daily quotas** that reset on the clock, or ultra-cheap coarse throttling. |

- **Over-limit behavior:** `Within` returns `worker.OverLimitError`. The worker engine reschedules the job with jitter **without consuming a retry attempt**, up to `worker.MaxReschedules` (`20`), after which it becomes a normal failure.
- **Disabling & live UI overrides:**
  - Set `KBATCH_RATE_LIMITING_ENABLED=0` (or `rl.SetDisabled(true)`) to bypass rate limiting locally with **zero Redis Lua calls**.
  - Toggle rate limiting cluster-wide or override individual rules (`kind`, `limit`, `span_ms`, `enabled`) live from the KBatch Web UI (`/kbatch/config` → **Rate Limiting**); workers hot-reload changes within 2 seconds.
  - Set `KBATCH_RATE_LIMIT_REDIS_URL` to offload rate limiters onto a dedicated Redis instance or Redis Cluster.

---

## Production Features Quick Reference

- **Rate Limiters (`limiter.New(rdb)`):** `Concurrent(name, limit, lease)`, `Window(name, limit, interval)` ($O(1)$ 25-sub-bucket Redis Hash), and `Bucket(name, limit, interval)`. Over-limit calls reschedule without consuming retry attempts (`MaxReschedules = 20`).
- **Argument Encryption (`KBATCH_ENCRYPTION_KEYS`):** `kbatch.Encrypted()` encrypts `args` with AES-256-GCM (`k2:<b64>,k1:<b64>` key rotation, wire-compatible with Ruby `KBatch::ArgCrypt`).
- **Expiring Jobs (`kbatch.WithExpireAt`):** Expired jobs skip execution without dead-lettering and settle as batch successes.
- **Syncing Shared Lua Scripts to `kbatch-ruby`:**
  ```bash
  KBATCH_SYNC_LUA=1 go test ./scripts
  go test -race ./...
  ```

---

## CI & Coverage

GitHub Actions (`.github/workflows/ci.yml`) runs on every push and pull request: `go vet`, then `go test -race` with atomic coverage across all library packages (examples, `cmd` and the Docker-based `integration` suite are excluded). The coverage percentage is shown in the job summary, uploaded as an HTML report artifact, and written to `.github/badges/coverage.svg` (the badge above) on every push to the default branch.

Run the same checks locally:

```bash
PKGS=$(go list ./... | grep -v '/examples/' | grep -v '/cmd/' | grep -v '/integration' | paste -sd, -)
go test -race -covermode=atomic -coverpkg="$PKGS" -coverprofile=coverage.out ./...
go tool cover -func=coverage.out | tail -1     # total %
go tool cover -html=coverage.out               # browse uncovered lines
```

**Cross-runtime tests in CI:** the Go <-> real Ruby process tests and the Lua-parity test skip themselves when `kbatch-ruby` is not checked out next to this repo. To run them in CI, add a repository secret `KBATCH_RUBY_REPO_TOKEN` (a fine-grained personal access token with read-only *Contents* access to `iamshashank/kbatch-ruby`); the workflow then clones the sibling repo and sets up Ruby automatically.
