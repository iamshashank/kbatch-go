# kbatch-go (v2)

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

	"github.com/y-shashank/kbatch-go"
	"github.com/y-shashank/kbatch-go/worker"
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

## Production Features Quick Reference

- **Rate Limiters (`limiter.New(rdb)`):** `Concurrent(name, limit, lease)`, `Window(name, limit, interval)` ($O(1)$ 25-sub-bucket Redis Hash), and `Bucket(name, limit, interval)`. Over-limit calls reschedule without consuming retry attempts (`MaxReschedules = 20`).
- **Argument Encryption (`KBATCH_ENCRYPTION_KEYS`):** `kbatch.Encrypted()` encrypts `args` with AES-256-GCM (`k2:<b64>,k1:<b64>` key rotation, wire-compatible with Ruby `KBatch::ArgCrypt`).
- **Expiring Jobs (`kbatch.WithExpireAt`):** Expired jobs skip execution without dead-lettering and settle as batch successes.
- **Syncing Shared Lua Scripts to `kbatch-ruby`:**
  ```bash
  KBATCH_SYNC_LUA=1 go test ./scripts
  go test -race ./...
  ```
