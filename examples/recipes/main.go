// Command recipes is a compile-checked cookbook for the kbatch-go producer API. Every README
// example lives here so it can never drift from the real API.
//
//	KBATCH_BROKERS=localhost:9092 KBATCH_REDIS_URL=redis://localhost:6379/0 \
//	  go run ./examples/recipes <enqueue|bulk|batch|cron|cross|worker>
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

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

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cl, err := kbatch.NewClientFromEnv(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()

	which := "enqueue"
	if len(os.Args) > 1 {
		which = os.Args[1]
	}
	switch which {
	case "enqueue":
		err = enqueueOneByOne(ctx, cl)
	case "bulk":
		err = bulkEnqueue(ctx, cl)
	case "batch":
		err = batchWorkflow(ctx, cl)
	case "cron":
		err = cronSchedules(ctx, cl)
	case "cross":
		err = crossRuntime(ctx, cl)
	case "worker":
		err = runWorker(ctx, cl)
	default:
		err = fmt.Errorf("unknown recipe %q", which)
	}
	if err != nil {
		log.Fatal(err)
	}
}

// 1. One-by-one enqueue: immediate, delayed, scheduled, expiring, unique, encrypted.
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

// 2. Bulk enqueue: one Redis pipeline for uniqueness + 500-record Kafka batches.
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

// 3. Batch with callbacks: push many jobs (Go + Ruby), seal, watch progress, cancel.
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

// 4. Recurring cron schedules (cluster-singleton, fired by kbatch-control; no SQL tables).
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

// 5. Cross-runtime: Go enqueues Ruby jobs and a single batch spans both languages.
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

// 6. A Go worker pool: typed handlers, retries, permanent failures, callbacks.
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

func export(ctx context.Context, a ExportArgs) error { _ = ctx; _ = a; return nil }
