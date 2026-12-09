// Command demoworker is a Go worker pod for the docker demo stack. It registers a realistic
// mix of handlers (fast, slow, flaky, permanently failing, unique, fair-lane, batch callbacks)
// so every page of the console has something to show.
package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/iamshashank/kbatch-go/limiter"
	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/telemetry"
	"github.com/iamshashank/kbatch-go/worker"
)

type args = map[string]interface{}

func num(a args, key string, def float64) float64 {
	switch v := a[key].(type) {
	case float64:
		return v
	case int:
		return float64(v)
	}
	return def
}

// nap sleeps for d but returns early (with the context error) when the worker is shutting down hard.
func nap(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func between(lo, hi time.Duration) time.Duration {
	return lo + time.Duration(rand.Int63n(int64(hi-lo)+1))
}

func main() {
	opt, err := redis.ParseURL(envOr("KBATCH_REDIS_URL", "redis://localhost:6379/0"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "bad KBATCH_REDIS_URL:", err)
		os.Exit(2)
	}
	rdb := redis.NewClient(opt)
	defer rdb.Close()

	mux := worker.NewMux()
	limits := limiter.New(rdb)

	// Server middleware, Sidekiq style: wraps every job on this runtime. This one counts jobs
	// and total run time per job type in Redis (demo:mw) so the demo page can show it works.
	// Middleware sees args in their stored form, so encrypted payloads are never logged here.
	mux.Use(func(ctx context.Context, env *protocol.Envelope, next func(context.Context) error) error {
		started := time.Now()
		err := next(ctx)
		pipe := rdb.Pipeline()
		pipe.HIncrBy(ctx, "demo:mw:count", env.JobType, 1)
		pipe.HIncrBy(ctx, "demo:mw:ms", env.JobType, time.Since(started).Milliseconds())
		_, _ = pipe.Exec(context.WithoutCancel(ctx))
		return err
	})

	// Fast, high priority: transactional email.
	worker.Register(mux, "demo.email.send", func(ctx context.Context, j *worker.Job[args]) error {
		if err := nap(ctx, between(20*time.Millisecond, 150*time.Millisecond)); err != nil {
			return err
		}
		if rand.Intn(100) < 2 {
			return worker.RetryAfter(2*time.Second, errors.New("smtp: 451 try again later"))
		}
		return nil
	}, worker.Queue("mailers"), worker.Priority(10), worker.MaxAttempts(5))

	// Slow batch-style work: shows up on the Running page for a while.
	worker.Register(mux, "demo.report.generate", func(ctx context.Context, j *worker.Job[args]) error {
		secs := num(j.Args, "seconds", 0)
		d := time.Duration(secs * float64(time.Second))
		if d <= 0 {
			d = between(4*time.Second, 14*time.Second)
		}
		return nap(ctx, d)
	}, worker.Queue("reports"), worker.Priority(50), worker.MaxAttempts(3), worker.Timeout(2*time.Minute))

	// Flaky third party: retries with backoff, sometimes gives up for good.
	worker.Register(mux, "demo.webhook.deliver", func(ctx context.Context, j *worker.Job[args]) error {
		if err := nap(ctx, between(30*time.Millisecond, 200*time.Millisecond)); err != nil {
			return err
		}
		failPct := int(num(j.Args, "fail_pct", 30))
		roll := rand.Intn(100)
		switch {
		case roll < 3:
			return worker.Permanent(errors.New("webhook: endpoint returned 410 Gone"))
		case roll < failPct:
			return fmt.Errorf("webhook: upstream 503 (attempt %d)", j.Envelope.Attempt)
		}
		return nil
	}, worker.Queue("webhooks"), worker.Priority(50), worker.MaxAttempts(6))

	// Unique job: identical args collapse into a single pending job.
	worker.Register(mux, "demo.image.resize", func(ctx context.Context, j *worker.Job[args]) error {
		return nap(ctx, between(200*time.Millisecond, 900*time.Millisecond))
	}, worker.Queue("media"), worker.Priority(70), worker.Uniq(2*time.Minute))

	// Multi-tenant fair lane (weighted fair queueing by tenant).
	worker.Register(mux, "demo.tenant.sync", func(ctx context.Context, j *worker.Job[args]) error {
		return nap(ctx, between(100*time.Millisecond, 500*time.Millisecond))
	}, worker.Queue("tenants"), worker.Fairness(protocol.FairTime))

	// Batch rows.
	worker.Register(mux, "demo.import.row", func(ctx context.Context, j *worker.Job[args]) error {
		if err := nap(ctx, between(30*time.Millisecond, 250*time.Millisecond)); err != nil {
			return err
		}
		if int(num(j.Args, "poison", 0)) == 1 {
			return worker.Permanent(errors.New("import: row failed validation"))
		}
		return nil
	}, worker.Queue("imports"), worker.Priority(40), worker.MaxAttempts(3))

	// Push notifications that are worthless after a deadline (enqueued with an expiry).
	worker.Register(mux, "demo.notification.push", func(ctx context.Context, j *worker.Job[args]) error {
		return nap(ctx, between(50*time.Millisecond, 300*time.Millisecond))
	}, worker.Queue("push"), worker.Priority(20))

	// Payment capture: arguments are encrypted at rest (Kafka, Redis, retries, DLT, console).
	worker.Register(mux, "demo.payment.charge", func(ctx context.Context, j *worker.Job[args]) error {
		if err := nap(ctx, between(30*time.Millisecond, 120*time.Millisecond)); err != nil {
			return err
		}
		if j.Args["card"] == nil {
			return worker.Permanent(errors.New("payment: arguments were not decrypted"))
		}
		return nil
	}, worker.Queue("payments"), worker.Priority(15), worker.MaxAttempts(4), worker.Encrypted())

	// Partner API with a hard limit of 5 calls per second across ALL workers and runtimes. Over
	// the limit the job is rescheduled (no attempt consumed, no error counted) instead of failing.
	partner := limits.Bucket("partner-api", 5, time.Second)
	worker.Register(mux, "demo.partner.sync", func(ctx context.Context, j *worker.Job[args]) error {
		return partner.Within(ctx, func(ctx context.Context) error {
			return nap(ctx, between(20*time.Millisecond, 80*time.Millisecond))
		})
	}, worker.Queue("partner"), worker.Priority(60), worker.MaxAttempts(3))

	// Batch callbacks (also callable from Ruby batches).
	worker.Register(mux, "demo.batch.done", func(ctx context.Context, j *worker.Job[args]) error {
		return rdb.HIncrBy(ctx, "demo:callbacks", fmt.Sprintf("%v:%v", j.Args["batch_id"], j.Args["event"]), 1).Err()
	}, worker.Queue("default"), worker.Priority(10))

	conc, _ := strconv.Atoi(os.Getenv("DEMO_CONCURRENCY"))
	drain := time.Duration(0)
	if v := strings.TrimSpace(os.Getenv("DEMO_DRAIN_TIMEOUT")); v == "unlimited" {
		drain = -1 // rolling restarts wait for every in-flight job
	} else if v != "" {
		drain, _ = time.ParseDuration(v)
	}
	eng := worker.NewEngine(rdb, mux, worker.Config{
		WorkerID:     os.Getenv("DEMO_WORKER_ID"),
		Concurrency:  conc,
		DrainTimeout: drain,
		Telemetry:    telemetry.NewRecorder(telemetry.Config{ServiceName: "demo-go-worker"}),
	})

	// TSTP/USR1 = quiet, USR2 = resume, TERM/INT = drain and exit (see worker.RunWithSignals).
	if err := eng.RunWithSignals(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "engine:", err)
		os.Exit(1)
	}
}

func envOr(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}
