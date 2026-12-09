// Command itworker is the Go worker process driven by the integration suite. Tests start it as a
// real OS process and SIGKILL it mid-run to prove that no job is lost when a worker dies.
//
// Every handler records its side effects in Redis under it:* keys so the test can audit, per job
// ID, how often it ran and whether it finished successfully.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/iamshashank/kbatch-go/limiter"
	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/telemetry"
	"github.com/iamshashank/kbatch-go/worker"
)

const (
	KeyRuns      = "it:runs"      // HASH job_id -> executions started
	KeyOK        = "it:ok"        // SET  job_id that returned success
	KeyCallbacks = "it:callbacks" // HASH "<bid>:<event>" -> executions
	KeyRunAt     = "it:ran_at"    // HASH job_id -> first execution unix ms
	KeyArgs      = "it:args"      // HASH job_id -> decrypted args JSON seen by the handler
	KeyMW        = "it:mw"        // HASH job_id -> times the server middleware wrapped it
	KeyConc      = "it:conc"      // STRING current concurrency inside the rate-limited section
	KeyConcPeak  = "it:conc_peak" // STRING peak concurrency inside the rate-limited section
	KeyFinished  = "it:finished"  // SET job ids whose handler ran to completion (even if it errored later)
	FailPrefix   = "it:fail:"     // STRING present => job fails permanently
)

type jobArgs struct {
	SleepMS   int  `json:"sleep_ms"`
	FailTimes int  `json:"fail_times"`
	Panic     bool `json:"panic"`
}

func main() {
	opt, err := redis.ParseURL(os.Getenv("KBATCH_REDIS_URL"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "bad KBATCH_REDIS_URL:", err)
		os.Exit(2)
	}
	rdb := redis.NewClient(opt)
	defer rdb.Close()

	mux := worker.NewMux()
	// Server middleware: proves the chain wraps every job exactly once.
	mux.Use(func(ctx context.Context, env *protocol.Envelope, next func(context.Context) error) error {
		rdb.HIncrBy(ctx, KeyMW, env.ID, 1)
		return next(ctx)
	})

	// it.secret: arguments are encrypted at rest; the handler records what it sees after decryption.
	worker.Register(mux, "it.secret", func(ctx context.Context, j *worker.Job[map[string]interface{}]) error {
		rdb.HIncrBy(ctx, KeyRuns, j.Envelope.ID, 1)
		b, _ := json.Marshal(j.Args)
		rdb.HSet(ctx, KeyArgs, j.Envelope.ID, string(b))
		if n, _ := rdb.Exists(ctx, FailPrefix+j.Envelope.ID).Result(); n > 0 {
			return worker.Permanent(errors.New("itworker flagged permanent failure"))
		}
		return rdb.SAdd(ctx, KeyOK, j.Envelope.ID).Err()
	}, worker.Encrypted(), worker.MaxAttempts(1))

	// it.limited: at most 2 jobs may be inside the section at once. MaxAttempts(1) means a job that
	// consumed an attempt when bounced by the limiter would be dead-lettered.
	rl := limiter.New(rdb)
	gate := rl.Concurrent("it-gate", 2, time.Minute)
	worker.Register(mux, "it.limited", func(ctx context.Context, j *worker.Job[jobArgs]) error {
		rdb.HIncrBy(ctx, KeyRuns, j.Envelope.ID, 1)
		err := gate.Within(ctx, func(ctx context.Context) error {
			cur := rdb.Incr(ctx, KeyConc).Val()
			// Atomic max so a race cannot hide a limit violation.
			rdb.Eval(ctx, `local p = tonumber(redis.call('GET', KEYS[1]) or '0'); if tonumber(ARGV[1]) > p then redis.call('SET', KEYS[1], ARGV[1]) end`, []string{KeyConcPeak}, cur)
			time.Sleep(time.Duration(j.Args.SleepMS) * time.Millisecond)
			rdb.Decr(ctx, KeyConc)
			return nil
		})
		if err != nil {
			return err
		}
		return rdb.SAdd(ctx, KeyOK, j.Envelope.ID).Err()
	}, worker.MaxAttempts(1))

	// it.slow: long-running job used for quiet / drain tests; records start and finish.
	worker.Register(mux, "it.slow", func(ctx context.Context, j *worker.Job[jobArgs]) error {
		rdb.HIncrBy(ctx, KeyRuns, j.Envelope.ID, 1)
		time.Sleep(time.Duration(j.Args.SleepMS) * time.Millisecond)
		rdb.SAdd(context.Background(), KeyFinished, j.Envelope.ID)
		return rdb.SAdd(context.Background(), KeyOK, j.Envelope.ID).Err()
	}, worker.MaxAttempts(1))

	worker.Register(mux, "it.ok", func(ctx context.Context, j *worker.Job[jobArgs]) error {
		id := j.Envelope.ID
		rdb.HIncrBy(ctx, KeyRuns, id, 1)
		rdb.HSetNX(ctx, KeyRunAt, id, time.Now().UnixMilli())
		if j.Args.SleepMS > 0 {
			time.Sleep(time.Duration(j.Args.SleepMS) * time.Millisecond)
		}
		if j.Envelope.Attempt < j.Args.FailTimes {
			if j.Args.Panic {
				panic("itworker induced panic")
			}
			return worker.RetryAfter(300*time.Millisecond, errors.New("itworker transient failure"))
		}
		if n, _ := rdb.Exists(ctx, FailPrefix+id).Result(); n > 0 {
			return worker.Permanent(errors.New("itworker flagged permanent failure"))
		}
		return rdb.SAdd(ctx, KeyOK, id).Err()
	}, worker.MaxAttempts(5))

	worker.Register(mux, "it.perm", func(ctx context.Context, j *worker.Job[jobArgs]) error {
		rdb.HIncrBy(ctx, KeyRuns, j.Envelope.ID, 1)
		return worker.Permanent(errors.New("itworker permanent failure"))
	})

	worker.Register(mux, "it.callback", func(ctx context.Context, j *worker.Job[map[string]interface{}]) error {
		key := fmt.Sprintf("%v:%v", j.Args["batch_id"], j.Args["event"])
		return rdb.HIncrBy(ctx, KeyCallbacks, key, 1).Err()
	})

	conc, _ := strconv.Atoi(os.Getenv("IT_CONCURRENCY"))
	lease, _ := time.ParseDuration(os.Getenv("IT_LEASE_TTL"))
	drain := 10 * time.Second
	if v := os.Getenv("IT_DRAIN"); v == "unlimited" {
		drain = -1
	} else if d, err := time.ParseDuration(v); err == nil {
		drain = d
	}
	eng := worker.NewEngine(rdb, mux, worker.Config{
		WorkerID:     os.Getenv("IT_WORKER_ID"),
		Concurrency:  conc,
		LeaseTTL:     lease,
		DrainTimeout: drain,
		Telemetry:    telemetry.NewRecorder(telemetry.Config{ServiceName: "kbatch-itworker"}),
	})

	// RunWithSignals: SIGTSTP/SIGUSR1 = quiet, SIGUSR2 = resume, SIGTERM/SIGINT = drain and exit.
	if err := eng.RunWithSignals(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "engine:", err)
		os.Exit(1)
	}
}
