//go:build integration

package integration

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/iamshashank/kbatch-go/argcrypt"
	"github.com/iamshashank/kbatch-go/client"
	"github.com/iamshashank/kbatch-go/kafkabus"
	"github.com/iamshashank/kbatch-go/protocol"
)

func (e *Env) callbackCount(bid, event string) int {
	n, _ := e.Redis.HGet(context.Background(), keyCallbacks, bid+":"+event).Int()
	return n
}

func (e *Env) batchStatus(bid string) (status string, total, ok, failed int) {
	h, _ := e.Redis.HGetAll(context.Background(), protocol.BatchKey(bid)).Result()
	fmt.Sscan(h["total_jobs"], &total)
	fmt.Sscan(h["completed_count"], &ok)
	fmt.Sscan(h["failed_count"], &failed)
	return h["status"], total, ok, failed
}

func (e *Env) stat(field string) int {
	n, _ := e.Redis.HGet(context.Background(), protocol.KeyStatsTotal, field).Int()
	return n
}

// TestExpiredJobsCountAsBatchSuccess: like Sidekiq Pro expiring jobs, a job past its deadline is
// skipped (never runs), is NOT dead-lettered, releases its uniq lock, and settles its batch slot as
// a success, both when it expires waiting for a worker and when it expires in the delay wheel.
func TestExpiredJobsCountAsBatchSuccess(t *testing.T) {
	e := NewEnv(t)
	e.StartControl("ex-a", ControlOpts{})
	e.StartWorker("ex-w1", 16, 5*time.Second)
	e.WaitWorkersLive(1)
	c := e.NewClient()
	ctx := context.Background()

	batch, err := c.CreateBatch(ctx, client.BatchOptions{
		Description: "expiring",
		OnComplete:  &protocol.CallbackSpec{JobType: "it.callback"},
		OnSuccess:   &protocol.CallbackSpec{JobType: "it.callback"},
		OnDeath:     &protocol.CallbackSpec{JobType: "it.callback"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var in []client.JobInput
	var okIDs, expiredIDs []string
	for i := 0; i < 5; i++ {
		id := fmt.Sprintf("ex-ok-%d", i)
		okIDs = append(okIDs, id)
		in = append(in, client.JobInput{JobType: "it.ok", Options: []client.JobOption{client.WithJobID(id)}})
	}
	// Already expired when a worker checks them out.
	for i := 0; i < 5; i++ {
		id := fmt.Sprintf("ex-late-%d", i)
		expiredIDs = append(expiredIDs, id)
		opts := []client.JobOption{client.WithJobID(id), client.WithExpireAt(time.Now().Add(-time.Second))}
		if i == 0 {
			opts = append(opts, client.WithUniq(time.Hour))
		}
		in = append(in, client.JobInput{JobType: "it.ok", Args: map[string]interface{}{"u": "same"}, Options: opts})
	}
	// Expire while waiting in the delay wheel for their run time.
	for i := 0; i < 5; i++ {
		id := fmt.Sprintf("ex-wheel-%d", i)
		expiredIDs = append(expiredIDs, id)
		in = append(in, client.JobInput{JobType: "it.ok", Options: []client.JobOption{
			client.WithJobID(id), client.WithRunAt(time.Now().Add(4 * time.Second)), client.WithExpireAt(time.Now().Add(1500 * time.Millisecond))}})
	}
	if _, err := batch.PushMany(ctx, in); err != nil {
		t.Fatal(err)
	}
	if _, err := batch.Seal(ctx); err != nil {
		t.Fatal(err)
	}

	e.WaitTerminal(Expectation{OK: okIDs, Batches: []string{batch.ID()}}, time.Minute)

	status, total, ok, failed := e.batchStatus(batch.ID())
	if status != "success" || total != 15 || ok != 15 || failed != 0 {
		t.Fatalf("batch must finish as success with every expired job counted: status=%s total=%d ok=%d failed=%d", status, total, ok, failed)
	}
	if n, _ := e.Redis.HLen(ctx, protocol.KeyViewDLTHash).Result(); n != 0 {
		t.Fatalf("expired jobs must not be dead-lettered, DLT has %d entries", n)
	}
	for _, id := range expiredIDs {
		if v, _ := e.Redis.HGet(ctx, keyRuns, id).Result(); v != "" {
			t.Errorf("expired job %s ran %s times; it must be skipped", id, v)
		}
	}
	if got := e.stat("expired"); got != 10 {
		t.Errorf("cumulative expired counter = %d, want 10", got)
	}
	if got := e.stat("dlt"); got != 0 {
		t.Errorf("dlt counter = %d, want 0", got)
	}
	for ev, want := range map[string]int{"success": 1, "complete": 1, "death": 0} {
		if err := waitFor(15*time.Second, func() error {
			if n := e.callbackCount(batch.ID(), ev); n != want {
				return fmt.Errorf("on_%s ran %d times, want %d", ev, n, want)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	// The uniq lock of the expired job was released: the same job can be enqueued again.
	res, err := c.Enqueue(ctx, "it.ok", map[string]interface{}{"u": "same"}, client.WithUniq(time.Hour), client.WithJobID("ex-again"))
	if err != nil || res.Deduped {
		t.Fatalf("uniq lock leaked after expiry: deduped=%v err=%v", res.Deduped, err)
	}
}

// TestBatchOnDeathFiresOnFirstDeadJob: on_death runs once, as soon as the first job is
// dead-lettered, without waiting for the rest of the batch.
func TestBatchOnDeathFiresOnFirstDeadJob(t *testing.T) {
	e := NewEnv(t)
	e.StartControl("dd-a", ControlOpts{})
	e.StartWorker("dd-w1", 16, 5*time.Second)
	e.WaitWorkersLive(1)
	c := e.NewClient()
	ctx := context.Background()

	batch, err := c.CreateBatch(ctx, client.BatchOptions{
		OnComplete: &protocol.CallbackSpec{JobType: "it.callback"},
		OnDeath:    &protocol.CallbackSpec{JobType: "it.callback"},
	})
	if err != nil {
		t.Fatal(err)
	}
	e.Redis.Set(ctx, failPrefix+"dd-bad-1", "1", 0)
	e.Redis.Set(ctx, failPrefix+"dd-bad-2", "1", 0)
	in := []client.JobInput{
		{JobType: "it.slow", Args: map[string]interface{}{"sleep_ms": 6000}, Options: []client.JobOption{client.WithJobID("dd-slow")}},
		{JobType: "it.ok", Options: []client.JobOption{client.WithJobID("dd-bad-1")}},
		{JobType: "it.ok", Options: []client.JobOption{client.WithJobID("dd-bad-2")}},
		{JobType: "it.ok", Options: []client.JobOption{client.WithJobID("dd-good")}},
	}
	if _, err := batch.PushMany(ctx, in); err != nil {
		t.Fatal(err)
	}
	if _, err := batch.Seal(ctx); err != nil {
		t.Fatal(err)
	}

	// Fires while the slow job is still running, i.e. the batch is not finished.
	if err := waitFor(4*time.Second, func() error {
		if n := e.callbackCount(batch.ID(), "death"); n != 1 {
			return fmt.Errorf("on_death ran %d times", n)
		}
		return nil
	}); err != nil {
		t.Fatalf("on_death must fire before the batch completes: %v", err)
	}
	if status, _, _, _ := e.batchStatus(batch.ID()); status != "running" {
		t.Fatalf("batch status %q; the slow job should still be running", status)
	}

	e.WaitTerminal(Expectation{OK: []string{"dd-slow", "dd-good"}, DLT: []string{"dd-bad-1", "dd-bad-2"}, Batches: []string{batch.ID()}}, time.Minute)
	// Two jobs died but the callback ran exactly once; on_complete also ran once.
	time.Sleep(time.Second)
	if n := e.callbackCount(batch.ID(), "death"); n != 1 {
		t.Fatalf("on_death ran %d times, want exactly 1", n)
	}
	if n := e.callbackCount(batch.ID(), "complete"); n != 1 {
		t.Fatalf("on_complete ran %d times, want 1", n)
	}
}

// TestRateLimiterReschedulesWithoutConsumingAttempts: eight jobs share a concurrent limiter of 2 and
// each has MaxAttempts(1). Bounced jobs must be rescheduled (not failed, not dead-lettered) and all
// must eventually succeed with at most 2 inside the limited section at any time.
func TestRateLimiterReschedulesWithoutConsumingAttempts(t *testing.T) {
	e := NewEnv(t)
	e.StartControl("rl-a", ControlOpts{})
	e.StartWorker("rl-w1", 8, 5*time.Second)
	e.WaitWorkersLive(1)
	c := e.NewClient()

	var in []client.JobInput
	for i := 0; i < 8; i++ {
		in = append(in, client.JobInput{JobType: "it.limited", Args: map[string]interface{}{"sleep_ms": 500}})
	}
	ids := e.Enqueue(c, in)
	e.WaitTerminal(Expectation{OK: ids}, 2*time.Minute)

	peak, _ := e.Redis.Get(context.Background(), "it:conc_peak").Int()
	if peak < 1 || peak > 2 {
		t.Fatalf("peak concurrency inside the limiter = %d, want 1..2", peak)
	}
	if n, _ := e.Redis.HLen(context.Background(), protocol.KeyViewDLTHash).Result(); n != 0 {
		t.Fatalf("rate-limited jobs were dead-lettered (%d): reschedules consumed attempts", n)
	}
	if e.stat("resched") == 0 {
		t.Fatal("no job was rescheduled; the limiter never bounced anyone")
	}
	if e.stat("retry") != 0 {
		t.Fatalf("over-limit must be counted as resched, not retry (retry=%d)", e.stat("retry"))
	}
	t.Logf("peak=%d, %d reschedules, 0 dead letters", peak, e.stat("resched"))
}

// TestEncryptedArgsAtRest: with a handler marked Encrypted the job is stored encrypted in Redis
// and in the DLT, the handler still sees plaintext, middleware wraps every run, and nothing leaks.
func TestEncryptedArgsAtRest(t *testing.T) {
	e := NewEnv(t)
	ctx := context.Background()
	rawKey := make([]byte, 32)
	for i := range rawKey {
		rawKey[i] = byte(100 + i)
	}
	keySpec := "k1:" + base64.StdEncoding.EncodeToString(rawKey)
	kr, err := argcrypt.ParseKeys(keySpec)
	if err != nil {
		t.Fatal(err)
	}
	// A worker is live (so the handler spec, including encrypt=true, is registered) but we first
	// quiet it so the encrypted job sits in Redis where we can inspect it.
	e.StartControl("en-a", ControlOpts{})
	w := e.StartWorkerWith("en-w1", 4, 5*time.Second, argcrypt.EnvKeys+"="+keySpec)
	e.WaitWorkersLive(1)
	opt, _ := redis.ParseURL(e.s.RedisURL)
	rdb := redis.NewClient(opt)
	defer rdb.Close()
	c, err := client.New(ctx, client.Config{Brokers: e.s.Brokers, Redis: rdb, Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	w.signal(syscall.SIGTSTP)
	if err := waitFor(10*time.Second, func() error { return e.workerQuiet(true) }); err != nil {
		t.Fatal(err)
	}

	const secret = "4111-SECRET-CARD"
	e.Redis.Set(ctx, failPrefix+"en-bad", "1", 0)
	for _, id := range []string{"en-1", "en-bad"} {
		res, err := c.Enqueue(ctx, "it.secret", map[string]interface{}{"card": secret}, client.WithJobID(id)) // encrypt comes from the handler spec
		if err != nil || !res.Delivered() {
			t.Fatalf("enqueue %s: %+v %v", id, res, err)
		}
	}
	// Both jobs wait in a Redis ready list: their payload must be ciphertext.
	var payloads []string
	if err := waitFor(15*time.Second, func() error {
		payloads = nil
		descs, _ := e.Redis.SMembers(ctx, protocol.KeyActiveQueuesSet).Result()
		for _, d := range descs {
			items, _ := e.Redis.LRange(ctx, protocol.ReadyQueueKeyFromDesc(d), 0, -1).Result()
			payloads = append(payloads, items...)
		}
		if len(payloads) < 2 {
			return fmt.Errorf("%d/2 jobs in ready lists", len(payloads))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, p := range payloads {
		// Ready items are "<header>\n<payload>"; the payload may be gzip-framed.
		_, body, _ := strings.Cut(p, "\n")
		raw, err := protocol.MaybeGunzip([]byte(body))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(p, secret) || strings.Contains(string(raw), secret) {
			t.Fatalf("plaintext secret found in a Redis ready list: %.200s", raw)
		}
		if !strings.Contains(string(raw), `"_kbe"`) {
			t.Fatalf("ready item is not encrypted: %.200s", raw)
		}
	}

	w.signal(syscall.SIGUSR2) // resume
	e.WaitTerminal(Expectation{OK: []string{"en-1"}, DLT: []string{"en-bad"}}, time.Minute)

	seen, _ := e.Redis.HGet(ctx, "it:args", "en-1").Result()
	if !strings.Contains(seen, secret) {
		t.Fatalf("handler must receive decrypted args, saw %q", seen)
	}
	rec, ok := e.DLTRecord("en-bad")
	if !ok {
		t.Fatal("failed job missing from DLT")
	}
	if !argcrypt.IsEncrypted(rec.Envelope.Args) {
		t.Fatalf("DLT envelope args must stay encrypted: %v", rec.Envelope.Args)
	}
	rawDLT, _ := e.Redis.HGet(ctx, protocol.KeyViewDLTHash, "en-bad").Result()
	if strings.Contains(rawDLT, secret) {
		t.Fatal("plaintext secret leaked into the DLT record")
	}
	for _, id := range []string{"en-1", "en-bad"} {
		runs, _ := e.Redis.HGet(ctx, keyRuns, id).Int()
		mw, _ := e.Redis.HGet(ctx, "it:mw", id).Int()
		if runs != 1 || mw != 1 {
			t.Errorf("job %s: runs=%d middleware=%d, want 1/1 (server middleware wraps each execution)", id, runs, mw)
		}
	}
	// Replaying the encrypted DLT entry works end to end (the stored envelope is reused as is).
	e.Redis.Del(ctx, failPrefix+"en-bad")
	e.PushOps(protocol.OpsCommand{ID: "en-replay", Op: "replay_dlt", IDs: []string{"en-bad"}})
	e.WaitTerminal(Expectation{OK: []string{"en-1", "en-bad"}}, time.Minute)
	seen, _ = e.Redis.HGet(ctx, "it:args", "en-bad").Result()
	if !strings.Contains(seen, secret) {
		t.Fatalf("replayed job must decrypt too, saw %q", seen)
	}
}

func (e *Env) workerQuiet(want bool) error {
	ctx := context.Background()
	iter := e.Redis.Scan(ctx, 0, protocol.KeyLiveWorkerPrefix+"*", 100).Iterator()
	n := 0
	for iter.Next(ctx) {
		raw, _ := e.Redis.Get(ctx, iter.Val()).Result()
		n++
		if strings.Contains(raw, `"quiet":true`) != want {
			return fmt.Errorf("worker heartbeat quiet != %v: %s", want, raw)
		}
	}
	if n == 0 {
		return errors.New("no worker heartbeat")
	}
	return nil
}

// TestQuietThenUnlimitedDrain: SIGTSTP stops fetching immediately while the in-flight job keeps
// its lease and finishes; SIGTERM with an unlimited drain waits for that job (longer than the
// lease TTL, so renewal during drain is exercised), exits cleanly, and leaves queued work intact.
func TestQuietThenUnlimitedDrain(t *testing.T) {
	e := NewEnv(t)
	ctx := context.Background()
	e.StartControl("qd-a", ControlOpts{})
	w := e.StartWorkerWith("qd-w1", 4, 3*time.Second, "IT_DRAIN=unlimited")
	e.WaitWorkersLive(1)
	c := e.NewClient()

	slow := e.Enqueue(c, []client.JobInput{{JobType: "it.slow", Args: map[string]interface{}{"sleep_ms": 8000}, Options: []client.JobOption{client.WithJobID("qd-slow")}}})
	if err := waitFor(15*time.Second, func() error {
		if n, _ := e.Redis.HGet(ctx, keyRuns, "qd-slow").Int(); n != 1 {
			return errors.New("slow job not started")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	w.signal(syscall.SIGTSTP)
	if err := waitFor(10*time.Second, func() error { return e.workerQuiet(true) }); err != nil {
		t.Fatalf("worker must report quiet in its heartbeat: %v", err)
	}
	var in []client.JobInput
	for i := 0; i < 3; i++ {
		in = append(in, client.JobInput{JobType: "it.ok", Options: []client.JobOption{client.WithJobID(fmt.Sprintf("qd-late-%d", i))}})
	}
	late := e.Enqueue(c, in)
	time.Sleep(3 * time.Second)
	for _, id := range late {
		if n, _ := e.Redis.HGet(ctx, keyRuns, id).Int(); n != 0 {
			t.Fatalf("quiet worker fetched new job %s", id)
		}
	}

	w.signal(syscall.SIGTERM)
	time.Sleep(1500 * time.Millisecond)
	if w.Exited() {
		t.Fatal("worker exited before its in-flight job finished: unlimited drain must wait")
	}
	if err := waitFor(30*time.Second, func() error {
		if !w.Exited() {
			return errors.New("worker still draining")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if ok, _ := e.Redis.SIsMember(ctx, "it:finished", slow[0]).Result(); !ok {
		t.Fatal("slow job did not finish before the worker exited")
	}
	if n, _ := e.Redis.HGet(ctx, keyRuns, "qd-slow").Int(); n != 1 {
		t.Fatalf("slow job ran %d times: its lease lapsed during the drain and it was re-delivered", n)
	}
	if n, _ := e.Redis.ZCard(ctx, protocol.KeyLeasesZSet).Result(); n != 0 {
		t.Fatalf("%d leases left behind after a clean drain", n)
	}

	// The queued work survived the restart: a replacement worker runs it.
	e.StartWorker("qd-w2", 4, 5*time.Second)
	e.WaitTerminal(Expectation{OK: append(late, slow...)}, time.Minute)
}

// failingProducer simulates a Kafka outage for the client.
type failingProducer struct{}

func (failingProducer) ProduceBatch(_ context.Context, recs []*kafkabus.Record) ([]kafkabus.ProduceOutcome, error) {
	out := make([]kafkabus.ProduceOutcome, len(recs))
	for i := range out {
		out[i].Err = errors.New("simulated kafka outage")
	}
	return out, errors.New("simulated kafka outage")
}
func (failingProducer) Close() {}

// TestClientSpillsToRedisWhenKafkaIsDown: producing fails, yet every job is accepted (Spooled),
// stays accounted in its batch, and runs once Kafka is reachable and the control plane forwards the
// Redis outbox.
func TestClientSpillsToRedisWhenKafkaIsDown(t *testing.T) {
	e := NewEnv(t)
	ctx := context.Background()
	opt, _ := redis.ParseURL(e.s.RedisURL)
	rdb := redis.NewClient(opt)
	defer rdb.Close()
	c, err := client.New(ctx, client.Config{Redis: rdb, Producer: failingProducer{}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	batch, err := c.CreateBatch(ctx, client.BatchOptions{OnSuccess: &protocol.CallbackSpec{JobType: "it.callback"}})
	if err != nil {
		t.Fatal(err)
	}
	var in []client.JobInput
	var ids []string
	for i := 0; i < 6; i++ {
		id := fmt.Sprintf("sp-%d", i)
		ids = append(ids, id)
		in = append(in, client.JobInput{JobType: "it.ok", Options: []client.JobOption{client.WithJobID(id)}})
	}
	res, err := batch.PushMany(ctx, in)
	if err != nil {
		t.Fatalf("a spilled produce must not surface as an error: %v", err)
	}
	for _, r := range res {
		if !r.Spooled || !r.Delivered() {
			t.Fatalf("result %+v: want Spooled and Delivered", r)
		}
	}
	if _, err := batch.Seal(ctx); err != nil {
		t.Fatal(err)
	}
	if n, _ := rdb.LLen(ctx, protocol.KeyOutboxCallbacks).Result(); n != 6 {
		t.Fatalf("outbox holds %d items, want 6", n)
	}
	if status, total, _, _ := e.batchStatus(batch.ID()); status != "running" || total != 6 {
		t.Fatalf("batch must keep all 6 jobs while spilled: status=%s total=%d", status, total)
	}
	if e.stat("spooled") != 6 {
		t.Fatalf("spooled counter = %d, want 6", e.stat("spooled"))
	}

	// Kafka is back: control forwards the outbox, workers run the jobs, the batch completes.
	e.StartControl("sp-a", ControlOpts{})
	e.StartWorker("sp-w1", 8, 5*time.Second)
	e.WaitTerminal(Expectation{OK: ids, Batches: []string{batch.ID()}}, time.Minute)
	if err := waitFor(15*time.Second, func() error {
		if n := e.callbackCount(batch.ID(), "success"); n != 1 {
			return fmt.Errorf("on_success ran %d times", n)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestClientMiddlewareCanMutateAndSkip: client middleware edits an envelope before it is produced
// and can cancel a job, which is then neither produced nor counted in its batch.
func TestClientMiddlewareCanMutateAndSkip(t *testing.T) {
	e := NewEnv(t)
	ctx := context.Background()
	e.StartControl("cm-a", ControlOpts{})
	e.StartWorker("cm-w1", 8, 5*time.Second)
	e.WaitWorkersLive(1)
	c := e.NewClient()
	c.Use(func(_ context.Context, env *protocol.Envelope) error {
		if env.ID == "cm-skip" {
			return client.ErrSkipJob
		}
		if env.Args == nil {
			env.Args = map[string]interface{}{}
		}
		env.Args["stamped"] = "by-middleware"
		return nil
	})
	batch, err := c.CreateBatch(ctx, client.BatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	res, err := batch.PushMany(ctx, []client.JobInput{
		{JobType: "it.secret", Options: []client.JobOption{client.WithJobID("cm-keep"), client.WithoutEncryptedArgs()}},
		{JobType: "it.ok", Options: []client.JobOption{client.WithJobID("cm-skip")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !res[1].Skipped || res[1].Delivered() || !res[0].Delivered() {
		t.Fatalf("results: %+v", res)
	}
	if _, err := batch.Seal(ctx); err != nil {
		t.Fatal(err)
	}
	e.WaitTerminal(Expectation{OK: []string{"cm-keep"}, Batches: []string{batch.ID()}}, time.Minute)
	if status, total, ok, _ := e.batchStatus(batch.ID()); status != "success" || total != 1 || ok != 1 {
		t.Fatalf("skipped job must not be counted: status=%s total=%d ok=%d", status, total, ok)
	}
	seen, _ := e.Redis.HGet(ctx, "it:args", "cm-keep").Result()
	if !strings.Contains(seen, "by-middleware") {
		t.Fatalf("client middleware mutation lost: %q", seen)
	}
	if n, _ := e.Redis.HGet(ctx, keyRuns, "cm-skip").Result(); n != "" {
		t.Fatal("skipped job ran")
	}
}
