package kbatch_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/iamshashank/kbatch-go"
	"github.com/iamshashank/kbatch-go/control"
	"github.com/iamshashank/kbatch-go/kafkabus"
	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/runtimecfg"
	"github.com/iamshashank/kbatch-go/store"
	"github.com/iamshashank/kbatch-go/telemetry"
	"github.com/iamshashank/kbatch-go/worker"
)

type testStack struct {
	mr      *miniredis.Miniredis
	rdb     *redis.Client
	mb      *kafkabus.MemoryBus
	rec     *telemetry.Recorder
	st      *store.Store
	watcher *runtimecfg.Watcher
	feeder  *control.Feeder
	client  *kbatch.Client
	cursors map[string]int64
}

func newTestStack(t *testing.T, plainWindow int) *testStack {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	// 1 single partition in MemoryBus to prove 10 pods saturate 1 partition!
	mb := kafkabus.NewMemoryBus(1)
	rec := telemetry.NewRecorder(telemetry.Config{ServiceName: "kbatch-test", Env: "test"})
	st := store.New(rdb, rec)
	watcher := runtimecfg.NewWatcher(rdb, 5*time.Second)
	watcher.Start(context.Background())
	t.Cleanup(watcher.Stop)

	feeder := control.NewFeeder(st, watcher, rec, control.FeederConfig{
		DefaultPlainWindow:  plainWindow,
		DefaultTenantWindow: 500,
		PollBatchMax:        200,
	})

	cl, err := kbatch.NewClient(context.Background(), kbatch.ClientConfig{
		Redis:     rdb,
		Producer:  mb,
		Telemetry: rec,
		Watcher:   watcher,
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })

	return &testStack{
		mr:      mr,
		rdb:     rdb,
		mb:      mb,
		rec:     rec,
		st:      st,
		watcher: watcher,
		feeder:  feeder,
		client:  cl,
		cursors: make(map[string]int64),
	}
}

func (ts *testStack) stepControl(ctx context.Context, t *testing.T) {
	t.Helper()
	if _, err := control.FlushOutboxesOnce(ctx, ts.st, ts.mb, "test-ctrl"); err != nil {
		t.Fatalf("flush outboxes: %v", err)
	}
	if err := ts.feeder.DrainMemoryBusOnce(ctx, ts.mb, ts.cursors); err != nil {
		t.Fatalf("drain memory bus: %v", err)
	}
	if _, err := control.DispatchDueDelayedOnce(ctx, ts.st, ts.watcher, ts.mb, ts.mb, 200); err != nil {
		t.Fatalf("dispatch delayed: %v", err)
	}
	if err := ts.feeder.DrainMemoryBusOnce(ctx, ts.mb, ts.cursors); err != nil {
		t.Fatalf("drain memory bus 2: %v", err)
	}
}

// 1. Proves 10 Go Worker Pods concurrently utilize 1 single Kafka partition without hoarding!
func TestTenGoPodsUtilizeOneKafkaPartition(t *testing.T) {
	ts := newTestStack(t, 5000)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var podsUsed sync.Map
	var processed atomic.Int64

	type WorkArgs struct {
		Seq int    `json:"seq"`
		Pad string `json:"pad"` // >256B to exercise transparent gzip in Redis ready/inflight!
	}

	mux := kbatch.NewMux()
	kbatch.Register(mux, "compute.heavy", func(ctx context.Context, job *worker.Job[WorkArgs]) error {
		// Simulate simultaneous 40ms CPU/IO work so 1 pod alone could never finish fast; all 10 pods pull concurrently!
		time.Sleep(40 * time.Millisecond)
		processed.Add(1)
		return nil
	}, kbatch.Queue("compute"))

	// Spin up 10 separate Go Worker Engine instances (representing 10 pods, 2 slots each = 20 total slots).
	var wg sync.WaitGroup
	for p := 0; p < 10; p++ {
		podID := "pod-" + string(rune('A'+p))
		muxP := kbatch.NewMux()
		kbatch.Register(muxP, "compute.heavy", func(ctx context.Context, job *worker.Job[WorkArgs]) error {
			podsUsed.Store(podID, true)
			time.Sleep(45 * time.Millisecond)
			processed.Add(1)
			return nil
		}, kbatch.Queue("compute"))

		eng := kbatch.NewWorker(ts.rdb, muxP, kbatch.WorkerConfig{
			WorkerID:         podID,
			Concurrency:      2,
			Prefetch:         1, // strict anti-hoarding!
			PollIdleBackoff:  5 * time.Millisecond,
			AckFlushInterval: 5 * time.Millisecond,
			Telemetry:        ts.rec,
			Watcher:          ts.watcher,
		})
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = eng.Run(ctx)
		}()
	}

	_ = runtimecfg.RegisterHandlers(ctx, ts.rdb, mux.Specs())
	_ = ts.watcher.Refresh(ctx)

	bigPad := strings.Repeat("x", 400) // triggers gzip compression >= 256B
	inputs := make([]kbatch.JobInput, 20)
	for i := 0; i < 20; i++ {
		inputs[i] = kbatch.JobInput{
			JobType: "compute.heavy",
			Args:    WorkArgs{Seq: i, Pad: bigPad},
		}
	}
	if _, err := ts.client.EnqueueMany(ctx, inputs); err != nil {
		t.Fatalf("enqueue many: %v", err)
	}

	// Feed all 20 records from Partition 0 into Redis ready queue.
	ts.stepControl(ctx, t)

	deadline := time.Now().Add(3 * time.Second)
	for processed.Load() < 20 && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if processed.Load() != 20 {
		t.Fatalf("expected 20 jobs processed, got %d", processed.Load())
	}

	distinctPods := 0
	podsUsed.Range(func(_, _ interface{}) bool {
		distinctPods++
		return true
	})
	if distinctPods < 8 {
		t.Fatalf("expected work spread across >=8 of the 10 pods on 1 partition, got %d pods", distinctPods)
	}

	cancel()
	wg.Wait()
}

// 2. Proves Batch 3-bitmap completion, on_complete & on_success callbacks, Feeder window backpressure, and W3C tracing.
func TestBatchCallbacksWindowBackpressureAndTracing(t *testing.T) {
	// Small window of 5 to verify Feeder pauses cleanly when Redis window is full and resumes as workers drain!
	ts := newTestStack(t, 5)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var completedCB atomic.Int64
	var successCB atomic.Int64
	var seenTraceID atomic.Value

	mux := kbatch.NewMux()
	kbatch.Register(mux, "item.run", func(ctx context.Context, job *worker.Job[map[string]int]) error {
		if sc, ok := telemetry.SpanFromContext(ctx); ok {
			seenTraceID.Store(sc.TraceID)
		}
		return nil
	})
	kbatch.Register(mux, "batch.on_complete", func(ctx context.Context, job *worker.Job[map[string]interface{}]) error {
		completedCB.Add(1)
		return nil
	})
	kbatch.Register(mux, "batch.on_success", func(ctx context.Context, job *worker.Job[map[string]interface{}]) error {
		successCB.Add(1)
		return nil
	})

	_ = runtimecfg.RegisterHandlers(ctx, ts.rdb, mux.Specs())
	_ = ts.watcher.Refresh(ctx)

	parentSpan := telemetry.SpanContext{
		TraceID:    "4bf92f3577b34da6a3ce929d0e0e4736",
		SpanID:     "00f067aa0ba902b7",
		TraceFlags: 0x01,
	}
	traceCtx := telemetry.ContextWithSpan(ctx, parentSpan)

	b, err := ts.client.CreateBatch(traceCtx, kbatch.BatchOptions{
		Description: "12-item backpressure batch",
		OnComplete:  &kbatch.CallbackSpec{JobType: "batch.on_complete"},
		OnSuccess:   &kbatch.CallbackSpec{JobType: "batch.on_success"},
	})
	if err != nil {
		t.Fatalf("create batch: %v", err)
	}

	items := make([]kbatch.JobInput, 12)
	for i := 0; i < 12; i++ {
		items[i] = kbatch.JobInput{JobType: "item.run", Args: map[string]int{"i": i}}
	}
	if _, err := b.PushMany(traceCtx, items); err != nil {
		t.Fatalf("push many: %v", err)
	}
	if _, err := b.Seal(traceCtx); err != nil {
		t.Fatalf("seal: %v", err)
	}

	// First feeder pass: window=5, so only 5 of 12 are pushed into Redis; 7 remain on Kafka!
	ts.stepControl(ctx, t)
	if ts.cursors[protocol.JobsTopicForRuntime("default", protocol.RuntimeGo)] != 5 {
		t.Fatalf("expected feeder cursor paused at offset 5 due to window=5, got %d", ts.cursors[protocol.JobsTopicForRuntime("default", protocol.RuntimeGo)])
	}

	eng := kbatch.NewWorker(ts.rdb, mux, kbatch.WorkerConfig{
		Concurrency:      4,
		PollIdleBackoff:  5 * time.Millisecond,
		AckFlushInterval: 5 * time.Millisecond,
		Telemetry:        ts.rec,
		Watcher:          ts.watcher,
	})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = eng.Run(ctx) }()

	deadline := time.Now().Add(4 * time.Second)
	for (completedCB.Load() < 1 || successCB.Load() < 1) && time.Now().Before(deadline) {
		ts.stepControl(ctx, t)
		time.Sleep(15 * time.Millisecond)
	}

	if completedCB.Load() != 1 || successCB.Load() != 1 {
		t.Fatalf("expected both callbacks to fire exactly once, got complete=%d success=%d", completedCB.Load(), successCB.Load())
	}

	st, err := b.Status(ctx)
	if err != nil {
		t.Fatalf("batch status: %v", err)
	}
	if st.Status != "success" || st.CompletedCount != 12 || st.TotalJobs != 12 {
		t.Fatalf("unexpected batch status: %+v", st)
	}
	if gotTrace, _ := seenTraceID.Load().(string); gotTrace != parentSpan.TraceID {
		t.Fatalf("expected propagated W3C trace_id %s, got %q", parentSpan.TraceID, gotTrace)
	}

	// Verify Prometheus /metrics exposition includes counters & histograms.
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rr := httptest.NewRecorder()
	ts.rec.PrometheusHandler().ServeHTTP(rr, req)
	body := rr.Body.String()
	if !strings.Contains(body, "kbatch_jobs_processed_total") || !strings.Contains(body, "kbatch_jobs_duration_ms_bucket") {
		t.Fatalf("prometheus output missing expected metrics:\n%s", body)
	}

	cancel()
	wg.Wait()
}

// 3. Proves Multi-Tenant WFQ fairness, Delayed/Retry -> DLT -> Replay, Cron + Config Backup, and Tenant Guard!
func TestWFQDelayedDLTReplayCronAndTenantGuard(t *testing.T) {
	ts := newTestStack(t, 5000)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var orderMu sync.Mutex
	var execTenants []string
	var failAttempts atomic.Int64
	var cronRuns atomic.Int64

	mux := kbatch.NewMux()
	kbatch.Register(mux, "fair.work", func(ctx context.Context, job *worker.Job[map[string]string]) error {
		orderMu.Lock()
		execTenants = append(execTenants, job.Envelope.TenantID)
		orderMu.Unlock()
		return nil
	}, kbatch.Fairness(kbatch.FairThroughput))

	allowSucceedAfterReplay := atomic.Bool{}
	kbatch.Register(mux, "flaky.job", func(ctx context.Context, job *worker.Job[map[string]string]) error {
		if allowSucceedAfterReplay.Load() {
			return nil
		}
		failAttempts.Add(1)
		return kbatch.RetryAfter(20*time.Millisecond, errors.New("downstream 503"))
	}, kbatch.MaxAttempts(1))

	kbatch.Register(mux, "cron.cleanup", func(ctx context.Context, job *worker.Job[map[string]string]) error {
		cronRuns.Add(1)
		return nil
	})

	_ = runtimecfg.RegisterHandlers(ctx, ts.rdb, mux.Specs())
	_ = ts.rdb.HSet(ctx, protocol.KeyCfgTenantWeights, "vip", "5.0", "whale", "1.0").Err()
	_ = ts.watcher.Refresh(ctx)

	// Whale floods 10 jobs first; VIP enqueues 5 jobs afterward.
	for i := 0; i < 10; i++ {
		_, _ = ts.client.Enqueue(ctx, "fair.work", map[string]string{"n": "w"}, kbatch.WithTenant("whale"))
	}
	for i := 0; i < 5; i++ {
		_, _ = ts.client.Enqueue(ctx, "fair.work", map[string]string{"n": "v"}, kbatch.WithTenant("vip"))
	}
	ts.stepControl(ctx, t)

	eng := kbatch.NewWorker(ts.rdb, mux, kbatch.WorkerConfig{
		Concurrency:      1, // serialize to observe exact WFQ ordering!
		Prefetch:         1,
		PollIdleBackoff:  5 * time.Millisecond,
		AckFlushInterval: 5 * time.Millisecond,
		Telemetry:        ts.rec,
		Watcher:          ts.watcher,
	})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = eng.Run(ctx) }()

	deadline := time.Now().Add(3 * time.Second)
	for {
		orderMu.Lock()
		n := len(execTenants)
		orderMu.Unlock()
		if n >= 15 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Verify VIP finished all 5 jobs well before Whale finished its 10th job!
	orderMu.Lock()
	lastVIPIdx := -1
	for i, tnt := range execTenants {
		if tnt == "vip" {
			lastVIPIdx = i
		}
	}
	orderMu.Unlock()
	if lastVIPIdx < 0 || lastVIPIdx >= 10 {
		t.Fatalf("expected weight-5 VIP tenant to finish well ahead of whale tail; order=%v", execTenants)
	}

	// Test Retry -> Exhausted DLT -> UI Replay!
	enqRes, err := ts.client.Enqueue(ctx, "flaky.job", map[string]string{"k": "v"}, kbatch.WithTenant("noisy_tnt"))
	if err != nil {
		t.Fatalf("enqueue flaky: %v", err)
	}

	dltDeadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(dltDeadline) {
		ts.stepControl(ctx, t)
		n, _ := ts.rdb.ZCard(ctx, protocol.KeyViewDLTZSet).Result()
		if n >= 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if failAttempts.Load() != 2 { // initial attempt (0) + 1 retry (1) = 2 executions before DLT
		t.Fatalf("expected 2 attempts (initial + 1 retry) before DLT, got %d", failAttempts.Load())
	}

	// Now fix downstream & trigger replay_dlt via kb:ops:commands (just like Ruby UI does!).
	allowSucceedAfterReplay.Store(true)
	cmdBytes, _ := json.Marshal(protocol.OpsCommand{
		ID:  "cmd_test_1",
		Op:  "replay_dlt",
		IDs: []string{enqRes.JobID},
	})
	_ = ts.rdb.RPush(ctx, protocol.KeyOpsCommands, string(cmdBytes)).Err()
	_, _ = control.ProcessOpsCommandOnce(ctx, ts.st, ts.watcher, ts.mb)
	ts.stepControl(ctx, t)
	time.Sleep(80 * time.Millisecond)
	if dltRem, _ := ts.rdb.ZCard(ctx, protocol.KeyViewDLTZSet).Result(); dltRem != 0 {
		t.Fatalf("expected DLT item removed & replayed, remaining=%d", dltRem)
	}

	// Test Cron single-fire + Compacted Config Backup & Restore after Redis wipe!
	cronJSON, _ := json.Marshal(protocol.CronSpec{
		Name:     "hourly_clean",
		CronExpr: "* * * * *",
		Timezone: "UTC",
		JobType:  "cron.cleanup",
		Enabled:  true,
	})
	_ = ts.rdb.HSet(ctx, protocol.KeyCfgCron, "hourly_clean", string(cronJSON)).Err()

	baseNow := time.Date(2026, 12, 2, 12, 0, 5, 0, time.UTC)
	_ = control.RunCronTick(ctx, ts.st, ts.watcher, ts.rec, baseNow) // initializes NextRunMS = 12:01:00
	// Simulate 2 control pods racing at 12:01:02 -> single-fire NX guarantees only 1 job!
	_ = control.RunCronTick(ctx, ts.st, ts.watcher, ts.rec, baseNow.Add(time.Minute))
	_ = control.RunCronTick(ctx, ts.st, ts.watcher, ts.rec, baseNow.Add(time.Minute))
	ts.stepControl(ctx, t)
	time.Sleep(80 * time.Millisecond)
	if cronRuns.Load() != 1 {
		t.Fatalf("expected cron to fire exactly once across duplicate ticks, got %d", cronRuns.Load())
	}

	// Backup config to kbatch.config, wipe Redis kb:cfg:cron, and restore!
	if err := control.BackupConfigToKafka(ctx, ts.st, ts.mb); err != nil {
		t.Fatalf("backup config: %v", err)
	}
	_ = ts.rdb.Del(ctx, protocol.KeyCfgCron).Err()
	slices, _ := ts.mb.ReadPartitionSlice(protocol.TopicConfig, 0, 0, 10)
	if len(slices) == 0 {
		t.Fatalf("expected kbatch.config backup record")
	}
	if err := control.RestoreConfigSnapshot(ctx, ts.st, slices[len(slices)-1]); err != nil {
		t.Fatalf("restore config: %v", err)
	}
	if restored, _ := ts.rdb.HGet(ctx, protocol.KeyCfgCron, "hourly_clean").Result(); restored == "" {
		t.Fatalf("expected cron schedule restored from compacted kbatch.config")
	}

	cancel()
	wg.Wait()
}

// 4. Verifies Cross-Runtime Uniq Digest Vector (must match kbatch-ruby RSpec byte-for-byte!).
func TestCrossRuntimeUniqVector(t *testing.T) {
	args := map[string]interface{}{
		"b_html": "<tag>&val</tag>",
		"a_num":  42,
		"nested": map[string]interface{}{"z": true, "a": "utf8-✓"},
	}
	raw, hexFP := protocol.UniqDigest("Orders::SyncWorker", args)
	if len(raw) != 16 || len(hexFP) != 32 {
		t.Fatalf("unexpected digest lengths: raw=%d hex=%d", len(raw), len(hexFP))
	}
	canon := string(protocol.CanonicalJSON(args))
	expectedCanon := `{"a_num":42,"b_html":"<tag>&val</tag>","nested":{"a":"utf8-✓","z":true}}`
	if canon != expectedCanon {
		t.Fatalf("canonical JSON mismatch:\ngot:  %s\nwant: %s", canon, expectedCanon)
	}
	t.Logf("CROSS_RUNTIME_UNIQ_HEX=%s", hexFP)
}

// 5. Verifies bounded Redis state guarantees: DeleteBatch + ReconcileBatchIndexesOnce,
// crash-safe CancelScheduledPointers (settling batch failbit + releasing uniq lock),
// and oversized (>8KiB) DLT Redis compaction with full-payload Kafka replay.
func TestBoundedRedisOpsAndMemoryGuards(t *testing.T) {
	ts := newTestStack(t, 5000)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var replayedLen atomic.Int64
	var failFirst atomic.Bool
	failFirst.Store(true)

	type BigArgs struct {
		Key  string `json:"key"`
		Blob string `json:"blob"`
	}

	mux := kbatch.NewMux()
	kbatch.Register(mux, "big.job", func(ctx context.Context, job *worker.Job[BigArgs]) error {
		if failFirst.Load() {
			return worker.Permanent(errors.New("permanent poison"))
		}
		replayedLen.Store(int64(len(job.Args.Blob)))
		return nil
	}, kbatch.Queue("heavy"), kbatch.Uniq(time.Hour))

	eng := kbatch.NewWorker(ts.rdb, mux, kbatch.WorkerConfig{
		WorkerID:    "go-guard-1",
		Concurrency: 2,
		Telemetry:   ts.rec,
		Watcher:     ts.watcher,
	})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = eng.Run(ctx) }()

	// A. Create & delete a running batch; verify kb:b:counts stays exact and orphan jobs skip.
	bDel, err := ts.client.CreateBatch(ctx, kbatch.BatchOptions{Description: "to-delete"})
	if err != nil {
		t.Fatalf("create batch: %v", err)
	}
	if _, err := bDel.Push(ctx, "big.job", BigArgs{Key: "del-1", Blob: "small"}); err != nil {
		t.Fatalf("push: %v", err)
	}
	deleted, err := bDel.Delete(ctx)
	if err != nil || !deleted {
		t.Fatalf("expected Delete=true, got %v err=%v", deleted, err)
	}
	if runCnt, _ := ts.rdb.HGet(ctx, protocol.KeyBatchCounts, "running").Int64(); runCnt != 0 {
		t.Fatalf("expected running batch count 0 after delete, got %d", runCnt)
	}
	ts.stepControl(ctx, t)
	time.Sleep(50 * time.Millisecond)

	// B. Cancel a scheduled job belonging to a sealed batch AND holding a uniq lock:
	//    must settle batch failbit -> complete AND release uniq lock immediately!
	bSched, err := ts.client.CreateBatch(ctx, kbatch.BatchOptions{Description: "sched-cancel"})
	if err != nil {
		t.Fatalf("create batch 2: %v", err)
	}
	res, err := bSched.Push(ctx, "big.job", BigArgs{Key: "sched-uniq", Blob: "x"}, kbatch.WithRunAt(time.Now().Add(90*time.Second)))
	if err != nil || res.Deduped {
		t.Fatalf("push scheduled: res=%+v err=%v", res, err)
	}
	if _, err := bSched.Seal(ctx); err != nil {
		t.Fatalf("seal: %v", err)
	}
	ts.stepControl(ctx, t)

	members, _ := ts.rdb.ZRange(ctx, protocol.KeySchedPending, 0, -1).Result()
	if len(members) != 1 {
		t.Fatalf("expected 1 scheduled pointer, got %d", len(members))
	}
	cmdJSON, _ := json.Marshal(protocol.OpsCommand{
		ID:  "cmd_cancel_sched",
		Op:  "cancel_scheduled",
		IDs: members,
		By:  "test",
	})
	_ = ts.rdb.RPush(ctx, protocol.KeyOpsCommands, string(cmdJSON)).Err()
	if _, err := control.ProcessOpsCommandOnce(ctx, ts.st, ts.watcher, ts.mb); err != nil {
		t.Fatalf("process cancel_scheduled: %v", err)
	}
	ts.stepControl(ctx, t)

	st, err := bSched.Status(ctx)
	if err != nil {
		t.Fatalf("batch status: %v", err)
	}
	if st.Status != "complete" || st.FailedCount != 1 {
		t.Fatalf("expected cancelled scheduled job to settle batch as complete with 1 failure, got %+v", st)
	}
	// Uniq lock must have been released so an identical job is NOT deduped!
	res2, err := ts.client.Enqueue(ctx, "big.job", BigArgs{Key: "sched-uniq", Blob: "x"}, kbatch.WithRunAt(time.Now().Add(90*time.Second)))
	if err != nil || res2.Deduped {
		t.Fatalf("expected uniq lock released after cancel_scheduled, got res=%+v err=%v", res2, err)
	}

	// C. Enqueue a >16KiB job that permanently fails: Redis DLT view must truncate args (<2KiB),
	//    yet replay_dlt must restore the full 16KiB payload from Kafka kbatch.dead_letter!
	bigBlob := strings.Repeat("Z", 16*1024)
	enqBig, err := ts.client.Enqueue(ctx, "big.job", BigArgs{Key: "huge", Blob: bigBlob})
	if err != nil {
		t.Fatalf("enqueue big: %v", err)
	}
	for i := 0; i < 15; i++ {
		ts.stepControl(ctx, t)
		if raw, _ := ts.rdb.HGet(ctx, protocol.KeyViewDLTHash, enqBig.JobID).Result(); raw != "" {
			if len(raw) > 4096 {
				t.Fatalf("expected Redis DLT view entry to be compacted (<4KiB), got %d bytes", len(raw))
			}
			var drec protocol.DLTRecord
			_ = json.Unmarshal([]byte(raw), &drec)
			if !drec.ArgsTruncated {
				t.Fatalf("expected ArgsTruncated=true on oversized DLT view record")
			}
			break
		}
		time.Sleep(30 * time.Millisecond)
	}

	failFirst.Store(false)
	replayCmd, _ := json.Marshal(protocol.OpsCommand{
		ID:  "cmd_replay_big",
		Op:  "replay_dlt",
		IDs: []string{enqBig.JobID},
		By:  "test",
	})
	_ = ts.rdb.RPush(ctx, protocol.KeyOpsCommands, string(replayCmd)).Err()
	if _, err := control.ProcessOpsCommandOnce(ctx, ts.st, ts.watcher, ts.mb); err != nil {
		t.Fatalf("process replay_dlt: %v", err)
	}
	for i := 0; i < 15 && replayedLen.Load() == 0; i++ {
		ts.stepControl(ctx, t)
		time.Sleep(30 * time.Millisecond)
	}
	if replayedLen.Load() != int64(len(bigBlob)) {
		t.Fatalf("expected full %d-byte payload restored from Kafka on replay, got %d", len(bigBlob), replayedLen.Load())
	}

	// D. Simulate an abandoned unsealed batch whose hash expired: ReconcileBatchIndexesOnce fixes counts.
	_ = ts.rdb.ZAdd(ctx, protocol.KeyBatchIndexRun, redis.Z{Score: 1000, Member: "b_expired_ghost"}).Err()
	_ = ts.rdb.HIncrBy(ctx, protocol.KeyBatchCounts, "running", 1).Err()
	cleaned, err := control.ReconcileBatchIndexesOnce(ctx, ts.st, time.Now())
	if err != nil || cleaned != 1 {
		t.Fatalf("expected 1 ghost batch reconciled, got %d err=%v", cleaned, err)
	}
	if runCnt, _ := ts.rdb.HGet(ctx, protocol.KeyBatchCounts, "running").Int64(); runCnt != 0 {
		t.Fatalf("expected running count 0 after reconcile, got %d", runCnt)
	}

	cancel()
	wg.Wait()
}

// 6. Proves the Cascading Kafka Timing Wheel (0 Redis bytes for >2m scheduled & >15s retries)
//    plus bounded DefaultDelayedWindow backpressure on kbatch.delayed!
func TestCascadingKafkaTimingWheelAndDelayedWindowBackpressure(t *testing.T) {
	ts := newTestStack(t, 5000)
	ctx := context.Background()

	tierConsumer := control.NewTierConsumer(ts.st, ts.watcher, ts.mb, ts.rec, "test-feeder")
	tierCursors := make(map[string]int64)

	baseNow := time.Now()
	targetRunAt := baseNow.Add(26*time.Hour + 5*time.Minute) // >24h (note: client caps public RunAt at 14d, which is >24h!)

	res, err := ts.client.Enqueue(ctx, "wheel.job", map[string]any{"n": 1}, kbatch.WithRunAt(targetRunAt))
	if err != nil {
		t.Fatalf("enqueue 26h job: %v", err)
	}
	if res.Topic != protocol.TopicSched24h {
		t.Fatalf("expected initial topic %s, got %s", protocol.TopicSched24h, res.Topic)
	}
	// Must consume ZERO entries in kb:sched:pending while sitting in Kafka delay tiers!
	if zc, _ := ts.rdb.ZCard(ctx, protocol.KeySchedPending).Result(); zc != 0 {
		t.Fatalf("expected 0 Redis sched pointers while in 24h tier, got %d", zc)
	}

	// Before 24h elapses, TierConsumer holds the partition cursor without advancing or cascading.
	moved, err := tierConsumer.DrainMemoryBusOnce(ctx, ts.mb, tierCursors, baseNow.Add(1*time.Hour).UnixMilli())
	if err != nil || moved != 0 {
		t.Fatalf("expected 0 tier hops at +1h, got moved=%d err=%v", moved, err)
	}

	// Advance clock across the fixed-step tiers: 24h -> 2h -> 15m -> 2m -> kbatch.delayed!
	sim := baseNow.Add(24*time.Hour + 1*time.Second) // rem = ~2h5m -> hops to kbatch.sched.2h
	if moved, err = tierConsumer.DrainMemoryBusOnce(ctx, ts.mb, tierCursors, sim.UnixMilli()); err != nil || moved != 1 {
		t.Fatalf("expected hop 24h->2h, got moved=%d err=%v", moved, err)
	}
	sim = sim.Add(2*time.Hour + 1*time.Second) // rem = ~5m -> hops to kbatch.sched.2m
	if moved, err = tierConsumer.DrainMemoryBusOnce(ctx, ts.mb, tierCursors, sim.UnixMilli()); err != nil || moved != 1 {
		t.Fatalf("expected hop 2h->2m, got moved=%d err=%v", moved, err)
	}
	sim = sim.Add(2*time.Minute + 1*time.Second) // rem = ~3m -> hops to kbatch.sched.2m again
	if moved, err = tierConsumer.DrainMemoryBusOnce(ctx, ts.mb, tierCursors, sim.UnixMilli()); err != nil || moved != 1 {
		t.Fatalf("expected second 2m hop, got moved=%d err=%v", moved, err)
	}
	sim = sim.Add(2*time.Minute + 1*time.Second) // rem = ~1m (<2m!) -> enters kbatch.delayed precision head!
	if moved, err = tierConsumer.DrainMemoryBusOnce(ctx, ts.mb, tierCursors, sim.UnixMilli()); err != nil || moved != 1 {
		t.Fatalf("expected hop 2m->kbatch.delayed, got moved=%d err=%v", moved, err)
	}

	// Feeder now indexes the <2m job into kb:sched:pending!
	if err := ts.feeder.DrainMemoryBusOnce(ctx, ts.mb, ts.cursors); err != nil {
		t.Fatalf("feeder drain kbatch.delayed: %v", err)
	}
	if zc, _ := ts.rdb.ZCard(ctx, protocol.KeySchedPending).Result(); zc != 1 {
		t.Fatalf("expected 1 pointer in kb:sched:pending once <2m from due, got %d", zc)
	}

	// Retry outbox routing (>15s retry routes into kbatch.retry.* instead of kbatch.delayed).
	retryEnv := protocol.Envelope{
		Version:     protocol.WireVersion,
		ID:          "retry_tiered_1",
		JobType:     "wheel.job",
		Runtime:     protocol.RuntimeGo,
		Queue:       "default",
		Attempt:     2,
		MaxAttempts: 5,
		RunAtMS:     time.Now().Add(20 * time.Minute).UnixMilli(),
	}
	rawRetry, _ := retryEnv.MarshalJSONBytes()
	_ = ts.rdb.RPush(ctx, protocol.KeyOutboxDelayed, string(rawRetry)).Err()
	if _, err := control.FlushOutboxesOnce(ctx, ts.st, ts.mb, "test-ctrl"); err != nil {
		t.Fatalf("flush retry outbox: %v", err)
	}
	if cnt := ts.mb.TopicCount(protocol.TopicRetry15m); cnt != 1 {
		t.Fatalf("expected retry envelope routed to %s, got %d records", protocol.TopicRetry15m, cnt)
	}

	// Cancelled-batch short-circuit inside TierConsumer: drops job on next hop without cascading!
	cb, err := ts.client.CreateBatch(ctx, kbatch.BatchOptions{Description: "cancel-in-tier"})
	if err != nil {
		t.Fatalf("create batch: %v", err)
	}
	if _, err := cb.Push(ctx, "wheel.job", map[string]any{"x": 1}, kbatch.WithRunAt(baseNow.Add(5*time.Minute))); err != nil {
		t.Fatalf("push tier batch job: %v", err)
	}
	_, _ = cb.Seal(ctx)
	_, _ = cb.Cancel(ctx)
	_ = ts.watcher.Refresh(ctx)
	delayedEndBefore := ts.mb.TopicCount(protocol.TopicDelayed)
	if moved, err = tierConsumer.DrainMemoryBusOnce(ctx, ts.mb, tierCursors, baseNow.Add(6*time.Minute).UnixMilli()); err != nil || moved < 1 {
		t.Fatalf("expected cancelled batch job consumed and dropped in tier (moved>=1), got moved=%d err=%v", moved, err)
	}
	if ts.mb.TopicCount(protocol.TopicDelayed) != delayedEndBefore {
		t.Fatalf("cancelled batch job must not cascade into kbatch.delayed")
	}

	// Bounded DefaultDelayedWindow backpressure on kbatch.delayed:
	tsCap := newTestStack(t, 5000)
	cappedFeeder := control.NewFeeder(tsCap.st, tsCap.watcher, tsCap.rec, control.FeederConfig{
		DefaultPlainWindow:   5000,
		DefaultDelayedWindow: 3,
		PollBatchMax:         50,
	})
	capCursors := make(map[string]int64)
	for i := 0; i < 5; i++ {
		_, err := tsCap.client.Enqueue(ctx, "near.job", map[string]any{"i": i}, kbatch.WithRunAt(time.Now().Add(50*time.Millisecond)))
		if err != nil {
			t.Fatalf("enqueue near %d: %v", i, err)
		}
	}
	if err := cappedFeeder.DrainMemoryBusOnce(ctx, tsCap.mb, capCursors); err != nil {
		t.Fatalf("capped feeder drain 1: %v", err)
	}
	if zc, _ := tsCap.rdb.ZCard(ctx, protocol.KeySchedPending).Result(); zc != 3 {
		t.Fatalf("expected kb:sched:pending capped at DefaultDelayedWindow=3, got %d", zc)
	}
	time.Sleep(70 * time.Millisecond)
	if _, err := control.DispatchDueDelayedOnce(ctx, tsCap.st, tsCap.watcher, tsCap.mb, tsCap.mb, 50); err != nil {
		t.Fatalf("dispatch capped due: %v", err)
	}
	if err := cappedFeeder.DrainMemoryBusOnce(ctx, tsCap.mb, capCursors); err != nil {
		t.Fatalf("capped feeder drain 2: %v", err)
	}
	time.Sleep(20 * time.Millisecond)
	_, _ = control.DispatchDueDelayedOnce(ctx, tsCap.st, tsCap.watcher, tsCap.mb, tsCap.mb, 50)
	_ = cappedFeeder.DrainMemoryBusOnce(ctx, tsCap.mb, capCursors)
	if readyLen, _ := tsCap.rdb.LLen(ctx, protocol.ReadyQueueKey(protocol.RuntimeGo, 50, "default")).Result(); readyLen != 5 {
		t.Fatalf("expected all 5 delayed jobs eventually dispatched after window drained, got %d", readyLen)
	}
}

// 7. Proves 80% Redis memory circuit breaker (+ hysteresis), batch :seq/bitmap compaction,
//    WFQ inflight_cnt HDEL + idle vtime GC, cardinality caps, and UniqWhileExecuting!
func TestEnterpriseMemoryGuardsCircuitBreakerCompactionAndUniqWhileExecuting(t *testing.T) {
	ts := newTestStack(t, 5000)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// A. 80% Redis Memory High-Watermark Circuit Breaker with 5% Hysteresis.
	var simulatedUsedBytes atomic.Int64
	simulatedUsedBytes.Store(820) // 82% of 1000B -> trips 80% circuit breaker!
	memFeeder := control.NewFeeder(ts.st, ts.watcher, ts.rec, control.FeederConfig{
		DefaultPlainWindow:  5000,
		MaxRedisMemoryRatio: 0.80,
		MemSampleFn: func(context.Context) (int64, int64, error) {
			return simulatedUsedBytes.Load(), 1000, nil
		},
	})
	memCursors := make(map[string]int64)
	if _, err := ts.client.Enqueue(ctx, "cb.job", map[string]any{"k": 1}, kbatch.WithQueue("memq")); err != nil {
		t.Fatalf("enqueue memq: %v", err)
	}
	if err := memFeeder.DrainMemoryBusOnce(ctx, ts.mb, memCursors); err != nil {
		t.Fatalf("memFeeder drain at 82%%: %v", err)
	}
	if !memFeeder.IsMemoryBackpressured(ctx) {
		t.Fatalf("expected feeder memory circuit breaker active at 82%%")
	}
	if depth, _ := ts.rdb.LLen(ctx, protocol.ReadyQueueKey(protocol.RuntimeGo, 50, "memq")).Result(); depth != 0 {
		t.Fatalf("expected 0 ingested jobs while memory backpressured, got %d", depth)
	}

	// 78% is still above the 76% clear watermark (0.80 * 0.95) -> stays paused without flapping!
	simulatedUsedBytes.Store(780)
	_ = memFeeder.DrainMemoryBusOnce(ctx, ts.mb, memCursors)
	if !memFeeder.IsMemoryBackpressured(ctx) {
		t.Fatalf("expected hysteresis to keep circuit breaker active at 78%%")
	}

	// 74% drops below 76% -> circuit breaker clears and drains Kafka cleanly!
	simulatedUsedBytes.Store(740)
	if err := memFeeder.DrainMemoryBusOnce(ctx, ts.mb, memCursors); err != nil {
		t.Fatalf("memFeeder drain at 74%%: %v", err)
	}
	if memFeeder.IsMemoryBackpressured(ctx) {
		t.Fatalf("expected circuit breaker cleared at 74%%")
	}
	if depth, _ := ts.rdb.LLen(ctx, protocol.ReadyQueueKey(protocol.RuntimeGo, 50, "memq")).Result(); depth != 1 {
		t.Fatalf("expected 1 job ingested once memory dropped to 74%%, got %d", depth)
	}
	// Clear memq before starting worker below
	_ = ts.rdb.Del(ctx, protocol.ReadyQueueKey(protocol.RuntimeGo, 50, "memq")).Err()
	_ = ts.rdb.SRem(ctx, protocol.KeyActiveQueuesSet, protocol.ReadyQueueDescriptor(protocol.RuntimeGo, 50, "memq")).Err()

	// B. Worker handlers for Batch compaction, WFQ GC, Cardinality cap, and UniqWhileExecuting.
	var execUniqRuns atomic.Int64
	var execBarrier = make(chan struct{})
	var execEntered atomic.Int64

	mux := kbatch.NewMux()
	kbatch.Register(mux, "guard.ok", func(ctx context.Context, job *worker.Job[map[string]any]) error {
		return nil
	})
	kbatch.Register(mux, "guard.permfail", func(ctx context.Context, job *worker.Job[map[string]any]) error {
		return worker.Permanent(errors.New("boom"))
	})
	kbatch.Register(mux, "guard.fair", func(ctx context.Context, job *worker.Job[map[string]any]) error {
		return nil
	}, kbatch.Fairness(protocol.FairTime))
	kbatch.Register(mux, "guard.exec_uniq", func(ctx context.Context, job *worker.Job[map[string]any]) error {
		execUniqRuns.Add(1)
		execEntered.Add(1)
		<-execBarrier
		return nil
	}, kbatch.UniqWhileExecuting(2*time.Minute))

	_ = runtimecfg.RegisterHandlers(ctx, ts.rdb, mux.Specs())
	_ = ts.watcher.Refresh(ctx)

	// Enqueue two identical while_executing jobs BEFORE starting the worker -> 0 Redis uniq keys while queued!
	u1, err := ts.client.Enqueue(ctx, "guard.exec_uniq", map[string]any{"acct": 77})
	if err != nil || u1.Deduped {
		t.Fatalf("enqueue exec_uniq 1: res=%+v err=%v", u1, err)
	}
	u2, err := ts.client.Enqueue(ctx, "guard.exec_uniq", map[string]any{"acct": 77})
	if err != nil || u2.Deduped {
		t.Fatalf("while_executing must NOT dedupe at enqueue time: res=%+v err=%v", u2, err)
	}
	for _, k := range ts.mr.Keys() {
		if strings.HasPrefix(k, protocol.KeyUniqPrefix) {
			t.Fatalf("expected ZERO Redis uniq keys while queued on Kafka, found %q", k)
		}
	}

	eng := kbatch.NewWorker(ts.rdb, mux, kbatch.WorkerConfig{
		Concurrency:      4,
		PollIdleBackoff:  5 * time.Millisecond,
		AckFlushInterval: 5 * time.Millisecond,
		Telemetry:        ts.rec,
		Watcher:          ts.watcher,
	})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = eng.Run(ctx) }()

	// Drain the two identical while_executing jobs into ready queue so 2 worker goroutines race on them!
	ts.stepControl(ctx, t)
	deadline := time.Now().Add(2 * time.Second)
	for execEntered.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	// Give the second worker slot time to check out the duplicate and get deduped by acquire_uniq.lua.
	time.Sleep(60 * time.Millisecond)
	close(execBarrier)
	time.Sleep(60 * time.Millisecond)

	if execUniqRuns.Load() != 1 {
		t.Fatalf("expected UniqWhileExecuting handler to run once across concurrent duplicates, ran %d times", execUniqRuns.Load())
	}
	// Once finished (and execBarrier is already closed), the while_executing lock must be released so a fresh invocation runs!
	if _, err := ts.client.Enqueue(ctx, "guard.exec_uniq", map[string]any{"acct": 77}); err != nil {
		t.Fatalf("enqueue exec_uniq 3: %v", err)
	}
	ts.stepControl(ctx, t)
	for i := 0; i < 20 && execUniqRuns.Load() < 2; i++ {
		time.Sleep(15 * time.Millisecond)
	}
	if execUniqRuns.Load() != 2 {
		t.Fatalf("expected UniqWhileExecuting lock released after completion, runs=%d", execUniqRuns.Load())
	}

	// C. Batch :seq elimination & immediate bitmap deletion on "success" (vs retention on "complete").
	bOk, _ := ts.client.CreateBatch(ctx, kbatch.BatchOptions{Description: "compact-ok"})
	_, _ = bOk.Push(ctx, "guard.ok", map[string]any{"i": 1})
	_, _ = bOk.Push(ctx, "guard.ok", map[string]any{"i": 2})
	_, _ = bOk.Seal(ctx)
	if ts.mr.Exists(protocol.BatchSeqKey(bOk.ID())) {
		t.Fatalf("expected separate :seq Redis key eliminated (stored inside batch hash)")
	}
	ts.stepControl(ctx, t)
	for i := 0; i < 30; i++ {
		st, _ := bOk.Status(ctx)
		if st != nil && st.Status == "success" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	stOk, _ := bOk.Status(ctx)
	if stOk == nil || stOk.Status != "success" || stOk.CompletedCount != 2 {
		t.Fatalf("expected batch success 2/2, got %+v", stOk)
	}
	if ts.mr.Exists(protocol.BatchTouchBitKey(bOk.ID())) || ts.mr.Exists(protocol.BatchOkBitKey(bOk.ID())) || ts.mr.Exists(protocol.BatchFailBitKey(bOk.ID())) {
		t.Fatalf("expected touchbit/okbit/failbit immediately compacted on batch success")
	}

	bPart, _ := ts.client.CreateBatch(ctx, kbatch.BatchOptions{Description: "retain-partial"})
	_, _ = bPart.Push(ctx, "guard.ok", map[string]any{"i": 1})
	_, _ = bPart.Push(ctx, "guard.permfail", map[string]any{"i": 2})
	_, _ = bPart.Seal(ctx)
	ts.stepControl(ctx, t)
	for i := 0; i < 30; i++ {
		st, _ := bPart.Status(ctx)
		if st != nil && st.Status == "complete" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !ts.mr.Exists(protocol.BatchOkBitKey(bPart.ID())) || !ts.mr.Exists(protocol.BatchFailBitKey(bPart.ID())) {
		t.Fatalf("expected okbit/failbit retained on partial-failure 'complete' batch for DLT replay")
	}

	// D. WFQ inflight_cnt HDEL on zero + 24/7 GCIdleFairTenantsOnce under active ring traffic.
	_, _ = ts.client.Enqueue(ctx, "guard.fair", map[string]any{"x": 1}, kbatch.WithTenant("t-ephemeral"))
	ts.stepControl(ctx, t)
	time.Sleep(80 * time.Millisecond)
	if exists, _ := ts.rdb.HExists(ctx, protocol.FairTenantInflightKey(protocol.FairTime), "t-ephemeral").Result(); exists {
		t.Fatalf("expected t-ephemeral HDEL'd from inflight_cnt when in-flight returned to 0")
	}
	// Simulate an active tenant in the ring with higher virtual time (on paused t-active so background worker leaves it queued).
	ringKey := protocol.FairRingKey(protocol.FairTime, protocol.RuntimeGo)
	vtimeKey := protocol.FairVTimeKey(protocol.FairTime, protocol.RuntimeGo)
	activeReadyKey := protocol.FairReadyKey(protocol.FairTime, protocol.RuntimeGo, "t-active")
	_ = ts.rdb.SAdd(ctx, protocol.KeyCfgPausedTenants, "t-active").Err()
	_ = ts.rdb.RPush(ctx, activeReadyKey, "active-placeholder").Err()
	_ = ts.rdb.ZAdd(ctx, ringKey, redis.Z{Score: 999_999, Member: "t-active"}).Err()
	_ = ts.rdb.HSet(ctx, vtimeKey, "t-active", "999999").Err()
	pruned, err := control.GCIdleFairTenantsOnce(ctx, ts.st)
	if err != nil || pruned < 1 {
		t.Fatalf("expected GCIdleFairTenantsOnce to prune idle t-ephemeral, pruned=%d err=%v", pruned, err)
	}
	if stillThere, _ := ts.rdb.HExists(ctx, vtimeKey, "t-ephemeral").Result(); stillThere {
		t.Fatalf("expected t-ephemeral pruned from %s", vtimeKey)
	}
	if activeThere, _ := ts.rdb.HExists(ctx, vtimeKey, "t-active").Result(); !activeThere {
		t.Fatalf("expected active tenant t-active preserved in %s", vtimeKey)
	}
	_ = ts.rdb.ZRem(ctx, ringKey, "t-active").Err()
	_ = ts.rdb.Del(ctx, activeReadyKey).Err()
	_ = ts.rdb.SRem(ctx, protocol.KeyCfgPausedTenants, "t-active").Err()

	// E. High-cardinality kb:stats:total field cap rolls unknown series into _other.
	pipe := ts.rdb.Pipeline()
	for i := 0; i < 2005; i++ {
		pipe.HSet(ctx, protocol.KeyStatsTotal, "seed_field_"+strings.Repeat("x", 4)+string(rune('A'+(i%26)))+jsonNumber(i), 1)
	}
	_, _ = pipe.Exec(ctx)
	_, _ = ts.client.Enqueue(ctx, "guard.ok", map[string]any{"z": 1}, kbatch.WithQueue("brand_new_dynamic_q"))
	ts.stepControl(ctx, t)
	time.Sleep(80 * time.Millisecond)
	if otherCnt, _ := ts.rdb.HGet(ctx, protocol.KeyStatsTotal, "q:_other:ok").Int64(); otherCnt < 1 {
		t.Fatalf("expected excess queue cardinality rolled into q:_other:ok, got %d", otherCnt)
	}

	cancel()
	wg.Wait()
}

func jsonNumber(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}


func TestClientCronManagementAPI(t *testing.T) {
	ts := newTestStack(t, 100)
	ctx := context.Background()

	if err := ts.client.UpsertCron(ctx, kbatch.CronOptions{Name: "bad", Cron: "not a cron", JobType: "x"}); err == nil {
		t.Fatalf("expected invalid cron expression to be rejected")
	}
	if err := ts.client.UpsertCron(ctx, kbatch.CronOptions{Name: "bad", Cron: "@hourly", JobType: "x", Timezone: "Mars/Base"}); err == nil {
		t.Fatalf("expected invalid timezone to be rejected")
	}
	if err := ts.client.UpsertCron(ctx, kbatch.CronOptions{Name: "bad", Cron: "@hourly", JobType: "x", MisfirePolicy: "nope"}); err == nil {
		t.Fatalf("expected invalid misfire policy to be rejected")
	}

	if err := ts.client.UpsertCron(ctx, kbatch.CronOptions{
		Name: "nightly export", Cron: "0 2 * * *", Timezone: "America/New_York",
		JobType: "segment.export", Args: map[string]interface{}{"segment_id": 42}, TenantID: "acme",
	}); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	list, err := ts.client.ListCrons(ctx)
	if err != nil || len(list) != 1 {
		t.Fatalf("list: %v %v", list, err)
	}
	if list[0].Name != "nightly_export" || !list[0].Enabled || list[0].MisfirePolicy != "fire_once" || list[0].Timezone != "America/New_York" {
		t.Fatalf("unexpected entry: %+v", list[0])
	}
	if ok, _ := ts.client.DisableCron(ctx, "nightly export"); !ok {
		t.Fatalf("disable should find cron")
	}
	if l, _ := ts.client.ListCrons(ctx); l[0].Enabled {
		t.Fatalf("expected disabled")
	}
	if ok, _ := ts.client.EnableCron(ctx, "nightly export"); !ok {
		t.Fatalf("enable should find cron")
	}
	if ok, _ := ts.client.DisableCron(ctx, "missing"); ok {
		t.Fatalf("disable of missing cron must report false")
	}
	if ok, err := ts.client.DeleteCron(ctx, "nightly export"); !ok || err != nil {
		t.Fatalf("delete: %v %v", ok, err)
	}
	if l, _ := ts.client.ListCrons(ctx); len(l) != 0 {
		t.Fatalf("expected empty after delete")
	}
}

func TestClientDedicatedRateLimitRedisURL(t *testing.T) {
	mrCore := miniredis.RunT(t)
	mrRL := miniredis.RunT(t)
	mb := kafkabus.NewMemoryBus(1)
	ctx := context.Background()

	// Without RateLimitRedisURL, RateLimitRedis() reuses core Redis().
	clShared, err := kbatch.NewClient(ctx, kbatch.ClientConfig{
		RedisURL: "redis://" + mrCore.Addr(),
		Producer: mb,
	})
	if err != nil {
		t.Fatalf("NewClient shared: %v", err)
	}
	defer clShared.Close()
	if clShared.RateLimitRedis() != clShared.Redis() {
		t.Fatalf("expected RateLimitRedis() to alias Redis() when RateLimitRedisURL is empty")
	}

	// With RateLimitRedisURL, RateLimitRedis() points to the dedicated Redis instance.
	clSplit, err := kbatch.NewClient(ctx, kbatch.ClientConfig{
		RedisURL:          "redis://" + mrCore.Addr(),
		RateLimitRedisURL: "redis://" + mrRL.Addr(),
		Producer:          mb,
	})
	if err != nil {
		t.Fatalf("NewClient split: %v", err)
	}
	defer clSplit.Close()
	if clSplit.RateLimitRedis() == clSplit.Redis() {
		t.Fatalf("expected RateLimitRedis() to be distinct from Redis() when RateLimitRedisURL is set")
	}
	rl := kbatch.NewLimiter(clSplit.RateLimitRedis())
	if err := rl.Bucket("isolated-bkt", 5, time.Minute).Within(ctx, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("isolated limiter failed: %v", err)
	}
	if len(mrRL.Keys()) == 0 {
		t.Fatalf("expected rate-limiter key in dedicated Redis")
	}
	if len(mrCore.Keys()) != 0 {
		t.Fatalf("expected zero rate-limiter keys in core Redis, got %v", mrCore.Keys())
	}
}
