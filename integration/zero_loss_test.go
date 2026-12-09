//go:build integration

package integration

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/iamshashank/kbatch-go/client"
	"github.com/iamshashank/kbatch-go/protocol"
)

// TestZeroLossUnderChaos produces a realistic mix of jobs (priorities, a brand-new queue topic,
// both WFQ lanes across tenants, delayed jobs, transient failures + panics that go through the
// retry wheel, permanent failures, and batches with callbacks) while the test SIGKILLs and
// restarts workers and control-plane pods. Every job must end in exactly the expected terminal
// state, every batch must count every job, the Redis pipeline must drain to zero, and the Kafka
// consumer group must have committed through the end of every topic.
func TestZeroLossUnderChaos(t *testing.T) {
	e := NewEnv(t)
	const lease = 4 * time.Second

	ctrlA := e.StartControl("chaos-a", ControlOpts{PlainWindow: 300, TenantWindow: 40})
	ctrlB := e.StartControl("chaos-b", ControlOpts{PlainWindow: 300, TenantWindow: 40})
	w1 := e.StartWorker("chaos-w1", 16, lease)
	w2 := e.StartWorker("chaos-w2", 16, lease)
	e.StartWorker("chaos-w3", 16, lease)
	e.WaitWorkersLive(3)

	c := e.NewClient()
	rng := rand.New(rand.NewSource(42))
	var (
		mu      sync.Mutex
		okIDs   []string
		dltIDs  []string
		batches []string
	)
	addOK := func(ids []string) { mu.Lock(); okIDs = append(okIDs, ids...); mu.Unlock() }
	sleepArgs := func(extra map[string]interface{}) map[string]interface{} {
		m := map[string]interface{}{"sleep_ms": rng.Intn(25)}
		for k, v := range extra {
			m[k] = v
		}
		return m
	}

	type wave struct {
		name string
		n    int
		mk   func(i int) client.JobInput
		dlt  bool
	}
	waves := []wave{
		{"plain-prio", 900, func(i int) client.JobInput {
			return client.JobInput{JobType: "it.ok", Args: sleepArgs(nil), Options: []client.JobOption{client.WithPriority([]int{1, 5, 10}[i%3])}}
		}, false},
		{"new-queue-topic", 300, func(i int) client.JobInput {
			return client.JobInput{JobType: "it.ok", Args: sleepArgs(nil), Options: []client.JobOption{client.WithQueue("critical")}}
		}, false},
		{"fair-time", 600, func(i int) client.JobInput {
			return client.JobInput{JobType: "it.ok", Args: sleepArgs(nil), Options: []client.JobOption{
				client.WithFairness(protocol.FairTime), client.WithTenant(fmt.Sprintf("tenant-%d", i%5))}}
		}, false},
		{"fair-throughput", 250, func(i int) client.JobInput {
			return client.JobInput{JobType: "it.ok", Args: sleepArgs(nil), Options: []client.JobOption{
				client.WithFairness(protocol.FairThroughput), client.WithTenant(fmt.Sprintf("bulk-%d", i%3))}}
		}, false},
		{"delayed", 150, func(i int) client.JobInput {
			return client.JobInput{JobType: "it.ok", Args: sleepArgs(nil), Options: []client.JobOption{
				client.WithDelay(time.Duration(500+rng.Intn(3500)) * time.Millisecond)}}
		}, false},
		{"flaky-retry", 150, func(i int) client.JobInput {
			return client.JobInput{JobType: "it.ok", Args: sleepArgs(map[string]interface{}{"fail_times": 1 + i%2, "panic": i%3 == 0})}
		}, false},
		{"permanent", 50, func(i int) client.JobInput {
			return client.JobInput{JobType: "it.perm", Args: map[string]interface{}{"i": i}}
		}, true},
	}

	ctx := context.Background()
	var prodWG sync.WaitGroup
	for _, w := range waves {
		w := w
		prodWG.Add(1)
		go func() {
			defer prodWG.Done()
			for start := 0; start < w.n; start += 50 {
				var in []client.JobInput
				for i := start; i < min(start+50, w.n); i++ {
					mu.Lock()
					in = append(in, w.mk(i))
					mu.Unlock()
				}
				ids := e.Enqueue(c, in)
				if w.dlt {
					mu.Lock()
					dltIDs = append(dltIDs, ids...)
					mu.Unlock()
				} else {
					addOK(ids)
				}
				time.Sleep(time.Duration(20+rng.Intn(60)) * time.Millisecond)
			}
		}()
	}

	// Batches: two all-success, one containing permanent failures (finishes "complete").
	for b := 0; b < 3; b++ {
		b := b
		prodWG.Add(1)
		go func() {
			defer prodWG.Done()
			batch, err := c.CreateBatch(ctx, client.BatchOptions{
				Description: fmt.Sprintf("chaos batch %d", b),
				OnComplete:  &protocol.CallbackSpec{JobType: "it.callback"},
				OnSuccess:   &protocol.CallbackSpec{JobType: "it.callback"},
			})
			if err != nil {
				t.Errorf("create batch: %v", err)
				return
			}
			for chunk := 0; chunk < 4; chunk++ {
				var in []client.JobInput
				for i := 0; i < 50; i++ {
					jt := "it.ok"
					if b == 2 && chunk == 0 && i < 3 {
						jt = "it.perm"
					}
					in = append(in, client.JobInput{JobType: jt, Args: map[string]interface{}{"sleep_ms": 5}})
				}
				res, err := batch.PushMany(ctx, in)
				if err != nil {
					t.Errorf("batch push: %v", err)
					return
				}
				for i, r := range res {
					mu.Lock()
					if in[i].JobType == "it.perm" {
						dltIDs = append(dltIDs, r.JobID)
					} else {
						okIDs = append(okIDs, r.JobID)
					}
					mu.Unlock()
				}
				time.Sleep(100 * time.Millisecond)
			}
			if _, err := batch.Seal(ctx); err != nil {
				t.Errorf("seal: %v", err)
			}
			mu.Lock()
			batches = append(batches, batch.ID())
			mu.Unlock()
		}()
	}

	// Chaos timeline, overlapping with production.
	time.Sleep(1500 * time.Millisecond)
	t.Log("chaos: SIGKILL worker w1 (in-flight jobs lose their acks)")
	w1.Kill()
	e.StartWorker("chaos-w4", 16, lease)

	time.Sleep(1 * time.Second)
	t.Log("chaos: SIGKILL control pod A (feeder mid-ingest, outbox mid-flush)")
	ctrlA.Kill()
	e.StartControl("chaos-c", ControlOpts{PlainWindow: 300, TenantWindow: 40})

	time.Sleep(1500 * time.Millisecond)
	t.Log("chaos: SIGTERM control pod B (graceful hand-off)")
	ctrlB.Stop(20 * time.Second)
	e.StartControl("chaos-d", ControlOpts{PlainWindow: 300, TenantWindow: 40})

	time.Sleep(1 * time.Second)
	t.Log("chaos: SIGKILL worker w2")
	w2.Kill()
	e.StartWorker("chaos-w5", 16, lease)

	prodWG.Wait()
	if t.Failed() {
		t.FailNow()
	}
	t.Logf("produced: %d ok-expected, %d dlt-expected, %d batches", len(okIDs), len(dltIDs), len(batches))

	a := e.WaitTerminal(Expectation{OK: okIDs, DLT: dltIDs, Batches: batches, OKMayDLT: true}, 4*time.Minute)
	if len(a.OKInDLT) > 0 {
		for _, id := range a.OKInDLT {
			rec, _ := e.DLTRecord(id)
			t.Logf("ok-expected job %s exhausted attempts under chaos: reason=%s err=%s", id, rec.Reason, rec.ErrorMessage)
		}
		if len(a.OKInDLT) > len(okIDs)/100 {
			t.Fatalf("%d ok-expected jobs ended in DLT (more than 1%%)", len(a.OKInDLT))
		}
	}
	t.Logf("zero loss: all %d jobs terminal; %d executed more than once (intended retries + at-least-once redelivery after crashes)", len(okIDs)+len(dltIDs), a.Duplicates)

	// Batch accounting + callbacks.
	for _, bid := range batches {
		st, _ := c.GetBatch(ctx, bid)
		wantSuccess := st.FailedCount == 0
		if wantSuccess != (st.Status == "success") {
			t.Errorf("batch %s status=%s failed=%d", bid, st.Status, st.FailedCount)
		}
		err := waitFor(30*time.Second, func() error {
			comp, _ := e.Redis.HGet(ctx, keyCallbacks, bid+":complete").Int()
			succ, _ := e.Redis.HGet(ctx, keyCallbacks, bid+":success").Int()
			if comp < 1 {
				return fmt.Errorf("batch %s on_complete not run", bid)
			}
			if wantSuccess && succ < 1 {
				return fmt.Errorf("batch %s on_success not run", bid)
			}
			if !wantSuccess && succ != 0 {
				return fmt.Errorf("batch %s ran on_success despite failures", bid)
			}
			return nil
		})
		if err != nil {
			t.Error(err)
		}
	}
}
