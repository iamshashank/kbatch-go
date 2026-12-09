//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/iamshashank/kbatch-go/client"
	"github.com/iamshashank/kbatch-go/protocol"
)

// TestBackpressureKeepsBacklogOnKafka: with no workers running, the feeder must stop at the
// configured Redis window per queue / per tenant and leave the rest on Kafka; once workers start,
// every job drains.
func TestBackpressureKeepsBacklogOnKafka(t *testing.T) {
	e := NewEnv(t)
	const plainCap, tenantCap = 50, 10
	e.StartControl("bp-a", ControlOpts{PlainWindow: plainCap, TenantWindow: tenantCap})
	c := e.NewClient()

	var in []client.JobInput
	for i := 0; i < 2000; i++ {
		in = append(in, client.JobInput{JobType: "it.ok"})
	}
	for i := 0; i < 300; i++ {
		in = append(in, client.JobInput{JobType: "it.ok", Options: []client.JobOption{
			client.WithFairness(protocol.FairTime), client.WithTenant(fmt.Sprintf("bp-%d", i%3))}})
	}
	ids := e.Enqueue(c, in)

	ctx := context.Background()
	var maxPlain, maxTenant int64
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		descs, _ := e.Redis.SMembers(ctx, protocol.KeyActiveQueuesSet).Result()
		for _, d := range descs {
			n, _ := e.Redis.LLen(ctx, protocol.ReadyQueueKeyFromDesc(d)).Result()
			maxPlain = max(maxPlain, n)
		}
		iter := e.Redis.Scan(ctx, 0, protocol.FairReadyPrefix(protocol.FairTime, protocol.RuntimeGo)+"*", 100).Iterator()
		for iter.Next(ctx) {
			n, _ := e.Redis.LLen(ctx, iter.Val()).Result()
			maxTenant = max(maxTenant, n)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if maxPlain != plainCap {
		t.Fatalf("plain ready window peaked at %d, want exactly the cap %d", maxPlain, plainCap)
	}
	if maxTenant > tenantCap || maxTenant == 0 {
		t.Fatalf("tenant ready window peaked at %d, want 1..%d", maxTenant, tenantCap)
	}
	t.Logf("backpressure held: plain<=%d tenant<=%d with %d jobs queued on Kafka", maxPlain, maxTenant, len(ids))

	e.StartWorker("bp-w1", 32, 5*time.Second)
	e.StartWorker("bp-w2", 32, 5*time.Second)
	e.WaitTerminal(Expectation{OK: ids}, 2*time.Minute)
}

// TestDelayedJobsAndCron: delayed jobs go through kbatch.delayed and the exact-offset dispatcher;
// none may run early. Cron fires both on schedule and on a manual trigger through the outbox.
func TestDelayedJobsAndCron(t *testing.T) {
	e := NewEnv(t)
	e.StartControl("dl-a", ControlOpts{})
	e.StartWorker("dl-w1", 16, 5*time.Second)
	e.WaitWorkersLive(1)
	c := e.NewClient()
	ctx := context.Background()

	runAt := map[string]time.Time{}
	var in []client.JobInput
	base := time.Now()
	for i := 0; i < 60; i++ {
		at := base.Add(time.Duration(2+i%5) * time.Second)
		in = append(in, client.JobInput{JobType: "it.ok", Options: []client.JobOption{client.WithRunAt(at)}})
	}
	res, err := c.EnqueueMany(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for i, r := range res {
		if r.Topic != protocol.TopicDelayed {
			t.Fatalf("delayed job routed to %s", r.Topic)
		}
		ids = append(ids, r.JobID)
		runAt[r.JobID] = base.Add(time.Duration(2+i%5) * time.Second)
	}

	spec, _ := json.Marshal(protocol.CronSpec{Name: "it-cron", CronExpr: "* * * * *", JobType: "it.ok", Enabled: true})
	if err := e.Redis.HSet(ctx, protocol.KeyCfgCron, "it-cron", string(spec)).Err(); err != nil {
		t.Fatal(err)
	}

	e.WaitTerminal(Expectation{OK: ids}, time.Minute)
	ranAt, _ := e.Redis.HGetAll(ctx, keyRanAt).Result()
	var worstLate time.Duration
	for _, id := range ids {
		var ms int64
		fmt.Sscan(ranAt[id], &ms)
		ran := time.UnixMilli(ms)
		if early := runAt[id].Sub(ran); early > 50*time.Millisecond {
			t.Errorf("job %s ran %s early", id, early)
		}
		worstLate = max(worstLate, ran.Sub(runAt[id]))
	}
	t.Logf("delayed: all %d ran on/after run_at; worst lateness %s", len(ids), worstLate)
	if worstLate > 5*time.Second {
		t.Errorf("delayed dispatch too slow: worst lateness %s", worstLate)
	}

	e.PushOps(protocol.OpsCommand{ID: "it-trigger", Op: "trigger_cron", Params: map[string]string{"name": "it-cron"}})
	findRun := func(prefix string) error {
		ok, _ := e.Redis.SMembers(ctx, keyOK).Result()
		for _, id := range ok {
			if strings.HasPrefix(id, prefix) {
				return nil
			}
		}
		return fmt.Errorf("no successful job with id prefix %q", prefix)
	}
	if err := waitFor(20*time.Second, func() error { return findRun("cron:manual:it-cron:") }); err != nil {
		t.Fatal(err)
	}
	// Scheduled fire happens at the next minute boundary.
	if err := waitFor(75*time.Second, func() error { return findRun("cron:it-cron:") }); err != nil {
		t.Fatal(err)
	}
	t.Log("cron: manual trigger and scheduled fire both executed")
}

// TestBatchCallbacksAndDLTReplay: a batch with failures finishes "complete" and runs on_complete
// only; replaying the dead-lettered jobs from the DLT (through Kafka) upgrades it to "success"
// and runs on_success.
func TestBatchCallbacksAndDLTReplay(t *testing.T) {
	e := NewEnv(t)
	e.StartControl("bt-a", ControlOpts{})
	e.StartWorker("bt-w1", 16, 5*time.Second)
	e.WaitWorkersLive(1)
	c := e.NewClient()
	ctx := context.Background()

	batch, err := c.CreateBatch(ctx, client.BatchOptions{
		Description: "replay me",
		OnComplete:  &protocol.CallbackSpec{JobType: "it.callback"},
		OnSuccess:   &protocol.CallbackSpec{JobType: "it.callback"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var in []client.JobInput
	var okIDs, failIDs []string
	for i := 0; i < 20; i++ {
		id := fmt.Sprintf("bt-job-%02d", i)
		if i%10 == 3 {
			failIDs = append(failIDs, id)
			e.Redis.Set(ctx, failPrefix+id, "1", 0)
		} else {
			okIDs = append(okIDs, id)
		}
		in = append(in, client.JobInput{JobType: "it.ok", Options: []client.JobOption{client.WithJobID(id)}})
	}
	if _, err := batch.PushMany(ctx, in); err != nil {
		t.Fatal(err)
	}
	if _, err := batch.Seal(ctx); err != nil {
		t.Fatal(err)
	}

	e.WaitTerminal(Expectation{OK: okIDs, DLT: failIDs, Batches: []string{batch.ID()}}, time.Minute)
	st, _ := batch.Status(ctx)
	if st.Status != "complete" || st.FailedCount != 2 {
		t.Fatalf("before replay: status=%s failed=%d", st.Status, st.FailedCount)
	}
	waitCallback := func(event string, want int) {
		t.Helper()
		err := waitFor(20*time.Second, func() error {
			n, _ := e.Redis.HGet(ctx, keyCallbacks, batch.ID()+":"+event).Int()
			if n != want {
				return fmt.Errorf("on_%s ran %d times, want %d", event, n, want)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	waitCallback("complete", 1)
	waitCallback("success", 0)

	for _, id := range failIDs {
		e.Redis.Del(ctx, failPrefix+id)
	}
	e.PushOps(protocol.OpsCommand{ID: "it-replay", Op: "replay_dlt", IDs: failIDs})

	e.WaitTerminal(Expectation{OK: append(okIDs, failIDs...), Batches: []string{batch.ID()}}, time.Minute)
	for _, id := range failIDs {
		if _, inDLT := e.DLTRecord(id); inDLT {
			t.Errorf("replayed job %s still listed in DLT", id)
		}
	}
	st, _ = batch.Status(ctx)
	if st.Status != "success" || st.FailedCount != 0 || st.CompletedCount != 20 {
		t.Fatalf("after replay: status=%s ok=%d failed=%d", st.Status, st.CompletedCount, st.FailedCount)
	}
	waitCallback("success", 1)
	waitCallback("complete", 1)
	t.Log("batch: complete -> DLT replay -> success, each callback exactly once")
}

// TestCorruptRecordsDoNotStallOrVanish: garbage bytes on a jobs topic are dead-lettered with their
// raw payload, an envelope without an id gets a deterministic one, and valid jobs keep flowing.
func TestCorruptRecordsDoNotStallOrVanish(t *testing.T) {
	e := NewEnv(t)
	e.StartControl("cr-a", ControlOpts{})
	e.StartWorker("cr-w1", 8, 5*time.Second)
	e.WaitWorkersLive(1)
	c := e.NewClient()
	ctx := context.Background()

	kcl, err := kgo.NewClient(kgo.SeedBrokers(e.s.Brokers...), kgo.DefaultProduceTopic(protocol.JobsTopic(protocol.DefaultQueue)))
	if err != nil {
		t.Fatal(err)
	}
	defer kcl.Close()
	noID := `{"v":2,"type":"it.ok","rt":"go","q":"default","prio":5,"args":{},"att":0,"max_att":3}`
	recs := []*kgo.Record{
		{Key: []byte("k"), Value: []byte("\x00\x01not json at all")},
		{Key: []byte("k"), Value: []byte(`{"v":2,"type":""}`)},
		{Key: []byte("k"), Value: []byte(noID)},
	}
	if err := kcl.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	ids := e.Enqueue(c, []client.JobInput{{JobType: "it.ok"}, {JobType: "it.ok"}, {JobType: "it.ok"}})

	e.WaitTerminal(Expectation{OK: ids}, time.Minute)
	err = waitFor(20*time.Second, func() error {
		items, _ := e.Redis.HGetAll(ctx, protocol.KeyViewDLTHash).Result()
		corrupt := 0
		for id, raw := range items {
			var rec protocol.DLTRecord
			_ = json.Unmarshal([]byte(raw), &rec)
			if strings.HasPrefix(id, "corrupt:") && rec.Reason == "corrupt_record" && rec.Raw != "" {
				corrupt++
			}
		}
		if corrupt != 2 {
			return fmt.Errorf("%d corrupt records dead-lettered, want 2", corrupt)
		}
		ok, _ := e.Redis.SMembers(ctx, keyOK).Result()
		for _, id := range ok {
			if strings.HasPrefix(id, "kafka-"+protocol.JobsTopic(protocol.DefaultQueue)) {
				return nil
			}
		}
		return fmt.Errorf("id-less envelope was not executed under a derived id")
	})
	if err != nil {
		t.Fatal(err)
	}
	e.AssertGroupCaughtUp(20 * time.Second)
}
