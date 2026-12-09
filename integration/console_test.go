//go:build integration

package integration

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/iamshashank/kbatch-go/client"
)

func (e *Env) startWeb(rb *rubyRuntime) webClient {
	e.t.Helper()
	port := freePort()
	e.startRuby(rb, "web", []string{fmt.Sprintf("IT_WEB_PORT=%d", port)}, "-e", rubyWeb)
	web := webClient{t: e.t, base: fmt.Sprintf("http://127.0.0.1:%d", port)}
	if err := waitFor(30*time.Second, func() error {
		resp, err := http.Get(web.base + "/api/bootstrap")
		if err != nil {
			return err
		}
		resp.Body.Close()
		if resp.StatusCode != 200 {
			return fmt.Errorf("GET /api/bootstrap = %d", resp.StatusCode)
		}
		return nil
	}); err != nil {
		e.t.Fatalf("web ui did not come up: %v", err)
	}
	return web
}

func findQueue(body map[string]interface{}, name string) map[string]interface{} {
	qs, _ := body["queues"].([]interface{})
	for _, q := range qs {
		if m, ok := q.(map[string]interface{}); ok && m["name"] == name {
			return m
		}
	}
	return nil
}

func num(v interface{}) int64 {
	f, _ := v.(float64)
	return int64(f)
}

// waitOp polls the ops result the control plane stores for a console command.
func (w webClient) waitOp(id string) map[string]interface{} {
	w.t.Helper()
	var res map[string]interface{}
	if err := waitFor(60*time.Second, func() error {
		_, body := w.do("GET", "/api/ops/"+id, nil, false)
		if body["done"] != true {
			return fmt.Errorf("op %s not done", id)
		}
		res, _ = body["result"].(map[string]interface{})
		return nil
	}); err != nil {
		w.t.Fatal(err)
	}
	return res
}

// TestConsoleQueueControls drives the Sidekiq-style console over HTTP against the real stack:
// pausing a queue stops checkout while jobs-left stays exact across Kafka and Redis, purging
// dead-letters (never deletes) the ready window, resuming drains the Kafka backlog, replaying the
// purged jobs and running scheduled jobs early completes every job exactly as produced.
func TestConsoleQueueControls(t *testing.T) {
	e := NewEnv(t)
	rb := newRubyRuntime(e)
	ctx := context.Background()
	e.StartControl("console-control", ControlOpts{PlainWindow: 100})
	web := e.startWeb(rb)
	c := e.NewClient()

	if code, body := web.do("POST", "/api/queues/pause", map[string]interface{}{"queue": "ops", "paused": true}, true); code != 200 {
		t.Fatalf("pause = %d %v", code, body)
	}
	const total = 300
	inputs := make([]client.JobInput, total)
	for i := range inputs {
		inputs[i] = client.JobInput{JobType: "it.ok", Args: map[string]interface{}{"i": i}, Options: []client.JobOption{client.WithQueue("ops")}}
	}
	ids := e.Enqueue(c, inputs)
	var sched []string
	for i := 0; i < 5; i++ {
		r, err := c.EnqueueIn(ctx, time.Hour, "it.ok", map[string]interface{}{"later": i}, client.WithQueue("ops"))
		if err != nil || !r.Delivered() {
			t.Fatalf("enqueue_in: %v %v", err, r.Err)
		}
		sched = append(sched, r.JobID)
	}
	e.StartWorker("console-go", 8, 4*time.Second)
	e.WaitWorkersLive(1)

	// Paused: nothing runs, and every job is accounted for between Kafka backlog and Redis.
	var ready int64
	if err := waitFor(45*time.Second, func() error {
		_, body := web.do("GET", "/api/queues", nil, false)
		q := findQueue(body, "ops")
		if q == nil {
			return fmt.Errorf("queue ops not listed")
		}
		if q["paused"] != true {
			return fmt.Errorf("ops not shown paused")
		}
		ready = num(q["ready"])
		left := ready + num(q["kafka_backlog"]) + num(q["running"])
		if ready == 0 || left != total || num(q["scheduled"]) != 5 {
			return fmt.Errorf("ops ready=%d kafka=%d running=%d scheduled=%d, want %d left and 5 scheduled",
				ready, num(q["kafka_backlog"]), num(q["running"]), num(q["scheduled"]), total)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if n := e.Redis.SCard(ctx, keyOK).Val(); n != 0 {
		t.Fatalf("%d jobs ran while the queue was paused", n)
	}

	// Purge moves exactly the ready window to the DLT, with reason "purged".
	code, body := web.do("POST", "/api/queues/purge", map[string]interface{}{"queue": "ops"}, true)
	if code != 200 {
		t.Fatalf("purge = %d %v", code, body)
	}
	res := web.waitOp(fmt.Sprint(body["command_id"]))
	purged := num(res["dead_lettered"])
	if purged != ready {
		t.Fatalf("purge dead-lettered %d, ready window had %d (%v)", purged, ready, res)
	}
	var purgedIDs []string
	if err := waitFor(30*time.Second, func() error {
		_, body := web.do("GET", "/api/dlt?limit=500", nil, false)
		purgedIDs = purgedIDs[:0]
		items, _ := body["items"].([]interface{})
		for _, it := range items {
			m := it.(map[string]interface{})
			if m["reason"] == "purged" {
				env, _ := m["envelope"].(map[string]interface{})
				if env == nil || env["type"] != "it.ok" {
					return fmt.Errorf("purged record %v lost its envelope", m["id"])
				}
				purgedIDs = append(purgedIDs, fmt.Sprint(m["id"]))
			}
		}
		if int64(len(purgedIDs)) != purged {
			return fmt.Errorf("dlt shows %d purged, want %d", len(purgedIDs), purged)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Resume: the remaining backlog streams in from Kafka and runs.
	if code, body := web.do("POST", "/api/queues/pause", map[string]interface{}{"queue": "ops", "paused": false}, true); code != 200 {
		t.Fatalf("resume = %d %v", code, body)
	}
	if err := waitFor(90*time.Second, func() error {
		if n := e.Redis.SCard(ctx, keyOK).Val(); n < total-purged {
			return fmt.Errorf("it:ok=%d < %d", n, total-purged)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Replay the purged jobs and pull the scheduled ones forward from the console.
	code, body = web.do("POST", "/api/dlt/replay", map[string]interface{}{"ids": purgedIDs}, true)
	if code != 200 {
		t.Fatalf("replay = %d %v", code, body)
	}
	if res := web.waitOp(fmt.Sprint(body["command_id"])); num(res["replayed"]) != purged {
		t.Fatalf("replayed %v, want %d", res, purged)
	}
	_, sbody := web.do("GET", "/api/scheduled?kind=scheduled&queue=ops", nil, false)
	items, _ := sbody["items"].([]interface{})
	if len(items) != 5 {
		t.Fatalf("scheduled view shows %d ops jobs, want 5: %v", len(items), sbody)
	}
	var members []string
	for _, it := range items {
		m := it.(map[string]interface{})
		if m["type"] != "it.ok" || m["queue"] != "ops" || m["retry"] != false {
			t.Fatalf("scheduled item metadata wrong: %v", m)
		}
		members = append(members, fmt.Sprint(m["member"]))
	}
	code, body = web.do("POST", "/api/scheduled/run_now", map[string]interface{}{"members": members}, true)
	if code != 200 {
		t.Fatalf("run_now = %d %v", code, body)
	}
	if res := web.waitOp(fmt.Sprint(body["command_id"])); num(res["moved"]) != 5 {
		t.Fatalf("run_now moved %v, want 5", res)
	}

	all := append(append([]string{}, ids...), sched...)
	a := e.WaitTerminal(Expectation{OK: all}, 2*time.Minute)

	// The console's own counters agree with the audit.
	if err := waitFor(30*time.Second, func() error {
		_, ov := web.do("GET", "/api/overview", nil, false)
		census, _ := ov["census"].(map[string]interface{})
		if left := num(census["jobs_left"]); left != 0 {
			return fmt.Errorf("overview jobs_left=%d after everything finished (%v)", left, census)
		}
		_, perf := web.do("GET", "/api/performance?range=15m", nil, false)
		totals, _ := perf["totals"].(map[string]interface{})
		if num(totals["ok"]) < int64(len(all)) || num(totals["dlt_ext"]) != purged || num(totals["ingested"]) < total {
			return fmt.Errorf("performance totals %v", totals)
		}
		var opsRow map[string]interface{}
		for _, r := range perf["by_queue"].([]interface{}) {
			if m := r.(map[string]interface{}); m["name"] == "ops" {
				opsRow = m
			}
		}
		if opsRow == nil || num(opsRow["ok"]) < int64(len(all)) {
			return fmt.Errorf("performance by_queue[ops]=%v", opsRow)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	_, audit := web.do("GET", "/api/audit", nil, false)
	seen := map[string]bool{}
	for _, it := range audit["items"].([]interface{}) {
		seen[fmt.Sprint(it.(map[string]interface{})["op"])] = true
	}
	for _, op := range []string{"pause_queue", "resume_queue", "purge_queue", "replay_dlt", "sched_run_now"} {
		if !seen[op] {
			t.Fatalf("audit log missing %s: %v", op, seen)
		}
	}
	for _, path := range []string{"/api/health", "/api/kafka", "/api/busy", "/api/processes", "/queues/ops"} {
		if code, body := web.do("GET", path, nil, false); code != 200 {
			t.Fatalf("GET %s = %d %v", path, code, body)
		}
	}
	_, kv := web.do("GET", "/api/kafka", nil, false)
	if findTopic(kv, "kbatch.jobs.ops") == nil {
		t.Fatalf("kafka view missing kbatch.jobs.ops: %v", kv)
	}
	t.Logf("console: paused %d jobs, purged %d to DLT and replayed them, ran 5 scheduled early; %d duplicates", total, purged, a.Duplicates)
}

func findTopic(body map[string]interface{}, name string) map[string]interface{} {
	ts, _ := body["topics"].([]interface{})
	for _, t := range ts {
		if m, ok := t.(map[string]interface{}); ok && m["topic"] == name {
			return m
		}
	}
	return nil
}
