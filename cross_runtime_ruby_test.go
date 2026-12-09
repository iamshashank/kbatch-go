package kbatch_test

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iamshashank/kbatch-go"
	"github.com/iamshashank/kbatch-go/kafkabus"
	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/runtimecfg"
	"github.com/iamshashank/kbatch-go/worker"
)

// TestCrossLanguageMixedRubyAndGoBatch spawns a real Ruby process (using kbatch-ruby) against
// the live Go Control Plane, Go Worker, and Redis state machines:
//  1. Ruby creates a Batch (on_success -> Go callback "go.mixed_done") and pushes 1 Ruby job + 1 Go job.
//  2. Go Control Feeder ingests both jobs into Redis bounded ready queues.
//  3. Ruby Worker::Engine executes the Ruby leg; Go Worker executes the Go leg.
//  4. Mixed batch converges to "success" and fires the Go callback job!
func TestCrossLanguageMixedRubyAndGoBatch(t *testing.T) {
	rubyRepo := filepath.Clean(filepath.Join("..", "kbatch-ruby"))
	if _, err := os.Stat(filepath.Join(rubyRepo, "lib", "kbatch.rb")); err != nil {
		t.Skipf("kbatch-ruby sibling repo not present at %s", rubyRepo)
	}

	ts := newTestStack(t, 5000)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var goJobRan atomic.Int64
	var goCallbackRan atomic.Int64

	mux := kbatch.NewMux()
	kbatch.Register(mux, "go.compute_leg", func(ctx context.Context, job *worker.Job[map[string]interface{}]) error {
		goJobRan.Add(1)
		return nil
	})
	kbatch.Register(mux, "go.mixed_done", func(ctx context.Context, job *worker.Job[map[string]interface{}]) error {
		goCallbackRan.Add(1)
		return nil
	})
	_ = runtimecfg.RegisterHandlers(ctx, ts.rdb, mux.Specs())
	_ = ts.watcher.Refresh(ctx)

	// Step 1: Run Ruby script to create a mixed batch, capture produced Kafka messages, and seal the batch in Redis!
	rubyProducerScript := `
require "bundler/setup"
require_relative "lib/kbatch"

KBatch.configure do |c|
  c.redis_url = ENV.fetch("TEST_REDIS_URL")
end

module Orders
  class RubySyncWorker
    include KBatch::Worker
    kbatch_options queue: :default, retries: 3
    def perform(args); end
  end
end

captured = []
fake_prod = Object.new
fake_prod.define_singleton_method(:produce_many_sync) { |msgs| captured.concat(msgs) }

client = KBatch::Client.new(config: KBatch.config, producer: fake_prod)
client.watcher.refresh!

batch = KBatch::Batch.create(
  description: "Ruby+Go Mixed Batch",
  on_success: { job_type: "go.mixed_done", args: { source: "ruby" } },
  client: client
)
batch.jobs do
  batch.push("Orders::RubySyncWorker", { order_id: 101 })
  batch.push("go.compute_leg", { order_id: 101 })
end

puts Oj.dump({ batch_id: batch.id, messages: captured }, mode: :compat)
`
	cmdProd := exec.CommandContext(ctx, "bundle", "exec", "ruby", "-e", rubyProducerScript)
	cmdProd.Dir = rubyRepo
	cmdProd.Env = append(os.Environ(), "TEST_REDIS_URL=redis://"+ts.mr.Addr()+"/0")
	outBytes, err := cmdProd.CombinedOutput()
	if err != nil {
		t.Fatalf("ruby producer failed: %v\noutput:\n%s", err, string(outBytes))
	}

	var prodOut struct {
		BatchID  string `json:"batch_id"`
		Messages []struct {
			Topic   string `json:"topic"`
			Key     string `json:"key"`
			Payload string `json:"payload"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(outBytes, &prodOut); err != nil {
		t.Fatalf("parse ruby producer output: %v\nraw: %s", err, string(outBytes))
	}
	if len(prodOut.Messages) != 2 {
		t.Fatalf("expected 2 produced messages from Ruby batch, got %d", len(prodOut.Messages))
	}

	// Publish Ruby's produced messages into our test Kafka bus and run Go Control Feeder!
	var kRecs []*kafkabus.Record
	for _, m := range prodOut.Messages {
		kRecs = append(kRecs, &kafkabus.Record{
			Topic:     m.Topic,
			Key:       []byte(m.Key),
			Value:     []byte(m.Payload),
			Partition: -1,
		})
	}
	_, _ = ts.mb.ProduceBatch(ctx, kRecs)
	ts.stepControl(ctx, t)

	// Step 2: Start Go Worker (executes "go.compute_leg" & "go.mixed_done")!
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

	// Step 3: Run Ruby Worker::Engine#process_sync_once! to execute "Orders::RubySyncWorker"!
	rubyWorkerScript := `
require "bundler/setup"
require_relative "lib/kbatch"

KBatch.configure do |c|
  c.redis_url = ENV.fetch("TEST_REDIS_URL")
  c.concurrency = 2
end

module Orders
  class RubySyncWorker
    include KBatch::Worker
    kbatch_options queue: :default, retries: 3

    def perform(args)
      raise "unexpected order_id" unless args["order_id"] == 101
    end
  end
end

engine = KBatch::Worker::Engine.new(config: KBatch.config)
n = engine.process_sync_once!
raise "expected 1 ruby job processed, got #{n}" unless n == 1
`
	cmdWork := exec.CommandContext(ctx, "bundle", "exec", "ruby", "-e", rubyWorkerScript)
	cmdWork.Dir = rubyRepo
	cmdWork.Env = append(os.Environ(), "TEST_REDIS_URL=redis://"+ts.mr.Addr()+"/0")
	if wOut, wErr := cmdWork.CombinedOutput(); wErr != nil {
		t.Fatalf("ruby worker failed: %v\noutput:\n%s", wErr, string(wOut))
	}

	// Step 4: Let Go Control Plane flush callback outbox & feed "go.mixed_done" to Go Worker!
	deadline := time.Now().Add(3 * time.Second)
	for goCallbackRan.Load() < 1 && time.Now().Before(deadline) {
		ts.stepControl(ctx, t)
		time.Sleep(15 * time.Millisecond)
	}

	if goJobRan.Load() != 1 || goCallbackRan.Load() != 1 {
		t.Fatalf("expected Go leg=1 and Go callback=1, got leg=%d callback=%d", goJobRan.Load(), goCallbackRan.Load())
	}

	st, err := ts.client.GetBatch(ctx, prodOut.BatchID)
	if err != nil {
		t.Fatalf("get batch: %v", err)
	}
	if st.Status != "success" || st.CompletedCount != 2 || st.TotalJobs != 2 {
		t.Fatalf("expected mixed batch success 2/2, got %+v", st)
	}

	cancel()
	wg.Wait()
}

// TestCrossRuntimeOwnerTokenAndTierRoutingParity verifies byte-for-byte parity between Go and Ruby
// for compact int64 UniqOwnerToken, FormatUniqAckArg, and cascading delay tier routing.
func TestCrossRuntimeOwnerTokenAndTierRoutingParity(t *testing.T) {
	rubyRepo := filepath.Clean(filepath.Join("..", "kbatch-ruby"))
	if _, err := os.Stat(filepath.Join(rubyRepo, "lib", "kbatch.rb")); err != nil {
		t.Skipf("kbatch-ruby sibling repo not present at %s", rubyRepo)
	}

	script := `
require "bundler/setup"
require_relative "lib/kbatch"

ids = ["job-alpha-1", "00000000-0000-4000-8000-ffffffffffff", "ruby:high-bit:999999"]
tokens = ids.to_h { |id| [id, KBatch::Uniq.owner_token(id)] }

now_ms = 1_700_000_000_000
cases = [
  { "q" => "default", "att" => 0, "run_at" => now_ms + 45_000 },
  { "q" => "default", "att" => 0, "run_at" => now_ms + 600_000 },
  { "q" => "default", "att" => 0, "run_at" => now_ms + 100_000_000 },
  { "q" => "default", "att" => 2, "run_at" => now_ms + 20_000 },
  { "q" => "default", "att" => 2, "run_at" => now_ms + 1_200_000 }
]
routes = cases.map do |env|
  t = KBatch::Keys.route_delayed_topic(env, now_ms)
  { "topic" => t, "hop_at" => env["hop_at"].to_i }
end

puts Oj.dump({ "tokens" => tokens, "routes" => routes }, mode: :compat)
`
	cmd := exec.Command("bundle", "exec", "ruby", "-e", script)
	cmd.Dir = rubyRepo
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("ruby parity script failed: %v\n%s", err, string(out))
	}

	var parsed struct {
		Tokens map[string]string `json:"tokens"`
		Routes []struct {
			Topic string `json:"topic"`
			HopAt int64  `json:"hop_at"`
		} `json:"routes"`
	}
	if err := json.Unmarshal(out, &parsed); err != nil {
		t.Fatalf("unmarshal ruby output: %v (%s)", err, string(out))
	}

	for id, rubyTok := range parsed.Tokens {
		goTok := protocol.UniqOwnerToken(id)
		if goTok != rubyTok {
			t.Fatalf("owner_token mismatch for %q: go=%q ruby=%q", id, goTok, rubyTok)
		}
	}

	const nowMS int64 = 1_700_000_000_000
	deltas := []struct {
		att int
		rem int64
	}{
		{0, 45_000},
		{0, 600_000},
		{0, 100_000_000},
		{2, 20_000},
		{2, 1_200_000},
	}
	for i, d := range deltas {
		env := &protocol.Envelope{Queue: "default", Attempt: d.att, RunAtMS: nowMS + d.rem}
		goTopic := protocol.RouteDelayedTopic(env, nowMS)
		if goTopic != parsed.Routes[i].Topic || env.HopAtMS != parsed.Routes[i].HopAt {
			t.Fatalf("case %d route mismatch: go=(%s, %d) ruby=(%s, %d)",
				i, goTopic, env.HopAtMS, parsed.Routes[i].Topic, parsed.Routes[i].HopAt)
		}
	}
}

// TestCrossRuntimeBidirectionalBatchesMixedCallbacksAndExactCounting verifies zero job loss,
// exact batch counting, and mixed-runtime callbacks in BOTH directions:
//   - Ruby-created batches (success + failure) with Go+Ruby jobs and Go on_complete / Ruby on_success / Go on_death
//   - Go-created batches (success + failure) with Go+Ruby jobs and Ruby on_complete / Go on_success / Ruby on_death
//   - Exact kb:b:counts, kb:stats:total (rolled-up ack_batch counters), and zero leaked leases.
func TestCrossRuntimeBidirectionalBatchesMixedCallbacksAndExactCounting(t *testing.T) {
	rubyRepo := filepath.Clean(filepath.Join("..", "kbatch-ruby"))
	if _, err := os.Stat(filepath.Join(rubyRepo, "lib", "kbatch.rb")); err != nil {
		t.Skipf("kbatch-ruby sibling repo not present at %s", rubyRepo)
	}

	ts := newTestStack(t, 5000)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Track every Go leg and Go callback invocation in Redis + atomics so nothing can be double-counted or lost.
	var (
		goLegsOK   atomic.Int64
		goLegsFail atomic.Int64
		cbMu       sync.Mutex
		goCBs      = map[string]int{} // "<bid>:<event>:<handler>" -> count
	)
	recordGoCB := func(handler string, args map[string]interface{}) {
		bid, _ := args["batch_id"].(string)
		ev, _ := args["event"].(string)
		cbMu.Lock()
		goCBs[bid+":"+ev+":"+handler]++
		cbMu.Unlock()
	}

	mux := kbatch.NewMux()
	kbatch.Register(mux, "go.leg", func(ctx context.Context, job *worker.Job[map[string]interface{}]) error {
		if fail, _ := job.Args["fail"].(bool); fail {
			goLegsFail.Add(1)
			return kbatch.Permanent(os.ErrInvalid)
		}
		goLegsOK.Add(1)
		return nil
	})
	kbatch.Register(mux, "go.cb.complete", func(ctx context.Context, job *worker.Job[map[string]interface{}]) error {
		recordGoCB("go.cb.complete", job.Args)
		return nil
	})
	kbatch.Register(mux, "go.cb.success", func(ctx context.Context, job *worker.Job[map[string]interface{}]) error {
		recordGoCB("go.cb.success", job.Args)
		return nil
	})
	kbatch.Register(mux, "go.cb.death", func(ctx context.Context, job *worker.Job[map[string]interface{}]) error {
		recordGoCB("go.cb.death", job.Args)
		return nil
	})
	_ = runtimecfg.RegisterHandlers(ctx, ts.rdb, mux.Specs())
	_ = ts.watcher.Refresh(ctx)

	// 1. Ruby creates Batch A (20 mixed jobs: 10 Go + 10 Ruby, pure success; on_complete=Go, on_success=Ruby, on_death=Go)
	//    and Batch B (12 mixed jobs: 5 Go ok + 1 Go perm-fail + 5 Ruby ok + 1 Ruby perm-fail; same mixed callbacks).
	rubyProducerScript := `
require "bundler/setup"
require_relative "lib/kbatch"

KBatch.configure do |c|
  c.redis_url = ENV.fetch("TEST_REDIS_URL")
end

module CrossWorkers
  class RubyLegWorker
    include KBatch::Worker
    kbatch_options queue: :default, retries: 2
    def perform(args); end
  end
  class RubySuccessCB
    include KBatch::Worker
    kbatch_options queue: :default, retries: 2
    def perform(args); end
  end
  class RubyCompleteCB
    include KBatch::Worker
    kbatch_options queue: :default, retries: 2
    def perform(args); end
  end
  class RubyDeathCB
    include KBatch::Worker
    kbatch_options queue: :default, retries: 2
    def perform(args); end
  end
end

captured = []
fake_prod = Object.new
fake_prod.define_singleton_method(:produce_many_sync) { |msgs| captured.concat(msgs) }

client = KBatch::Client.new(config: KBatch.config, producer: fake_prod)
KBatch::Worker.publish_specs_to_redis!(client.redis_pool)
client.watcher.refresh!

batch_a = KBatch::Batch.create(
  description: "Ruby-created mixed success",
  on_complete: { job_type: "go.cb.complete", args: { origin: "ruby_a" } },
  on_success:  { job_type: "CrossWorkers::RubySuccessCB", args: { origin: "ruby_a" } },
  on_death:    { job_type: "go.cb.death", args: { origin: "ruby_a" } },
  client: client
)
batch_a.jobs do
  items = []
  10.times { |i| items << { job_type: "CrossWorkers::RubyLegWorker", args: { seq: i, fail: false } } }
  10.times { |i| items << { job_type: "go.leg", args: { seq: i, fail: false } } }
  batch_a.push_many(items)
end

batch_b = KBatch::Batch.create(
  description: "Ruby-created mixed with failures",
  on_complete: { job_type: "go.cb.complete", args: { origin: "ruby_b" } },
  on_success:  { job_type: "CrossWorkers::RubySuccessCB", args: { origin: "ruby_b" } },
  on_death:    { job_type: "go.cb.death", args: { origin: "ruby_b" } },
  client: client
)
batch_b.jobs do
  items = []
  5.times { |i| items << { job_type: "CrossWorkers::RubyLegWorker", args: { seq: i, fail: false } } }
  items << { job_type: "CrossWorkers::RubyLegWorker", args: { seq: 99, fail: true } }
  5.times { |i| items << { job_type: "go.leg", args: { seq: i, fail: false } } }
  items << { job_type: "go.leg", args: { seq: 99, fail: true } }
  batch_b.push_many(items)
end

puts Oj.dump({ batch_a: batch_a.id, batch_b: batch_b.id, messages: captured }, mode: :compat)
`
	cmdProd := exec.CommandContext(ctx, "bundle", "exec", "ruby", "-e", rubyProducerScript)
	cmdProd.Dir = rubyRepo
	cmdProd.Env = append(os.Environ(), "TEST_REDIS_URL=redis://"+ts.mr.Addr()+"/0")
	outBytes, err := cmdProd.CombinedOutput()
	if err != nil {
		t.Fatalf("ruby producer failed: %v\noutput:\n%s", err, string(outBytes))
	}

	var prodOut struct {
		BatchA   string `json:"batch_a"`
		BatchB   string `json:"batch_b"`
		Messages []struct {
			Topic   string `json:"topic"`
			Key     string `json:"key"`
			Payload string `json:"payload"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(outBytes, &prodOut); err != nil {
		t.Fatalf("parse ruby producer output: %v\nraw: %s", err, string(outBytes))
	}
	if len(prodOut.Messages) != 32 {
		t.Fatalf("expected 32 produced messages from Ruby batches A+B, got %d", len(prodOut.Messages))
	}
	var kRecs []*kafkabus.Record
	for _, m := range prodOut.Messages {
		kRecs = append(kRecs, &kafkabus.Record{Topic: m.Topic, Key: []byte(m.Key), Value: []byte(m.Payload), Partition: -1})
	}
	if _, err := ts.mb.ProduceBatch(ctx, kRecs); err != nil {
		t.Fatalf("produce ruby messages: %v", err)
	}

	// Refresh watcher so Go knows Ruby's published handler specs too.
	_ = ts.watcher.Refresh(ctx)

	// 2. Vice versa: Go creates Batch C (20 mixed jobs: 10 Go + 10 Ruby, pure success;
	//    OnComplete=Ruby, OnSuccess=Go, OnDeath=Ruby) and Batch D (12 mixed jobs: 5+1 Go, 5+1 Ruby; same callbacks).
	batchC, err := ts.client.CreateBatch(ctx, kbatch.BatchOptions{
		Description: "Go-created mixed success",
		OnComplete:  &kbatch.CallbackSpec{JobType: "CrossWorkers::RubyCompleteCB", Args: map[string]interface{}{"origin": "go_c"}},
		OnSuccess:   &kbatch.CallbackSpec{JobType: "go.cb.success", Args: map[string]interface{}{"origin": "go_c"}},
		OnDeath:     &kbatch.CallbackSpec{JobType: "CrossWorkers::RubyDeathCB", Args: map[string]interface{}{"origin": "go_c"}},
	})
	if err != nil {
		t.Fatalf("create batch C: %v", err)
	}
	inputsC := make([]kbatch.JobInput, 0, 20)
	for i := 0; i < 10; i++ {
		inputsC = append(inputsC, kbatch.JobInput{JobType: "go.leg", Args: map[string]interface{}{"seq": i, "fail": false}})
		inputsC = append(inputsC, kbatch.JobInput{JobType: "CrossWorkers::RubyLegWorker", Args: map[string]interface{}{"seq": i, "fail": false}})
	}
	if _, err := batchC.PushMany(ctx, inputsC); err != nil {
		t.Fatalf("push batch C: %v", err)
	}
	if _, err := batchC.Seal(ctx); err != nil {
		t.Fatalf("seal batch C: %v", err)
	}

	batchD, err := ts.client.CreateBatch(ctx, kbatch.BatchOptions{
		Description: "Go-created mixed with failures",
		OnComplete:  &kbatch.CallbackSpec{JobType: "CrossWorkers::RubyCompleteCB", Args: map[string]interface{}{"origin": "go_d"}},
		OnSuccess:   &kbatch.CallbackSpec{JobType: "go.cb.success", Args: map[string]interface{}{"origin": "go_d"}},
		OnDeath:     &kbatch.CallbackSpec{JobType: "CrossWorkers::RubyDeathCB", Args: map[string]interface{}{"origin": "go_d"}},
	})
	if err != nil {
		t.Fatalf("create batch D: %v", err)
	}
	inputsD := make([]kbatch.JobInput, 0, 12)
	for i := 0; i < 5; i++ {
		inputsD = append(inputsD, kbatch.JobInput{JobType: "go.leg", Args: map[string]interface{}{"seq": i, "fail": false}})
		inputsD = append(inputsD, kbatch.JobInput{JobType: "CrossWorkers::RubyLegWorker", Args: map[string]interface{}{"seq": i, "fail": false}})
	}
	inputsD = append(inputsD,
		kbatch.JobInput{JobType: "go.leg", Args: map[string]interface{}{"seq": 99, "fail": true}},
		kbatch.JobInput{JobType: "CrossWorkers::RubyLegWorker", Args: map[string]interface{}{"seq": 99, "fail": true}},
	)
	if _, err := batchD.PushMany(ctx, inputsD); err != nil {
		t.Fatalf("push batch D: %v", err)
	}
	if _, err := batchD.Seal(ctx); err != nil {
		t.Fatalf("seal batch D: %v", err)
	}

	// 3. Start Go Worker AND a long-lived Ruby Worker process concurrently while Go Control Plane pumps outboxes!
	eng := kbatch.NewWorker(ts.rdb, mux, kbatch.WorkerConfig{
		Concurrency:      8,
		PollIdleBackoff:  5 * time.Millisecond,
		AckFlushInterval: 5 * time.Millisecond,
		Telemetry:        ts.rec,
		Watcher:          ts.watcher,
	})
	var goWG sync.WaitGroup
	goWG.Add(1)
	go func() { defer goWG.Done(); _ = eng.Run(ctx) }()

	// Ruby worker processes legs + Ruby callbacks until Redis key "test:ruby:stop" is set.
	rubyWorkerScript := `
require "bundler/setup"
require_relative "lib/kbatch"

KBatch.configure do |c|
  c.redis_url = ENV.fetch("TEST_REDIS_URL")
  c.concurrency = 4
end

$r = Redis.new(url: KBatch.config.redis_url)

module CrossWorkers
  class RubyLegWorker
    include KBatch::Worker
    kbatch_options queue: :default, retries: 2
    def perform(args)
      if args["fail"]
        $r.incr("test:ruby:legs_fail")
        raise KBatch::PermanentError, "intentional ruby permanent failure"
      end
      $r.incr("test:ruby:legs_ok")
    end
  end

  class RubySuccessCB
    include KBatch::Worker
    kbatch_options queue: :default, retries: 2
    def perform(args)
      $r.hincrby("test:ruby:cbs", "#{args["batch_id"]}:#{args["event"]}:RubySuccessCB", 1)
    end
  end

  class RubyCompleteCB
    include KBatch::Worker
    kbatch_options queue: :default, retries: 2
    def perform(args)
      $r.hincrby("test:ruby:cbs", "#{args["batch_id"]}:#{args["event"]}:RubyCompleteCB", 1)
    end
  end

  class RubyDeathCB
    include KBatch::Worker
    kbatch_options queue: :default, retries: 2
    def perform(args)
      $r.hincrby("test:ruby:cbs", "#{args["batch_id"]}:#{args["event"]}:RubyDeathCB", 1)
    end
  end
end

engine = KBatch::Worker::Engine.new(config: KBatch.config)
deadline = Time.now + 15
while Time.now < deadline
  n = engine.process_sync_once!
  break if n == 0 && $r.get("test:ruby:stop") == "1"
  sleep(0.01) if n == 0
end
`
	rubyDone := make(chan error, 1)
	var rubyOut []byte
	go func() {
		cmdWork := exec.CommandContext(ctx, "bundle", "exec", "ruby", "-e", rubyWorkerScript)
		cmdWork.Dir = rubyRepo
		cmdWork.Env = append(os.Environ(), "TEST_REDIS_URL=redis://"+ts.mr.Addr()+"/0")
		var rerr error
		rubyOut, rerr = cmdWork.CombinedOutput()
		rubyDone <- rerr
	}()

	// Pump Go Control Plane until all 4 batches reach terminal state AND all 8 expected callbacks have executed!
	// Expected callbacks:
	//   Batch A: go.cb.complete (Go), RubySuccessCB (Ruby)             -> 2
	//   Batch B: go.cb.death (Go), go.cb.complete (Go)                 -> 2
	//   Batch C: RubyCompleteCB (Ruby), go.cb.success (Go)             -> 2
	//   Batch D: RubyDeathCB (Ruby), RubyCompleteCB (Ruby)             -> 2
	// Total callbacks = 4 Go + 4 Ruby = 8.
	countGoCBs := func() int {
		cbMu.Lock()
		defer cbMu.Unlock()
		tot := 0
		for _, n := range goCBs {
			tot += n
		}
		return tot
	}
	countRubyCBs := func() int {
		m, _ := ts.rdb.HGetAll(ctx, "test:ruby:cbs").Result()
		tot := 0
		for _, v := range m {
			var n int
			_ = json.Unmarshal([]byte(v), &n)
			tot += n
		}
		return tot
	}

	deadline := time.Now().Add(12 * time.Second)
	for time.Now().Before(deadline) {
		ts.stepControl(ctx, t)
		if countGoCBs() >= 4 && countRubyCBs() >= 4 {
			// Run one more tick so any stray outbox/callback would surface if buggy.
			ts.stepControl(ctx, t)
			time.Sleep(50 * time.Millisecond)
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	_ = ts.rdb.Set(ctx, "test:ruby:stop", "1", time.Minute).Err()
	if rerr := <-rubyDone; rerr != nil {
		t.Fatalf("ruby worker failed: %v\noutput:\n%s", rerr, string(rubyOut))
	}
	cancel()
	goWG.Wait()

	// 4. Assert exact leg execution counts (zero loss, zero duplicate execution)
	rubyLegsOK, _ := ts.rdb.Get(context.Background(), "test:ruby:legs_ok").Int64()
	rubyLegsFail, _ := ts.rdb.Get(context.Background(), "test:ruby:legs_fail").Int64()
	if goLegsOK.Load() != 30 || goLegsFail.Load() != 2 {
		t.Fatalf("Go legs mismatch: want ok=30 fail=2, got ok=%d fail=%d", goLegsOK.Load(), goLegsFail.Load())
	}
	if rubyLegsOK != 30 || rubyLegsFail != 2 {
		t.Fatalf("Ruby legs mismatch: want ok=30 fail=2, got ok=%d fail=%d", rubyLegsOK, rubyLegsFail)
	}

	// 5. Assert exact batch statuses & counters for all 4 batches
	checkBatch := func(label, bid, wantStatus string, wantTotal, wantTouched, wantOK, wantFail int64, expectCompacted bool) {
		t.Helper()
		st, err := ts.client.GetBatch(context.Background(), bid)
		if err != nil {
			t.Fatalf("%s GetBatch(%s): %v", label, bid, err)
		}
		if st.Status != wantStatus || st.TotalJobs != wantTotal || st.TouchedCount != wantTouched ||
			st.CompletedCount != wantOK || st.FailedCount != wantFail {
			t.Fatalf("%s (%s) mismatch: got %+v, want status=%s total=%d touched=%d ok=%d fail=%d",
				label, bid, st, wantStatus, wantTotal, wantTouched, wantOK, wantFail)
		}
		tbExists, _ := ts.rdb.Exists(context.Background(), protocol.BatchTouchBitKey(bid)).Result()
		if expectCompacted && tbExists != 0 {
			t.Fatalf("%s expected bitmaps compacted on success, but touchbit still exists", label)
		}
		if !expectCompacted && tbExists != 1 {
			t.Fatalf("%s expected bitmaps retained on complete (for DLT replay), but touchbit missing", label)
		}
	}
	checkBatch("BatchA (Ruby->Success)", prodOut.BatchA, "success", 20, 20, 20, 0, true)
	checkBatch("BatchB (Ruby->Complete+Fail)", prodOut.BatchB, "complete", 12, 12, 10, 2, false)
	checkBatch("BatchC (Go->Success)", batchC.ID(), "success", 20, 20, 20, 0, true)
	checkBatch("BatchD (Go->Complete+Fail)", batchD.ID(), "complete", 12, 12, 10, 2, false)

	// 6. Assert exact mixed-runtime callbacks (every expected callback fired ONCE, zero unexpected callbacks!)
	rubyCBs, _ := ts.rdb.HGetAll(context.Background(), "test:ruby:cbs").Result()
	wantGoCBs := map[string]int{
		prodOut.BatchA + ":complete:go.cb.complete": 1,
		prodOut.BatchB + ":complete:go.cb.complete": 1,
		prodOut.BatchB + ":death:go.cb.death":       1,
		batchC.ID() + ":success:go.cb.success":      1,
	}
	if len(goCBs) != len(wantGoCBs) {
		t.Fatalf("Go callbacks mismatch:\n got: %v\nwant: %v", goCBs, wantGoCBs)
	}
	for k, want := range wantGoCBs {
		if goCBs[k] != want {
			t.Fatalf("Go callback %q = %d, want %d (all=%v)", k, goCBs[k], want, goCBs)
		}
	}
	wantRubyCBs := map[string]string{
		prodOut.BatchA + ":success:RubySuccessCB": "1",
		batchC.ID() + ":complete:RubyCompleteCB":  "1",
		batchD.ID() + ":complete:RubyCompleteCB":  "1",
		batchD.ID() + ":death:RubyDeathCB":        "1",
	}
	if len(rubyCBs) != len(wantRubyCBs) {
		t.Fatalf("Ruby callbacks mismatch:\n got: %v\nwant: %v", rubyCBs, wantRubyCBs)
	}
	for k := range wantRubyCBs {
		if rubyCBs[k] != "1" {
			t.Fatalf("Ruby callback %q = %q, want \"1\" (all=%v)", k, rubyCBs[k], rubyCBs)
		}
	}

	// 7. Assert global rolled-up counters (ack_batch.lua batch-local rollup) + kb:b:counts + zero leaked leases!
	// Total jobs executed: 64 batch legs (60 ok + 4 dlt) + 8 callbacks (8 ok) = 68 ok, 4 dlt.
	statsOK, _ := ts.rdb.HGet(context.Background(), protocol.KeyStatsTotal, "ok").Int64()
	statsDLT, _ := ts.rdb.HGet(context.Background(), protocol.KeyStatsTotal, "dlt").Int64()
	if statsOK != 68 || statsDLT != 4 {
		t.Fatalf("kb:stats:total mismatch: want ok=68 dlt=4, got ok=%d dlt=%d", statsOK, statsDLT)
	}
	bRun, _ := ts.rdb.HGet(context.Background(), protocol.KeyBatchCounts, "running").Int64()
	bSucc, _ := ts.rdb.HGet(context.Background(), protocol.KeyBatchCounts, "success").Int64()
	bComp, _ := ts.rdb.HGet(context.Background(), protocol.KeyBatchCounts, "complete").Int64()
	if bRun != 0 || bSucc != 2 || bComp != 2 {
		t.Fatalf("kb:b:counts mismatch: want running=0 success=2 complete=2, got running=%d success=%d complete=%d", bRun, bSucc, bComp)
	}
	if leasesRem, _ := ts.rdb.ZCard(context.Background(), protocol.KeyLeasesZSet).Result(); leasesRem != 0 {
		t.Fatalf("expected 0 remaining leases, got %d", leasesRem)
	}
}

