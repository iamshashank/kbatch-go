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

	"github.com/y-shashank/kbatch-go"
	"github.com/y-shashank/kbatch-go/kafkabus"
	"github.com/y-shashank/kbatch-go/protocol"
	"github.com/y-shashank/kbatch-go/runtimecfg"
	"github.com/y-shashank/kbatch-go/worker"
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

