//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/iamshashank/kbatch-go/client"
	"github.com/iamshashank/kbatch-go/protocol"
)

// rubyApp is loaded by Ruby producers, workers and the Web UI. Handlers record into the same
// it:* keys as the Go itworker so one audit covers both runtimes.
const rubyApp = `
require "redis"

module It
  R = Redis.new(url: ENV.fetch("KBATCH_REDIS_URL"))

  def self.ran!(jid)
    R.hsetnx("it:ran_at", jid, (Time.now.to_f * 1000).to_i)
    R.hincrby("it:runs", jid, 1)
  end

  class RubyOk
    include KBatch::Worker
    kbatch_options queue: :default, retries: 5

    def perform(args)
      It.ran!(job_id)
      sleep(args["sleep_ms"].to_i / 1000.0) if args["sleep_ms"]
      It::R.sadd("it:ok", job_id)
    end
  end

  class RubyFlaky
    include KBatch::Worker
    kbatch_options queue: :default, retries: 5

    def perform(_args)
      It.ran!(job_id)
      raise KBatch::RetryAfterError.new("flaky first attempt", delay_sec: 0.3) if attempt.to_i.zero?
      It::R.sadd("it:ok", job_id)
    end
  end

  class RubyPerm
    include KBatch::Worker
    kbatch_options queue: :default, retries: 5

    def perform(_args)
      It.ran!(job_id)
      raise KBatch::PermanentError, "always broken"
    end
  end

  class RubyFixable
    include KBatch::Worker
    kbatch_options queue: :default, retries: 1

    def perform(_args)
      It.ran!(job_id)
      raise KBatch::PermanentError, "broken until it:broken is cleared" if It::R.exists?("it:broken")
      It::R.sadd("it:ok", job_id)
    end
  end
end
`

const rubyProducer = `
require "kbatch"
require "json"
load ENV.fetch("IT_APP")

c = KBatch.client
ids = ->(results) { results.map { |r| raise "not delivered: #{r.inspect}" unless KBatch::Client.delivered?(r); r[:job_id] } }

ok = []
go_ok = []
ok += ids.(c.enqueue_many(240.times.map { |i| { job_type: "It::RubyOk", args: { "i" => i, "sleep_ms" => 15 }, priority: [1, 5, 9][i % 3] } }))
ok += ids.(c.enqueue_many(120.times.map { |i| { job_type: "It::RubyOk", args: { "i" => i }, fairness: "time", tenant_id: "t#{i % 4}" } }))
ok += ids.(c.enqueue_many(40.times.map { |i| { job_type: "It::RubyFlaky", args: { "i" => i } } }))
ok += 20.times.map { |i| r = c.enqueue_in(1.5, "It::RubyOk", { "i" => i }); ids.([r]).first }
go_ok += ids.(c.enqueue_many(80.times.map { |i| { job_type: "it.ok", args: { "i" => i } } }))
dlt = ids.(c.enqueue_many(10.times.map { |i| { job_type: "It::RubyPerm", args: { "i" => i } } }))
fixable = ids.(c.enqueue_many(5.times.map { |i| { job_type: "It::RubyFixable", args: { "i" => i } } }))

batch = KBatch::Batch.create(
  description: "ruby+go mixed",
  on_success: { job_type: "it.callback" },
  on_complete: { job_type: "it.callback" }
)
batch.jobs do
  ok += ids.(batch.push_many(60.times.map { |i| { job_type: "It::RubyOk", args: { "b" => i } } }))
  go_ok += ids.(batch.push_many(60.times.map { |i| { job_type: "it.ok", args: { "b" => i } } }))
end
c.close

puts JSON.dump({ ok: ok, go_ok: go_ok, dlt: dlt, fixable: fixable, batch_id: batch.id })
`

const rubyWeb = `
require "kbatch"
require "rackup"
require "webrick"
load ENV.fetch("IT_APP")
Rackup::Handler::WEBrick.run(
  KBatch::Web,
  Host: "127.0.0.1",
  Port: Integer(ENV.fetch("IT_WEB_PORT")),
  AccessLog: [],
  Logger: WEBrick::Log.new($stderr, WEBrick::Log::WARN)
)
`

type rubyRuntime struct {
	repo, ruby, app string
	baseEnv         []string
}

func newRubyRuntime(e *Env) *rubyRuntime {
	e.t.Helper()
	repo, _ := filepath.Abs(filepath.Join("..", "..", "kbatch-ruby"))
	if _, err := os.Stat(filepath.Join(repo, "lib", "kbatch.rb")); err != nil {
		e.t.Skipf("kbatch-ruby not found at %s", repo)
	}
	ruby, err := exec.LookPath("ruby")
	if err != nil {
		e.t.Skip("ruby not on PATH")
	}
	app := filepath.Join(e.s.tmp, "itapp-"+uuid.NewString()[:6]+".rb")
	if err := os.WriteFile(app, []byte(rubyApp), 0o644); err != nil {
		e.t.Fatal(err)
	}
	return &rubyRuntime{
		repo: repo, ruby: ruby, app: app,
		baseEnv: []string{
			"KBATCH_BROKERS=" + strings.Join(e.s.Brokers, ","),
			"KBATCH_REDIS_URL=" + e.s.RedisURL,
			"IT_APP=" + app,
			// Plain `ruby -Ilib` against installed gems; never inherit a foreign bundle.
			"BUNDLE_GEMFILE=", "BUNDLE_PATH=", "RUBYOPT=",
		},
	}
}

func (r *rubyRuntime) args(rest ...string) []string {
	return append([]string{"-I", filepath.Join(r.repo, "lib")}, rest...)
}

// runScript executes a Ruby script to completion and returns its last stdout line.
func (r *rubyRuntime) runScript(t *testing.T, script string, env ...string) string {
	t.Helper()
	cmd := exec.Command(r.ruby, r.args("-e", script)...)
	cmd.Env = append(append(os.Environ(), r.baseEnv...), env...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("ruby script failed: %v\nstderr:\n%s\nstdout:\n%s", err, stderr.String(), stdout.String())
	}
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	return lines[len(lines)-1]
}

func (e *Env) startRuby(r *rubyRuntime, name string, env []string, args ...string) *Proc {
	e.t.Helper()
	logPath := filepath.Join(e.s.tmp, strings.ReplaceAll(fmt.Sprintf("%s-%s-%s.log", e.t.Name(), name, uuid.NewString()[:4]), "/", "_"))
	p, err := startProc(logPath, append(append([]string{}, r.baseEnv...), env...), r.ruby, r.args(args...)...)
	if err != nil {
		e.t.Fatalf("start %s: %v", name, err)
	}
	p.Name = name
	e.mu.Lock()
	e.procs = append(e.procs, p)
	e.mu.Unlock()
	return p
}

func (e *Env) StartRubyWorker(r *rubyRuntime, id string, concurrency int, leaseSec int) *Proc {
	return e.startRuby(r, "ruby-"+id, []string{
		"KBATCH_SERVICE_NAME=ruby-" + id,
		fmt.Sprintf("KBATCH_LEASE_TTL_SEC=%d", leaseSec),
	}, filepath.Join(r.repo, "exe", "kbatch"), "-w", "1", "-c", fmt.Sprint(concurrency), "-r", r.app)
}

type webClient struct {
	t    *testing.T
	base string
}

func (w webClient) do(method, path string, body interface{}, csrf bool) (int, map[string]interface{}) {
	w.t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, w.base+path, rd)
	req.Header.Set("Content-Type", "application/json")
	if csrf {
		req.Header.Set("X-KBatch-Request", "1")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		w.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	out := map[string]interface{}{}
	_ = json.Unmarshal(raw, &out)
	if len(out) == 0 {
		out["_raw"] = string(raw)
	}
	return resp.StatusCode, out
}

// TestRubyRuntimeAndWebUI drives the real Ruby gem against the real stack: WaterDrop produces
// Ruby and Go jobs (plain, prioritized, fair, delayed, retried, permanent, mixed batch), the Ruby
// worker binary executes them alongside a Go worker while one Ruby worker is SIGKILLed and
// another SIGTERMed, and the Ruby Web UI is exercised over HTTP (dashboard, CSRF, tenant config
// propagation to the Go control plane, DLT listing and replay).
func TestRubyRuntimeAndWebUI(t *testing.T) {
	e := NewEnv(t)
	rb := newRubyRuntime(e)
	ctx := context.Background()

	e.StartControl("rb-control", ControlOpts{})
	e.StartWorker("rb-go", 8, 4*time.Second)
	r1 := e.StartRubyWorker(rb, "r1", 8, 4)
	e.WaitWorkersLive(2)

	port := freePort()
	e.startRuby(rb, "web", []string{fmt.Sprintf("IT_WEB_PORT=%d", port)}, "-e", rubyWeb)
	web := webClient{t: t, base: fmt.Sprintf("http://127.0.0.1:%d", port)}
	if err := waitFor(30*time.Second, func() error {
		resp, err := http.Get(web.base + "/")
		if err != nil {
			return err
		}
		resp.Body.Close()
		if resp.StatusCode != 200 {
			return fmt.Errorf("GET / = %d", resp.StatusCode)
		}
		return nil
	}); err != nil {
		t.Fatalf("web ui did not come up: %v", err)
	}

	if err := e.Redis.Set(ctx, "it:broken", "1", 0).Err(); err != nil {
		t.Fatal(err)
	}
	var produced struct {
		OK      []string `json:"ok"`
		GoOK    []string `json:"go_ok"`
		DLT     []string `json:"dlt"`
		Fixable []string `json:"fixable"`
		BatchID string   `json:"batch_id"`
	}
	if err := json.Unmarshal([]byte(rb.runScript(t, rubyProducer)), &produced); err != nil {
		t.Fatalf("producer output: %v", err)
	}
	t.Logf("ruby produced via WaterDrop: %d ruby ok, %d go ok, %d dlt, %d fixable, batch %s",
		len(produced.OK), len(produced.GoOK), len(produced.DLT), len(produced.Fixable), produced.BatchID)

	// Crash one Ruby worker mid-flight (its leases must be reclaimed), then roll another gracefully.
	waitOK := func(n int64) {
		if err := waitFor(60*time.Second, func() error {
			if c := e.Redis.SCard(ctx, keyOK).Val(); c < n {
				return fmt.Errorf("it:ok=%d < %d", c, n)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	waitOK(60)
	t.Log("chaos: SIGKILL ruby worker r1")
	r1.Kill()
	r2 := e.StartRubyWorker(rb, "r2", 8, 4)
	waitOK(200)
	t.Log("chaos: SIGTERM ruby worker r2 (graceful drain)")
	r2.Stop(30 * time.Second)
	if !r2.Exited() {
		t.Fatal("ruby worker r2 ignored SIGTERM")
	}
	e.StartRubyWorker(rb, "r3", 8, 4)

	// Web UI: dashboard reflects the live control plane and both runtimes.
	if err := waitFor(20*time.Second, func() error {
		code, dash := web.do("GET", "/api/dashboard", nil, false)
		if code != 200 {
			return fmt.Errorf("dashboard %d: %v", code, dash)
		}
		ov, _ := dash["overview"].(map[string]interface{})
		if ov["control_pod"] != "rb-control" {
			return fmt.Errorf("overview.control_pod=%v", ov["control_pod"])
		}
		runtimes := map[string]bool{}
		ws, _ := ov["workers"].([]interface{})
		for _, w := range ws {
			if m, ok := w.(map[string]interface{}); ok {
				runtimes[fmt.Sprint(m["runtime"])] = true
			}
		}
		if !runtimes["go"] || !runtimes["ruby"] {
			return fmt.Errorf("dashboard workers runtimes=%v", runtimes)
		}
		if _, ok := dash["handlers"].(map[string]interface{})["It::RubyOk"]; !ok {
			return fmt.Errorf("ruby handler spec missing from dashboard")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// CSRF: a POST without the custom header must be rejected and must not enqueue an ops command.
	if code, _ := web.do("POST", "/api/ops", map[string]interface{}{"op": "purge_queue"}, false); code != 403 {
		t.Fatalf("POST without X-KBatch-Request = %d, want 403", code)
	}
	if n := e.Redis.LLen(ctx, protocol.KeyOpsCommands).Val(); n != 0 {
		t.Fatalf("rejected POST still queued %d ops commands", n)
	}
	if code, _ := web.do("POST", "/api/tenants/weight", map[string]interface{}{"tenant_id": "t1", "weight": 0}, true); code != 422 {
		t.Fatalf("weight 0 = %d, want 422", code)
	}

	// Tenant weight set in the Ruby UI must reach the Go control plane's tenant snapshot.
	if code, body := web.do("POST", "/api/tenants/weight", map[string]interface{}{"tenant_id": "t1", "weight": 3}, true); code != 200 {
		t.Fatalf("set weight = %d %v", code, body)
	}
	if err := waitFor(15*time.Second, func() error {
		_, dash := web.do("GET", "/api/dashboard", nil, false)
		tn, _ := dash["tenants"].(map[string]interface{})
		ws, _ := tn["weights"].(map[string]interface{})
		if w, err := strconv.ParseFloat(fmt.Sprint(ws["t1"]), 64); err != nil || w != 3 {
			return fmt.Errorf("control tenant snapshot weights=%v", ws)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// DLT: the UI lists permanent failures; fixing the cause and replaying from the UI completes them.
	wantDLT := append(append([]string{}, produced.DLT...), produced.Fixable...)
	if err := waitFor(60*time.Second, func() error {
		_, body := web.do("GET", "/api/dlt?limit=500", nil, false)
		seen := map[string]bool{}
		items, _ := body["items"].([]interface{})
		for _, it := range items {
			if m, ok := it.(map[string]interface{}); ok {
				seen[fmt.Sprint(m["id"])] = true
			}
		}
		for _, id := range wantDLT {
			if !seen[id] {
				return fmt.Errorf("dlt view missing %s (%d items)", id, len(items))
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	e.Redis.Del(ctx, "it:broken")
	if code, body := web.do("POST", "/api/ops", map[string]interface{}{"op": "replay_dlt", "ids": produced.Fixable}, true); code != 200 {
		t.Fatalf("replay via UI = %d %v", code, body)
	}

	okIDs := append(append(append([]string{}, produced.OK...), produced.GoOK...), produced.Fixable...)
	a := e.WaitTerminal(Expectation{OK: okIDs, DLT: produced.DLT, Batches: []string{produced.BatchID}}, 3*time.Minute)

	for _, ev := range []string{"success", "complete"} {
		if n, _ := e.Redis.HGet(ctx, keyCallbacks, produced.BatchID+":"+ev).Int(); n != 1 {
			t.Fatalf("batch %s callback ran %d times, want 1", ev, n)
		}
	}
	_, body := web.do("GET", "/api/batches?filter=done", nil, false)
	found := false
	for _, b := range body["batches"].([]interface{}) {
		m := b.(map[string]interface{})
		if m["id"] == produced.BatchID {
			found = m["status"] == "success"
		}
	}
	if !found {
		t.Fatalf("batch %s not shown as success in UI: %v", produced.BatchID, body)
	}
	t.Logf("ruby+web: %d jobs terminal across runtimes, %d dlt, %d replayed from UI; %d executed more than once",
		len(okIDs), len(produced.DLT), len(produced.Fixable), a.Duplicates)
}

// TestUIHold keeps a live stack with steady mixed traffic running for manual UI inspection.
// Opt-in: KBATCH_IT_UI_HOLD=5m [KBATCH_IT_UI_PORT=9393] go test -tags integration -run TestUIHold ./integration/
func TestUIHold(t *testing.T) {
	hold, err := time.ParseDuration(os.Getenv("KBATCH_IT_UI_HOLD"))
	if err != nil || hold <= 0 {
		t.Skip("set KBATCH_IT_UI_HOLD to run")
	}
	port := 9393
	if p, err := strconv.Atoi(os.Getenv("KBATCH_IT_UI_PORT")); err == nil {
		port = p
	}
	e := NewEnv(t)
	rb := newRubyRuntime(e)
	e.StartControl("ui-control-a", ControlOpts{PlainWindow: 200, TenantWindow: 20})
	e.StartControl("ui-control-b", ControlOpts{PlainWindow: 200, TenantWindow: 20})
	e.StartWorker("ui-go-1", 4, 5*time.Second)
	e.StartRubyWorker(rb, "ui-ruby-1", 4, 5)
	e.startRuby(rb, "web", []string{fmt.Sprintf("IT_WEB_PORT=%d", port)}, "-e", rubyWeb)
	e.Redis.Set(context.Background(), "it:broken", "1", 0)
	seedConsoleDemo(e)
	fmt.Fprintf(os.Stderr, "KBatch UI: http://127.0.0.1:%d/ (holding %s)\n", port, hold)

	deadline := time.Now().Add(hold)
	for time.Now().Before(deadline) {
		rb.runScript(t, rubyProducer)
		time.Sleep(20 * time.Second)
	}
}

// seedConsoleDemo gives the console something to show on every page: a paused backlog, long
// runners, future jobs and retries.
func seedConsoleDemo(e *Env) {
	e.Redis.SAdd(context.Background(), protocol.KeyCfgPausedQueues, "reports")
	var in []client.JobInput
	add := func(n int, args map[string]interface{}, opts ...client.JobOption) {
		for i := 0; i < n; i++ {
			a := map[string]interface{}{"n": i}
			for k, v := range args {
				a[k] = v
			}
			in = append(in, client.JobInput{JobType: "it.ok", Args: a, Options: opts})
		}
	}
	add(400, nil, client.WithQueue("reports"))
	add(60, map[string]interface{}{"sleep_ms": 8000}, client.WithQueue("exports"))
	add(40, nil, client.WithQueue("emails"), client.WithDelay(25*time.Minute))
	add(30, map[string]interface{}{"fail_times": 4}, client.WithQueue("webhooks"))
	e.Enqueue(e.NewClient(), in)
}
