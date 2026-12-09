//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/iamshashank/kbatch-go/client"
	"github.com/iamshashank/kbatch-go/control"
	"github.com/iamshashank/kbatch-go/protocol"
)

const (
	keyRuns      = "it:runs"
	keyOK        = "it:ok"
	keyCallbacks = "it:callbacks"
	keyRanAt     = "it:ran_at"
	failPrefix   = "it:fail:"
)

func (e *Env) NewClient() *client.Client {
	e.t.Helper()
	opt, err := redis.ParseURL(e.s.RedisURL)
	if err != nil {
		e.t.Fatal(err)
	}
	rdb := redis.NewClient(opt)
	c, err := client.New(context.Background(), client.Config{Brokers: e.s.Brokers, Redis: rdb})
	if err != nil {
		e.t.Fatalf("client: %v", err)
	}
	e.t.Cleanup(func() { _ = c.Close(); _ = rdb.Close() })
	return c
}

// Pipeline counts every place a non-terminal job can live. All zero == fully drained.
type Pipeline struct {
	Ready, Fair, Leases, Inflight, Sched, Outbox, OutboxProc int64
}

func (p Pipeline) Drained() bool {
	return p.Ready+p.Fair+p.Leases+p.Inflight+p.Sched+p.Outbox+p.OutboxProc == 0
}

func (p Pipeline) String() string {
	return fmt.Sprintf("ready=%d fair=%d leases=%d inflight_hashes=%d sched=%d outbox=%d outbox_proc=%d",
		p.Ready, p.Fair, p.Leases, p.Inflight, p.Sched, p.Outbox, p.OutboxProc)
}

func scanCount(ctx context.Context, rdb *redis.Client, pattern string, each func(key string) int64) int64 {
	var n int64
	iter := rdb.Scan(ctx, 0, pattern, 500).Iterator()
	for iter.Next(ctx) {
		n += each(iter.Val())
	}
	return n
}

func (e *Env) Pipeline() Pipeline {
	ctx := context.Background()
	r := e.Redis
	var p Pipeline
	descs, _ := r.SMembers(ctx, protocol.KeyActiveQueuesSet).Result()
	for _, d := range descs {
		n, _ := r.LLen(ctx, protocol.ReadyQueueKeyFromDesc(d)).Result()
		p.Ready += n
	}
	for _, lane := range []string{protocol.FairTime, protocol.FairThroughput} {
		for _, rt := range []string{protocol.RuntimeGo, protocol.RuntimeRuby} {
			p.Fair += scanCount(ctx, r, protocol.FairReadyPrefix(lane, rt)+"*", func(k string) int64 {
				n, _ := r.LLen(ctx, k).Result()
				return n
			})
		}
	}
	p.Leases, _ = r.ZCard(ctx, protocol.KeyLeasesZSet).Result()
	p.Inflight = scanCount(ctx, r, protocol.KeyInflightPrefix+"*", func(string) int64 { return 1 })
	a, _ := r.ZCard(ctx, protocol.KeySchedPending).Result()
	b, _ := r.ZCard(ctx, protocol.KeySchedInflight).Result()
	p.Sched = a + b
	for _, ob := range control.Outboxes {
		n, _ := r.LLen(ctx, ob).Result()
		p.Outbox += n
		p.OutboxProc += scanCount(ctx, r, ob+":proc:*", func(k string) int64 {
			n, _ := r.LLen(ctx, k).Result()
			return n
		})
	}
	return p
}

// Expectation describes the terminal state every produced job must reach.
type Expectation struct {
	OK      []string // must end in it:ok (handler success)
	DLT     []string // must end in the DLT index (and never succeed)
	Batches []string // must finish with completed_count == total_jobs
	// OKMayDLT tolerates OK jobs that exhausted retries because crashes consumed attempts.
	OKMayDLT bool
}

type Audit struct {
	MissingOK, MissingDLT, OKInDLT, DLTSucceeded []string
	BatchesPending                               []string
	Pipeline                                     Pipeline
	Duplicates                                   int // jobs executed more than once (at-least-once redelivery)
}

func (a Audit) Complete(exp Expectation) bool {
	okOK := len(a.MissingOK) == 0 || (exp.OKMayDLT && len(a.MissingOK) == len(a.OKInDLT))
	return okOK && len(a.MissingDLT) == 0 && len(a.DLTSucceeded) == 0 && len(a.BatchesPending) == 0 && a.Pipeline.Drained()
}

func (e *Env) audit(exp Expectation) Audit {
	ctx := context.Background()
	r := e.Redis
	var a Audit
	inSet := func(key string, ids []string) []bool {
		out := make([]bool, len(ids))
		for start := 0; start < len(ids); start += 1000 {
			end := min(start+1000, len(ids))
			args := make([]interface{}, end-start)
			for i, id := range ids[start:end] {
				args[i] = id
			}
			res, _ := r.SMIsMember(ctx, key, args...).Result()
			copy(out[start:end], res)
		}
		return out
	}
	inHash := func(key string, ids []string) []bool {
		out := make([]bool, len(ids))
		for start := 0; start < len(ids); start += 1000 {
			end := min(start+1000, len(ids))
			res, _ := r.HMGet(ctx, key, ids[start:end]...).Result()
			for i, v := range res {
				out[start+i] = v != nil
			}
		}
		return out
	}

	okHit := inSet(keyOK, exp.OK)
	okInDLT := inHash(protocol.KeyViewDLTHash, exp.OK)
	for i, id := range exp.OK {
		if !okHit[i] {
			a.MissingOK = append(a.MissingOK, id)
			if okInDLT[i] {
				a.OKInDLT = append(a.OKInDLT, id)
			}
		}
	}
	dltHit := inHash(protocol.KeyViewDLTHash, exp.DLT)
	dltOK := inSet(keyOK, exp.DLT)
	for i, id := range exp.DLT {
		if !dltHit[i] {
			a.MissingDLT = append(a.MissingDLT, id)
		}
		if dltOK[i] {
			a.DLTSucceeded = append(a.DLTSucceeded, id)
		}
	}
	for _, bid := range exp.Batches {
		h, _ := r.HGetAll(ctx, protocol.BatchKey(bid)).Result()
		st := h["status"]
		total, _ := strconv.Atoi(h["total_jobs"])
		touched, _ := strconv.Atoi(h["touched_count"])
		ok, _ := strconv.Atoi(h["completed_count"])
		failed, _ := strconv.Atoi(h["failed_count"])
		// completed_count = successes, failed_count = terminal failures, touched = finished at least once.
		if (st != "success" && st != "complete") || touched != total || ok+failed != total {
			a.BatchesPending = append(a.BatchesPending, fmt.Sprintf("%s(status=%s touched=%d ok=%d failed=%d total=%d)", bid, st, touched, ok, failed, total))
		}
	}
	runs, _ := r.HGetAll(ctx, keyRuns).Result()
	for _, v := range runs {
		if v != "1" {
			a.Duplicates++
		}
	}
	a.Pipeline = e.Pipeline()
	return a
}

// WaitTerminal polls until every job reached its expected terminal state and the pipeline is
// empty, then verifies the Kafka consumer group committed through the end of every topic.
func (e *Env) WaitTerminal(exp Expectation, timeout time.Duration) Audit {
	e.t.Helper()
	deadline := time.Now().Add(timeout)
	var a Audit
	for {
		a = e.audit(exp)
		if a.Complete(exp) {
			break
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("jobs not terminal after %s:\n%s", timeout, e.describe(a))
		}
		time.Sleep(500 * time.Millisecond)
	}
	e.AssertGroupCaughtUp(30 * time.Second)
	return a
}

func (e *Env) describe(a Audit) string {
	ctx := context.Background()
	var b strings.Builder
	fmt.Fprintf(&b, "  pipeline: %s\n", a.Pipeline)
	show := func(label string, ids []string) {
		if len(ids) == 0 {
			return
		}
		sort.Strings(ids)
		fmt.Fprintf(&b, "  %s (%d): %v\n", label, len(ids), ids[:min(len(ids), 15)])
	}
	show("missing OK", a.MissingOK)
	show("OK jobs that ended in DLT", a.OKInDLT)
	show("missing DLT", a.MissingDLT)
	show("DLT jobs that also succeeded", a.DLTSucceeded)
	show("batches not finished", a.BatchesPending)
	byPart := map[string][]int64{}
	for _, id := range a.MissingOK {
		if v, ok := e.produced.Load(id); ok {
			r := v.(client.EnqueueResult)
			k := fmt.Sprintf("%s/%d", r.Topic, r.Partition)
			byPart[k] = append(byPart[k], r.Offset)
		}
	}
	for k, offs := range byPart {
		sort.Slice(offs, func(i, j int) bool { return offs[i] < offs[j] })
		parts := strings.SplitN(k, "/", 2)
		stored, _ := e.Redis.HGet(ctx, protocol.FeederOffsetKey(parts[0]), parts[1]).Result()
		fmt.Fprintf(&b, "  missing on %s: %d offsets %v..%v (feeder redis offset=%s)\n", k, len(offs), offs[0], offs[len(offs)-1], stored)
	}
	for _, id := range a.MissingOK[:min(len(a.MissingOK), 5)] {
		runs, _ := e.Redis.HGet(ctx, keyRuns, id).Result()
		lease, lerr := e.Redis.ZScore(ctx, protocol.KeyLeasesZSet, id).Result()
		fmt.Fprintf(&b, "  job %s: runs=%q leased=%v(%v)\n", id, runs, lerr == nil, int64(lease))
	}
	ov, _ := e.Redis.Get(ctx, protocol.KeyViewOverview).Result()
	if len(ov) > 1500 {
		ov = ov[:1500]
	}
	fmt.Fprintf(&b, "  overview: %s\n", ov)
	return b.String()
}

var feederTopics = regexp.MustCompile(control.FeederTopicsRegex)

// AssertGroupCaughtUp proves offsets were really committed: for every feeder topic partition the
// group's committed offset equals the log end offset.
func (e *Env) AssertGroupCaughtUp(timeout time.Duration) {
	e.t.Helper()
	ctx := context.Background()
	err := waitFor(timeout, func() error {
		topics, err := e.s.adm.ListTopics(ctx)
		if err != nil {
			return err
		}
		var names []string
		for _, td := range topics.Sorted() {
			if feederTopics.MatchString(td.Topic) {
				names = append(names, td.Topic)
			}
		}
		ends, err := e.s.adm.ListEndOffsets(ctx, names...)
		if err != nil {
			return err
		}
		committed, err := e.s.adm.FetchOffsets(ctx, e.Group)
		if err != nil {
			return err
		}
		var lagging []string
		ends.Each(func(lo kadm.ListedOffset) {
			c, ok := committed.Lookup(lo.Topic, lo.Partition)
			if lo.Offset > 0 && (!ok || c.At < lo.Offset) {
				lagging = append(lagging, fmt.Sprintf("%s/%d committed=%d end=%d", lo.Topic, lo.Partition, c.At, lo.Offset))
			}
		})
		if len(lagging) > 0 {
			return fmt.Errorf("group %s lagging: %v", e.Group, lagging)
		}
		return nil
	})
	if err != nil {
		e.t.Fatal(err)
	}
}

func (e *Env) DLTRecord(id string) (protocol.DLTRecord, bool) {
	raw, err := e.Redis.HGet(context.Background(), protocol.KeyViewDLTHash, id).Result()
	if err != nil {
		return protocol.DLTRecord{}, false
	}
	var rec protocol.DLTRecord
	_ = json.Unmarshal([]byte(raw), &rec)
	return rec, true
}

func (e *Env) PushOps(cmd protocol.OpsCommand) {
	e.t.Helper()
	cmd.CreatedAtMS = time.Now().UnixMilli()
	b, _ := json.Marshal(cmd)
	if err := e.Redis.RPush(context.Background(), protocol.KeyOpsCommands, string(b)).Err(); err != nil {
		e.t.Fatal(err)
	}
}

// WaitWorkersLive blocks until n worker heartbeats are visible (handlers are registered by then).
func (e *Env) WaitWorkersLive(n int) {
	e.t.Helper()
	err := waitFor(30*time.Second, func() error {
		c := scanCount(context.Background(), e.Redis, protocol.KeyLiveWorkerPrefix+"*", func(string) int64 { return 1 })
		if c < int64(n) {
			return fmt.Errorf("%d/%d workers live", c, n)
		}
		return nil
	})
	if err != nil {
		e.t.Fatal(err)
	}
}

func (e *Env) Enqueue(c *client.Client, inputs []client.JobInput) []string {
	e.t.Helper()
	res, err := c.EnqueueMany(context.Background(), inputs)
	if err != nil {
		e.t.Fatalf("enqueue: %v", err)
	}
	ids := make([]string, len(res))
	for i, r := range res {
		if !r.Delivered() {
			e.t.Fatalf("job %s not delivered: %v", r.JobID, r.Err)
		}
		e.produced.Store(r.JobID, r)
		ids[i] = r.JobID
	}
	return ids
}
