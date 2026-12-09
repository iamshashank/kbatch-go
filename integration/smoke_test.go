//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/iamshashank/kbatch-go/client"
	"github.com/iamshashank/kbatch-go/protocol"
)

// TestSmokeEndToEnd: client -> Kafka -> control feeder -> Redis -> worker process -> ack.
func TestSmokeEndToEnd(t *testing.T) {
	e := NewEnv(t)
	e.StartControl("smoke-a", ControlOpts{})
	e.StartWorker("smoke-w1", 8, 5*time.Second)
	e.WaitWorkersLive(1)

	c := e.NewClient()
	var inputs []client.JobInput
	for i := 0; i < 50; i++ {
		inputs = append(inputs, client.JobInput{JobType: "it.ok", Args: map[string]interface{}{"i": i}})
	}
	ids := e.Enqueue(c, inputs)

	a := e.WaitTerminal(Expectation{OK: ids}, 60*time.Second)
	t.Logf("smoke: %d jobs ok, duplicates=%d", len(ids), a.Duplicates)
}

// TestProduceOutcomesMatchKafkaLog guards the per-record produce outcome mapping: every reported
// (partition, offset) must hold exactly that job. A mismatch corrupts uniq-lock release, batch
// rollback and outbox acks on partial produce failures.
func TestProduceOutcomesMatchKafkaLog(t *testing.T) {
	e := NewEnv(t)
	c := e.NewClient()
	var inputs []client.JobInput
	for i := 0; i < 1200; i++ {
		inputs = append(inputs, client.JobInput{JobType: "it.ok", Args: map[string]interface{}{"i": i}})
	}
	res, err := c.EnqueueMany(context.Background(), inputs)
	if err != nil {
		t.Fatal(err)
	}

	type at struct {
		p   int32
		off int64
	}
	want := make(map[at]string, len(res))
	start := make(map[int32]kgo.Offset)
	minOff := make(map[int32]int64)
	topic := res[0].Topic
	for _, r := range res {
		if !r.Delivered() || r.Topic != topic {
			t.Fatalf("unexpected result %+v", r)
		}
		want[at{r.Partition, r.Offset}] = r.JobID
		if m, ok := minOff[r.Partition]; !ok || r.Offset < m {
			minOff[r.Partition] = r.Offset
			start[r.Partition] = kgo.NewOffset().At(r.Offset)
		}
	}
	if len(want) != len(res) {
		t.Fatalf("%d results map to only %d distinct (partition, offset) pairs", len(res), len(want))
	}

	cl, err := kgo.NewClient(kgo.SeedBrokers(stack.Brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: start}))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	deadline := time.Now().Add(30 * time.Second)
	for len(want) > 0 && time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		fs := cl.PollFetches(ctx)
		cancel()
		fs.EachRecord(func(r *kgo.Record) {
			id, ok := want[at{r.Partition, r.Offset}]
			if !ok {
				return
			}
			env, err := protocol.UnmarshalEnvelope(r.Value)
			if err != nil {
				t.Fatalf("decode %d/%d: %v", r.Partition, r.Offset, err)
			}
			if env.ID != id {
				t.Fatalf("client reported %s at %d/%d but the log holds %s", id, r.Partition, r.Offset, env.ID)
			}
			delete(want, at{r.Partition, r.Offset})
		})
	}
	if len(want) > 0 {
		t.Fatalf("%d reported offsets never seen in the log", len(want))
	}
	t.Logf("all %d produce outcomes match the Kafka log across %d partitions", len(res), len(start))
}
