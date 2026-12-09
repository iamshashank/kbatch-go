package worker

import (
	"context"
	"testing"
	"time"

	"github.com/iamshashank/kbatch-go/protocol"
)

func TestComputeBackoffIsJittered(t *testing.T) {
	for attempt := 1; attempt <= 8; attempt++ {
		base := BackoffBase(attempt)
		maxJitter := time.Duration(9*(attempt+1)) * time.Second
		distinct := map[time.Duration]bool{}
		for i := 0; i < 400; i++ {
			d := ComputeBackoff(attempt)
			if d < base || d > base+maxJitter {
				t.Fatalf("attempt %d: backoff %s outside [%s, %s]", attempt, d, base, base+maxJitter)
			}
			distinct[d] = true
		}
		if len(distinct) < 5 {
			t.Fatalf("attempt %d: only %d distinct delays, jitter is not spreading retries", attempt, len(distinct))
		}
	}
	if d := ComputeBackoff(100); d > 24*time.Hour {
		t.Fatalf("backoff must cap at 24h, got %s", d)
	}
	if BackoffBase(1) != 6*time.Second {
		t.Fatalf("base(1) = %s", BackoffBase(1))
	}
}

func TestMiddlewareChainOrderAndSkip(t *testing.T) {
	m := NewMux()
	var trace []string
	m.Use(
		func(ctx context.Context, env *protocol.Envelope, next func(context.Context) error) error {
			trace = append(trace, "a-in")
			err := next(ctx)
			trace = append(trace, "a-out")
			return err
		},
		func(ctx context.Context, env *protocol.Envelope, next func(context.Context) error) error {
			trace = append(trace, "b-in")
			if env.JobType == "skip" {
				return nil // never calls next: the job is skipped
			}
			err := next(ctx)
			trace = append(trace, "b-out")
			return err
		},
	)
	final := func(context.Context, *protocol.Envelope) error { trace = append(trace, "job"); return nil }
	if err := m.chain(final)(context.Background(), &protocol.Envelope{JobType: "run"}); err != nil {
		t.Fatal(err)
	}
	want := []string{"a-in", "b-in", "job", "b-out", "a-out"}
	if !equal(trace, want) {
		t.Fatalf("order %v, want %v", trace, want)
	}
	trace = nil
	_ = m.chain(final)(context.Background(), &protocol.Envelope{JobType: "skip"})
	if !equal(trace, []string{"a-in", "b-in", "a-out"}) {
		t.Fatalf("skip trace %v", trace)
	}
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
