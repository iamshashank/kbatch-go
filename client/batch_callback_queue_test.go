package client

import (
	"testing"

	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/runtimecfg"
)

func TestBuildCallbackEnvelopeJSONQueuePrecedence(t *testing.T) {
	c := &Client{watcher: &runtimecfg.Watcher{}}

	// 1. Explicit Queue on CallbackSpec takes highest precedence.
	raw, err := c.buildCallbackEnvelopeJSON("b_1", "complete", &protocol.CallbackSpec{
		JobType: "Billing::DoneWorker",
		Queue:   "callbacks_high",
		Args:    map[string]interface{}{"org_id": 7},
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	env, err := protocol.UnmarshalEnvelope([]byte(raw))
	if err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if env.Queue != "callbacks_high" {
		t.Fatalf("got queue %q, want %q", env.Queue, "callbacks_high")
	}

	// 2. Unregistered handler without explicit Queue defaults to protocol.CallbacksQueue ("callbacks").
	raw, err = c.buildCallbackEnvelopeJSON("b_2", "success", &protocol.CallbackSpec{
		JobType: "Unregistered::CallbackWorker",
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	env, err = protocol.UnmarshalEnvelope([]byte(raw))
	if err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if env.Queue != protocol.CallbacksQueue {
		t.Fatalf("got queue %q, want %q", env.Queue, protocol.CallbacksQueue)
	}
}
