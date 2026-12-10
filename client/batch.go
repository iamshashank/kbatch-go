package client

import (
	"context"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/store"
)

// BatchOptions configures Sidekiq-Enterprise-compatible batch creation.
// Callbacks are standard registered job_types (Go or Ruby!) — cross-runtime safe by design.
type BatchOptions struct {
	ID          string
	Description string
	OnComplete  *protocol.CallbackSpec
	OnSuccess   *protocol.CallbackSpec
	// OnDeath fires once, as soon as the FIRST job in the batch is dead-lettered, without waiting
	// for the rest of the batch (Sidekiq Pro's :death). Expired jobs count as successes and never
	// trigger it.
	OnDeath *protocol.CallbackSpec
}

// Batch is a thread-safe handle for pushing Go and/or Ruby jobs into a shared batch.
type Batch struct {
	id     string
	client *Client
}

func (b *Batch) ID() string { return b.id }

// CreateBatch creates a new unsealed batch in Redis (locked_at == "" prevents premature callback firing).
func (c *Client) CreateBatch(ctx context.Context, opts BatchOptions) (*Batch, error) {
	bid := strings.TrimSpace(opts.ID)
	if bid == "" {
		bid = "b_" + uuid.NewString()
	}

	onCompJSON, err := c.buildCallbackEnvelopeJSON(bid, "complete", opts.OnComplete)
	if err != nil {
		return nil, err
	}
	onSuccJSON, err := c.buildCallbackEnvelopeJSON(bid, "success", opts.OnSuccess)
	if err != nil {
		return nil, err
	}

	onDeathJSON, err := c.buildCallbackEnvelopeJSON(bid, "death", opts.OnDeath)
	if err != nil {
		return nil, err
	}

	if err := c.store.CreateBatch(ctx, bid, opts.Description, onCompJSON, onSuccJSON, onDeathJSON); err != nil {
		return nil, err
	}
	return &Batch{id: bid, client: c}, nil
}

// Push adds a single job (Go or Ruby!) to the batch. Safe to call concurrently across goroutines.
func (b *Batch) Push(ctx context.Context, jobType string, args interface{}, opts ...JobOption) (EnqueueResult, error) {
	res, err := b.PushMany(ctx, []JobInput{{JobType: jobType, Args: args, Options: opts}})
	if err != nil {
		return EnqueueResult{}, err
	}
	return res[0], nil
}

// PushMany atomically reserves a disjoint [seqStart..seqEnd] window in Redis, publishes all
// non-deduped jobs in 500-record Kafka batches, and rolls back total_jobs for any deduped or
// failed-to-produce items so batch completion counts remain 100% exact.
func (b *Batch) PushMany(ctx context.Context, inputs []JobInput) ([]EnqueueResult, error) {
	if len(inputs) == 0 {
		return nil, nil
	}
	seqStart, _, _, err := b.client.store.AddBatchJobs(ctx, b.id, int64(len(inputs)))
	if err != nil {
		return nil, err
	}

	results, pubErr := b.client.publishJobs(ctx, b.id, seqStart, inputs)

	var delivered int64
	for i := range results {
		if results[i].Delivered() {
			delivered++
		}
	}
	if unused := int64(len(inputs)) - delivered; unused > 0 {
		// Background ctx: a cancelled caller must not leave total_jobs inflated (batch would never finish).
		rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, _, _, rbErr := b.client.store.AddBatchJobs(rctx, b.id, -unused)
		cancel()
		if rbErr != nil && pubErr == nil {
			pubErr = rbErr
		}
	}
	return results, pubErr
}

// Seal marks the batch sealed (all jobs added), pre-sizes the 3 completion bitmaps,
// and immediately transitions/fires callbacks if 0 jobs or all fast jobs already completed.
func (b *Batch) Seal(ctx context.Context) (string, error) {
	return b.client.store.SealBatch(ctx, b.id)
}

// Status fetches live batch progress from Redis.
func (b *Batch) Status(ctx context.Context) (*store.BatchStatus, error) {
	return b.client.store.GetBatch(ctx, b.id)
}

// CancelBatch cancels a batch and broadcasts cancel:<bid> over Redis Pub/Sub (<50ms worker propagation).
func (c *Client) CancelBatch(ctx context.Context, batchID string) (bool, error) {
	c.watcher.MarkCancelledLocal(batchID)
	return c.store.CancelBatch(ctx, batchID)
}

// DeleteBatch atomically deletes a batch and its bitmaps, updating kb:b:counts and cancelling any
// still-queued jobs if the batch was running.
func (c *Client) DeleteBatch(ctx context.Context, batchID string) (bool, error) {
	c.watcher.MarkCancelledLocal(batchID)
	return c.store.DeleteBatch(ctx, batchID, "")
}

// Cancel cancels this batch and broadcasts cancel:<bid> over Redis Pub/Sub (<50ms worker propagation).
func (b *Batch) Cancel(ctx context.Context) (bool, error) {
	return b.client.CancelBatch(ctx, b.id)
}

// Delete removes this batch and its bitmaps from Redis atomically.
func (b *Batch) Delete(ctx context.Context) (bool, error) {
	return b.client.DeleteBatch(ctx, b.id)
}

// GetBatch reads batch metadata & progress counters.
func (c *Client) GetBatch(ctx context.Context, batchID string) (*store.BatchStatus, error) {
	return c.store.GetBatch(ctx, batchID)
}

func (c *Client) buildCallbackEnvelopeJSON(bid, event string, cb *protocol.CallbackSpec) (string, error) {
	if cb == nil || strings.TrimSpace(cb.JobType) == "" {
		return "", nil
	}
	jt := strings.TrimSpace(cb.JobType)
	spec, hasSpec := c.watcher.Handler(jt)
	rt := protocol.RuntimeGo
	if hasSpec && spec.Runtime != "" {
		rt = spec.Runtime
	} else if strings.Contains(jt, "::") {
		rt = protocol.RuntimeRuby
	}
	q := protocol.CallbacksQueue
	if strings.TrimSpace(cb.Queue) != "" {
		q = protocol.SanitizeName(cb.Queue)
	} else if hasSpec && spec.Queue != "" {
		q = protocol.SanitizeName(spec.Queue)
	}
	args := map[string]interface{}{
		"batch_id": bid,
		"event":    event,
	}
	for k, v := range cb.Args {
		args[k] = v
	}
	env := &protocol.Envelope{
		Version:     protocol.WireVersion,
		ID:          bid + ":on_" + event, // deterministic callback ID for idempotency!
		JobType:     jt,
		Runtime:     rt,
		Queue:       q,
		Priority:    10, // callbacks run at high priority by default
		Fairness:    spec.Fairness,
		TenantID:    cb.TenantID,
		Args:        args,
		MaxAttempts: 5,
		EnqueuedMS:  time.Now().UnixMilli(),
	}
	raw, err := env.MarshalJSONBytes()
	if err != nil {
		return "", err
	}
	return string(raw), nil
}
