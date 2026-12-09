package runtimecfg

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/iamshashank/kbatch-go/protocol"
)

// Watcher maintains zero-RTT in-memory caches of kb:cfg:* and kb:b:index:cancelled,
// kept fresh in <50ms via Redis Pub/Sub (kb:cfg:changed) plus a periodic safety sync.
type Watcher struct {
	rdb          redis.UniversalClient
	pollInterval time.Duration

	mu            sync.RWMutex
	handlers      map[string]protocol.HandlerSpec
	queues        map[string]protocol.QueueConfig
	tenantWeights map[string]float64
	weightSum     float64
	cancelled     map[string]int64
	cluster       map[string]string

	stopOnce sync.Once
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

func NewWatcher(rdb redis.UniversalClient, pollInterval time.Duration) *Watcher {
	if pollInterval <= 0 {
		pollInterval = 30 * time.Second
	}
	return &Watcher{
		rdb:           rdb,
		pollInterval:  pollInterval,
		handlers:      make(map[string]protocol.HandlerSpec),
		queues:        make(map[string]protocol.QueueConfig),
		tenantWeights: make(map[string]float64),
		weightSum:     1.0,
		cancelled:     make(map[string]int64),
		cluster:       make(map[string]string),
		stopCh:        make(chan struct{}),
	}
}

// Start performs an initial synchronous refresh and launches background Pub/Sub + periodic sync.
func (w *Watcher) Start(ctx context.Context) {
	_ = w.Refresh(ctx)
	w.wg.Add(2)
	go w.pubSubLoop()
	go w.pollLoop()
}

func (w *Watcher) Stop() {
	w.stopOnce.Do(func() {
		close(w.stopCh)
	})
	w.wg.Wait()
}

// Refresh loads handlers, queues, tenant weights, and cancelled batch IDs in one Redis pipeline.
func (w *Watcher) Refresh(ctx context.Context) error {
	if w.rdb == nil {
		return nil
	}
	pipe := w.rdb.Pipeline()
	hCmd := pipe.HGetAll(ctx, protocol.KeyCfgHandlers)
	qCmd := pipe.HGetAll(ctx, protocol.KeyCfgQueues)
	twCmd := pipe.HGetAll(ctx, protocol.KeyCfgTenantWeights)
	clCmd := pipe.HGetAll(ctx, protocol.KeyCfgCluster)
	cutoff := time.Now().Add(-48 * time.Hour).UnixMilli()
	cCmd := pipe.ZRangeByScore(ctx, protocol.KeyBatchCancelled, &redis.ZRangeBy{
		Min: strconv.FormatInt(cutoff, 10),
		Max: "+inf",
	})
	_, err := pipe.Exec(ctx)

	handlers := make(map[string]protocol.HandlerSpec)
	if m, e := hCmd.Result(); e == nil {
		for k, raw := range m {
			var hs protocol.HandlerSpec
			if json.Unmarshal([]byte(raw), &hs) == nil && hs.JobType != "" {
				handlers[k] = hs
			}
		}
	}

	queues := make(map[string]protocol.QueueConfig)
	if m, e := qCmd.Result(); e == nil {
		for k, raw := range m {
			var qc protocol.QueueConfig
			if json.Unmarshal([]byte(raw), &qc) == nil {
				if qc.Queue == "" {
					qc.Queue = k
				}
				queues[k] = qc
			}
		}
	}

	weights := make(map[string]float64)
	var sumW float64
	if m, e := twCmd.Result(); e == nil {
		for k, raw := range m {
			if f, pe := strconv.ParseFloat(raw, 64); pe == nil && f > 0 {
				weights[k] = f
				sumW += f
			}
		}
	}
	if sumW < 1.0 {
		sumW = 1.0
	}

	nowMS := time.Now().UnixMilli()
	cancelled := make(map[string]int64)
	if ids, e := cCmd.Result(); e == nil {
		for _, id := range ids {
			cancelled[id] = nowMS
		}
	}

	cluster := make(map[string]string)
	if m, e := clCmd.Result(); e == nil {
		for k, v := range m {
			cluster[k] = v
		}
	}

	w.mu.Lock()
	w.handlers = handlers
	w.queues = queues
	w.tenantWeights = weights
	w.weightSum = sumW
	w.cluster = cluster
	for id, ts := range w.cancelled {
		if nowMS-ts < int64((5*time.Minute)/time.Millisecond) {
			cancelled[id] = ts
		}
	}
	w.cancelled = cancelled
	w.mu.Unlock()
	return err
}

// ClusterInt returns an integer override from kb:cfg:cluster, or fallback if unset/invalid.
func (w *Watcher) ClusterInt(key string, fallback int) int {
	if w == nil {
		return fallback
	}
	w.mu.RLock()
	raw, ok := w.cluster[key]
	w.mu.RUnlock()
	if !ok || raw == "" {
		return fallback
	}
	if n, err := strconv.Atoi(strings.TrimSpace(raw)); err == nil && n > 0 {
		return n
	}
	return fallback
}

// ClusterFloat returns a float override from kb:cfg:cluster, or fallback if unset/invalid.
func (w *Watcher) ClusterFloat(key string, fallback float64) float64 {
	if w == nil {
		return fallback
	}
	w.mu.RLock()
	raw, ok := w.cluster[key]
	w.mu.RUnlock()
	if !ok || raw == "" {
		return fallback
	}
	if f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64); err == nil && f > 0 {
		return f
	}
	return fallback
}

func (w *Watcher) pubSubLoop() {
	defer w.wg.Done()
	if w.rdb == nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-w.stopCh
		cancel()
	}()

	for {
		select {
		case <-w.stopCh:
			return
		default:
		}
		sub := w.rdb.Subscribe(ctx, protocol.ChannelConfigChanged)
		ch := sub.Channel()
	inner:
		for {
			select {
			case <-w.stopCh:
				_ = sub.Close()
				return
			case msg, ok := <-ch:
				if !ok {
					_ = sub.Close()
					break inner
				}
				if strings.HasPrefix(msg.Payload, "cancel:") {
					bid := strings.TrimPrefix(msg.Payload, "cancel:")
					if bid != "" {
						w.MarkCancelledLocal(bid)
					}
				} else {
					rctx, rcancel := context.WithTimeout(ctx, 3*time.Second)
					_ = w.Refresh(rctx)
					rcancel()
				}
			}
		}
		select {
		case <-w.stopCh:
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (w *Watcher) pollLoop() {
	defer w.wg.Done()
	t := time.NewTicker(w.pollInterval)
	defer t.Stop()
	for {
		select {
		case <-w.stopCh:
			return
		case <-t.C:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = w.Refresh(ctx)
			cancel()
		}
	}
}

func (w *Watcher) MarkCancelledLocal(batchID string) {
	w.mu.Lock()
	w.cancelled[batchID] = time.Now().UnixMilli()
	w.mu.Unlock()
}

func (w *Watcher) IsBatchCancelled(batchID string) bool {
	if batchID == "" {
		return false
	}
	w.mu.RLock()
	_, ok := w.cancelled[batchID]
	w.mu.RUnlock()
	return ok
}

func (w *Watcher) Handler(jobType string) (protocol.HandlerSpec, bool) {
	w.mu.RLock()
	h, ok := w.handlers[jobType]
	w.mu.RUnlock()
	return h, ok
}

func (w *Watcher) Queue(name string) (protocol.QueueConfig, bool) {
	w.mu.RLock()
	q, ok := w.queues[name]
	w.mu.RUnlock()
	return q, ok
}

func (w *Watcher) WeightSumHint() float64 {
	w.mu.RLock()
	s := w.weightSum
	w.mu.RUnlock()
	if s < 1.0 {
		return 1.0
	}
	return s
}

// RegisterHandlers publishes a set of worker HandlerSpecs to kb:cfg:handlers and notifies subscribers.
func RegisterHandlers(ctx context.Context, rdb redis.UniversalClient, specs []protocol.HandlerSpec) error {
	if rdb == nil || len(specs) == 0 {
		return nil
	}
	now := time.Now().UnixMilli()
	kv := make([]interface{}, 0, len(specs)*2)
	for _, sp := range specs {
		sp.UpdatedAtMS = now
		b, err := json.Marshal(sp)
		if err != nil {
			continue
		}
		kv = append(kv, sp.JobType, string(b))
	}
	if len(kv) == 0 {
		return nil
	}
	pipe := rdb.Pipeline()
	pipe.HSet(ctx, protocol.KeyCfgHandlers, kv...)
	pipe.Publish(ctx, protocol.ChannelConfigChanged, "handlers")
	_, err := pipe.Exec(ctx)
	return err
}
