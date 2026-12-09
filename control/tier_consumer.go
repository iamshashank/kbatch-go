package control

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/iamshashank/kbatch-go/kafkabus"
	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/runtimecfg"
	"github.com/iamshashank/kbatch-go/store"
	"github.com/iamshashank/kbatch-go/telemetry"
)

// TierTopicsRegex matches all fixed-step Kafka retry & scheduled delay tier topics.
const TierTopicsRegex = `^kbatch\.(retry\.(15s|2m|15m|2h)|sched\.(2m|15m|2h|24h))$`

const maxTierPauseStep = 5 * time.Second

// TierGroupName derives the Kafka consumer group for cascading delay tiers from the feeder group.
func TierGroupName(feederGroup string) string {
	if feederGroup == "" {
		feederGroup = "kbatch-v2-feeder"
	}
	return feederGroup + "-tiers"
}

// TierConsumer streams fixed-step Kafka retry/scheduled tier topics sequentially (0 Redis bytes
// per waiting job!), pausing any partition whose head record's hop_at has not arrived yet, and
// cascading ready records to the next smaller tier, kbatch.delayed (<2m / <15s precision head),
// or the live execution topic.
type TierConsumer struct {
	st      *store.Store
	watcher *runtimecfg.Watcher
	prod    kafkabus.Producer
	rec     *telemetry.Recorder
	group   string
	batch   int
}

func NewTierConsumer(st *store.Store, watcher *runtimecfg.Watcher, prod kafkabus.Producer, rec *telemetry.Recorder, feederGroup string) *TierConsumer {
	return &TierConsumer{
		st:      st,
		watcher: watcher,
		prod:    prod,
		rec:     rec,
		group:   TierGroupName(feederGroup),
		batch:   500,
	}
}

func (tc *TierConsumer) Group() string { return tc.group }

// ProcessTierSlice advances ready records from a single (topic, partition) at nowMS.
// Returns (acceptedCount, waitDurationForFirstNotDue, highestAcceptedOffset, err).
func (tc *TierConsumer) ProcessTierSlice(ctx context.Context, topic string, partition int32, recs []RawOffsetRecord, nowMS int64) (int, time.Duration, int64, error) {
	if len(recs) == 0 {
		return 0, 0, -1, nil
	}
	stepMS := protocol.TierStepMS(topic)
	if stepMS <= 0 {
		return 0, 0, -1, fmt.Errorf("unknown tier topic %s", topic)
	}

	offKey := protocol.TierOffsetKey(topic)
	partField := strconv.FormatInt(int64(partition), 10)
	lastOff := int64(-1)
	if rawOff, err := tc.st.RDB.HGet(ctx, offKey, partField).Result(); err == nil {
		if parsed, perr := strconv.ParseInt(rawOff, 10, 64); perr == nil {
			lastOff = parsed
		}
	} else if err != redis.Nil {
		return 0, 0, -1, err
	}

	type pendingProduce struct {
		offset int64
		rec    *kafkabus.Record
	}

	var (
		accepted    int
		highest     int64 = -1
		waitFor     time.Duration
		toProduce   []pendingProduce
		terminalAck []store.AckItem
		cancelled   int64
	)

	for _, r := range recs {
		if r.Offset <= lastOff {
			accepted++
			highest = maxInt64(highest, r.Offset)
			continue
		}

		env, uerr := protocol.UnmarshalEnvelope(r.Value)
		if uerr != nil || strings.TrimSpace(env.JobType) == "" {
			errMsg := "envelope has no job type"
			if uerr != nil {
				errMsg = uerr.Error()
			}
			raw := r.Value
			if len(raw) > maxRawDLTBytes {
				raw = raw[:maxRawDLTBytes]
			}
			src := fmt.Sprintf("%s/%d/%d", topic, partition, r.Offset)
			b, _ := json.Marshal(protocol.DLTRecord{
				ID:           "corrupt:" + src,
				Reason:       "corrupt_record",
				FailedAtMS:   nowMS,
				ErrorClass:   "EnvelopeDecodeError",
				ErrorMessage: errMsg,
				Source:       src,
				Raw:          string(raw),
			})
			terminalAck = append(terminalAck, store.AckItem{JobID: "corrupt:" + src, Status: store.StatusDLTExternal, OutboxPayload: b})
			accepted++
			highest = r.Offset
			continue
		}

		if env.ID == "" {
			env.ID = fmt.Sprintf("kafka-%s-%d-%d", topic, partition, r.Offset)
		}

		hopAt := env.HopAtMS
		if hopAt <= 0 {
			base := env.EnqueuedMS
			if base <= 0 {
				base = nowMS
			}
			hopAt = base + stepMS
		}
		if env.RunAtMS > 0 && env.RunAtMS < hopAt {
			hopAt = env.RunAtMS
		}

		if hopAt > nowMS {
			wait := time.Duration(hopAt-nowMS) * time.Millisecond
			if wait < 25*time.Millisecond {
				wait = 25 * time.Millisecond
			}
			if wait > maxTierPauseStep {
				wait = maxTierPauseStep
			}
			waitFor = wait
			break
		}

		// Cancelled batches and already-expired jobs settle immediately without further Kafka hops.
		if env.BatchID != "" && tc.watcher != nil && tc.watcher.IsBatchCancelled(env.BatchID) {
			cancelled++
			accepted++
			highest = r.Offset
			continue
		}
		if env.ExpireAtMS > 0 && nowMS > env.ExpireAtMS {
			terminalAck = append(terminalAck, store.AckItem{
				JobID:     env.ID,
				Status:    store.StatusExpiredExternal,
				UniqHexFP: env.UniqFP,
				UniqMode:  env.UniqMode,
				BatchID:   env.BatchID,
				BatchSeq:  env.BatchSeq,
			})
			accepted++
			highest = r.Offset
			continue
		}

		nextTopic := protocol.RouteDelayedTopic(env, nowMS)
		val, merr := env.MarshalJSONBytes()
		if merr != nil {
			return 0, 0, -1, merr
		}
		partKey := env.ID
		if env.TenantID != "" {
			partKey = env.TenantID
		}
		toProduce = append(toProduce, pendingProduce{
			offset: r.Offset,
			rec: &kafkabus.Record{
				Topic:     nextTopic,
				Key:       []byte(partKey),
				Value:     val,
				Partition: -1,
			},
		})
		accepted++
		highest = r.Offset
	}

	if len(terminalAck) > 0 {
		if _, err := tc.st.AckBatch(ctx, terminalAck); err != nil {
			return 0, 0, -1, err
		}
	}

	if len(toProduce) > 0 {
		batchRecs := make([]*kafkabus.Record, len(toProduce))
		for i, p := range toProduce {
			batchRecs[i] = p.rec
		}
		outcomes, perr := tc.prod.ProduceBatch(ctx, batchRecs)
		if perr != nil {
			// Commit only the contiguous prefix before the first failed produce so nothing is lost.
			safeHighest := lastOff
			safeAccepted := 0
			failedOff := toProduce[0].offset
			for i, o := range outcomes {
				if o.Err != nil {
					failedOff = toProduce[i].offset
					break
				}
			}
			for _, r := range recs {
				if r.Offset >= failedOff {
					break
				}
				safeAccepted++
				safeHighest = r.Offset
			}
			if safeHighest > lastOff {
				_ = tc.st.RDB.HSet(ctx, offKey, partField, strconv.FormatInt(safeHighest, 10)).Err()
			}
			return safeAccepted, 0, safeHighest, perr
		}
		if tc.rec != nil {
			tc.rec.IncCounter(telemetry.MetricTierHopped, int64(len(toProduce)), map[string]string{"topic": topic})
		}
	}

	if cancelled > 0 {
		tc.st.IncPerf(ctx, "cancelled", cancelled)
	}
	if highest > lastOff {
		if err := tc.st.RDB.HSet(ctx, offKey, partField, strconv.FormatInt(highest, 10)).Err(); err != nil {
			return 0, 0, -1, err
		}
	}
	return accepted, waitFor, highest, nil
}

// DrainMemoryBusOnce advances ready records across all tier topics in a MemoryBus (for fast tests).
func (tc *TierConsumer) DrainMemoryBusOnce(ctx context.Context, mb *kafkabus.MemoryBus, cursors map[string]int64, nowMS int64) (int, error) {
	total := 0
	for _, topic := range mb.Topics() {
		if !protocol.IsRetryTierTopic(topic) && !protocol.IsSchedTierTopic(topic) {
			continue
		}
		cur := cursors[topic]
		rawSlice, _ := mb.ReadPartitionSlice(topic, 0, cur, tc.batch)
		if len(rawSlice) == 0 {
			continue
		}
		recs := make([]RawOffsetRecord, len(rawSlice))
		for i, b := range rawSlice {
			recs[i] = RawOffsetRecord{Offset: cur + int64(i), Value: b}
		}
		accepted, waitFor, highest, err := tc.ProcessTierSlice(ctx, topic, 0, recs, nowMS)
		if err != nil {
			return total, err
		}
		total += accepted
		if waitFor > 0 {
			if highest >= cur {
				cursors[topic] = highest + 1
			}
		} else if highest >= cur {
			cursors[topic] = highest + 1
		}
	}
	return total, nil
}

// RunKafkaLoop supervises the sequential Kafka tier consumer session until ctx is cancelled.
func (tc *TierConsumer) RunKafkaLoop(ctx context.Context, brokers []string) error {
	const maxBackoff = 30 * time.Second
	backoff := time.Second
	for {
		started := time.Now()
		err := tc.runSession(ctx, brokers)
		if ctx.Err() != nil {
			return nil
		}
		if time.Since(started) > time.Minute {
			backoff = time.Second
		}
		if tc.rec != nil {
			tc.rec.IncCounter(telemetry.MetricControlLoopErrors, 1, map[string]string{"loop": "tier_consumer"})
			tc.rec.Log(ctx, "err", err, "retry_in", backoff.String()).Error("tier consumer session ended; restarting")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func (tc *TierConsumer) runSession(ctx context.Context, brokers []string) error {
	var (
		adm       *kadm.Client
		mu        sync.Mutex
		held      = make(map[tpKey]*heldTail)
		committed = make(map[tpKey]int64)
	)
	dropPartitions := func(cl *kgo.Client, parts map[string][]int32) {
		mu.Lock()
		defer mu.Unlock()
		for t, ps := range parts {
			for _, p := range ps {
				delete(held, tpKey{t: t, p: p})
				delete(committed, tpKey{t: t, p: p})
			}
		}
		cl.ResumeFetchPartitions(parts)
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(tc.group),
		kgo.ConsumeTopics(TierTopicsRegex),
		kgo.ConsumeRegex(),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.MetadataMinAge(5*time.Second),
		kgo.MetadataMaxAge(10*time.Second),
		kgo.OnPartitionsAssigned(func(actx context.Context, _ *kgo.Client, assigned map[string][]int32) {
			tc.reconcileAssigned(actx, adm, assigned)
		}),
		kgo.OnPartitionsRevoked(func(_ context.Context, c *kgo.Client, revoked map[string][]int32) {
			dropPartitions(c, revoked)
		}),
		kgo.OnPartitionsLost(func(_ context.Context, c *kgo.Client, lost map[string][]int32) {
			dropPartitions(c, lost)
		}),
	)
	if err != nil {
		return err
	}
	adm = kadm.NewClient(cl)
	defer cl.Close()

	for {
		if ctx.Err() != nil {
			return nil
		}

		mu.Lock()
		pollTimeout := time.Second
		now := time.Now()
		for _, h := range held {
			rem := time.Until(h.retryAt)
			if rem < 25*time.Millisecond {
				rem = 25 * time.Millisecond
			}
			if rem < pollTimeout {
				pollTimeout = rem
			}
		}
		mu.Unlock()

		pollCtx, cancelPoll := context.WithTimeout(ctx, pollTimeout)
		fetches := cl.PollRecords(pollCtx, tc.batch)
		cancelPoll()
		if fetches.IsClientClosed() {
			return fmt.Errorf("tier kafka client closed")
		}
		if ctx.Err() != nil {
			cl.AllowRebalance()
			return nil
		}

		mu.Lock()
		commits := make(map[string]map[int32]kgo.EpochOffset)
		nowMS := time.Now().UnixMilli()

		fetches.EachPartition(func(fp kgo.FetchTopicPartition) {
			if len(fp.Records) == 0 {
				return
			}
			k := tpKey{t: fp.Topic, p: fp.Partition}
			if h, ok := held[k]; ok {
				last := h.recs[len(h.recs)-1].Offset
				for _, r := range fp.Records {
					if r.Offset > last {
						h.recs = append(h.recs, r)
					}
				}
				return
			}
			rest, waitFor := tc.processHead(ctx, k, fp.Records, nowMS, commits, committed)
			if len(rest) > 0 {
				held[k] = &heldTail{recs: rest, retryAt: time.Now().Add(waitFor)}
				cl.PauseFetchPartitions(map[string][]int32{k.t: {k.p}})
			}
		})

		now = time.Now()
		nowMS = now.UnixMilli()
		for k, h := range held {
			if now.Before(h.retryAt) {
				continue
			}
			rest, waitFor := tc.processHead(ctx, k, h.recs, nowMS, commits, committed)
			if len(rest) == 0 {
				delete(held, k)
				cl.ResumeFetchPartitions(map[string][]int32{k.t: {k.p}})
				continue
			}
			h.recs = rest
			h.retryAt = time.Now().Add(waitFor)
		}

		if len(commits) > 0 {
			cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			var commitErr error
			cl.CommitOffsetsSync(cctx, commits, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
				commitErr = firstCommitErr(resp, err)
			})
			cancel()
			if commitErr == nil {
				for t, ps := range commits {
					for p, eo := range ps {
						committed[tpKey{t: t, p: p}] = eo.Offset
					}
				}
			}
		}
		mu.Unlock()
		cl.AllowRebalance()
	}
}

func (tc *TierConsumer) processHead(ctx context.Context, k tpKey, recs []*kgo.Record, nowMS int64,
	commits map[string]map[int32]kgo.EpochOffset, committed map[tpKey]int64) ([]*kgo.Record, time.Duration) {
	slice := make([]RawOffsetRecord, len(recs))
	for i, kr := range recs {
		slice[i] = RawOffsetRecord{Offset: kr.Offset, Value: kr.Value}
	}
	_, waitFor, highestOff, err := tc.ProcessTierSlice(ctx, k.t, k.p, slice, nowMS)
	if err != nil {
		if tc.rec != nil {
			tc.rec.IncCounter(telemetry.MetricControlLoopErrors, 1, map[string]string{"loop": "tier_process"})
			tc.rec.Log(ctx, "topic", k.t, "partition", k.p, "err", err).Warn("tier slice processing error; holding")
		}
		n := 0
		if highestOff >= 0 {
			n = sort.Search(len(recs), func(i int) bool { return recs[i].Offset > highestOff })
		}
		if n > 0 {
			last := recs[n-1]
			if prev, ok := committed[k]; !ok || last.Offset+1 > prev {
				if commits[k.t] == nil {
					commits[k.t] = make(map[int32]kgo.EpochOffset)
				}
				commits[k.t][k.p] = kgo.EpochOffset{Epoch: last.LeaderEpoch, Offset: last.Offset + 1}
			}
		}
		return recs[n:], time.Second
	}

	n := len(recs)
	if waitFor > 0 {
		n = sort.Search(len(recs), func(i int) bool { return recs[i].Offset > highestOff })
	}
	if n > 0 {
		last := recs[n-1]
		if prev, ok := committed[k]; !ok || last.Offset+1 > prev {
			if commits[k.t] == nil {
				commits[k.t] = make(map[int32]kgo.EpochOffset)
			}
			commits[k.t][k.p] = kgo.EpochOffset{Epoch: last.LeaderEpoch, Offset: last.Offset + 1}
		}
	}
	if waitFor <= 0 {
		waitFor = 100 * time.Millisecond
	}
	return recs[n:], waitFor
}

func (tc *TierConsumer) reconcileAssigned(ctx context.Context, adm *kadm.Client, assigned map[string][]int32) {
	if adm == nil || len(assigned) == 0 {
		return
	}
	topics := make([]string, 0, len(assigned))
	for t := range assigned {
		topics = append(topics, t)
	}
	lctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ends, err := adm.ListEndOffsets(lctx, topics...)
	if err != nil {
		return
	}
	ends.Each(func(lo kadm.ListedOffset) {
		if lo.Err != nil {
			return
		}
		partField := strconv.FormatInt(int64(lo.Partition), 10)
		raw, gerr := tc.st.RDB.HGet(lctx, protocol.TierOffsetKey(lo.Topic), partField).Result()
		if gerr != nil {
			return
		}
		stored, perr := strconv.ParseInt(raw, 10, 64)
		if perr != nil || stored < lo.Offset {
			return
		}
		_ = tc.st.RDB.HDel(lctx, protocol.TierOffsetKey(lo.Topic), partField).Err()
	})
}
