package control

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/iamshashank/kbatch-go/client"
	"github.com/iamshashank/kbatch-go/kafkabus"
	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/runtimecfg"
	"github.com/iamshashank/kbatch-go/store"
	"github.com/iamshashank/kbatch-go/telemetry"
)

// Outboxes lists every worker outbox the Control Plane flushes to Kafka.
var Outboxes = []string{protocol.KeyOutboxCallbacks, protocol.KeyOutboxDelayed, protocol.KeyOutboxDLT}

const outboxFlushChunk = 200

// FlushOutboxesOnce drains bounded Redis worker outboxes (callbacks, delayed/retries, and DLT)
// and publishes them to Kafka in batches, clearing the pod's processing list only after broker ACK.
func FlushOutboxesOnce(ctx context.Context, st *store.Store, prod kafkabus.Producer, podID string) (int, error) {
	total := 0
	for _, outbox := range Outboxes {
		n, err := flushOutbox(ctx, st, prod, podID, outbox)
		total += n
		if err != nil {
			return total, fmt.Errorf("flush %s: %w", outbox, err)
		}
	}
	return total, nil
}

func flushOutbox(ctx context.Context, st *store.Store, prod kafkabus.Producer, podID, outbox string) (int, error) {
	items, procKey, err := st.DrainOutbox(ctx, outbox, podID, outboxFlushChunk)
	if err != nil || len(items) == 0 {
		return 0, err
	}

	recs := make([]*kafkabus.Record, 0, len(items))
	var dltParsed []protocol.DLTRecord
	var corrupt []string
	for _, raw := range items {
		switch outbox {
		case protocol.KeyOutboxDLT:
			var d protocol.DLTRecord
			_ = json.Unmarshal([]byte(raw), &d)
			key := d.ID
			if key == "" {
				key = "dlt"
			}
			dltParsed = append(dltParsed, d)
			recs = append(recs, &kafkabus.Record{Topic: protocol.TopicDeadLetter, Key: []byte(key), Value: []byte(raw), Partition: -1})
		default:
			env, uerr := protocol.UnmarshalEnvelope([]byte(raw))
			if uerr != nil {
				corrupt = append(corrupt, raw)
				continue
			}
			nowMS := time.Now().UnixMilli()
			var topic string
			val := []byte(raw)
			if outbox == protocol.KeyOutboxCallbacks && env.RunAtMS <= nowMS {
				topic = client.ResolveTargetTopic(env)
			} else {
				if env.RunAtMS <= 0 {
					env.RunAtMS = nowMS + 1000
				}
				topic = protocol.RouteDelayedTopic(env, nowMS)
				if mb, merr := env.MarshalJSONBytes(); merr == nil {
					val = mb
				}
			}
			key := env.ID
			if env.TenantID != "" {
				key = env.TenantID
			}
			recs = append(recs, &kafkabus.Record{Topic: topic, Key: []byte(key), Value: val, Partition: -1})
		}
	}

	// Undecodable callback/retry items become DLT records instead of disappearing.
	for _, raw := range corrupt {
		b, _ := json.Marshal(protocol.DLTRecord{
			ID:           fmt.Sprintf("corrupt-outbox:%d", time.Now().UnixNano()),
			Reason:       "corrupt_record",
			FailedAtMS:   time.Now().UnixMilli(),
			ErrorClass:   "EnvelopeDecodeError",
			ErrorMessage: "undecodable item in " + outbox,
			Source:       outbox,
			Raw:          raw,
		})
		if err := st.RDB.RPush(ctx, protocol.KeyOutboxDLT, string(b)).Err(); err != nil {
			return 0, err
		}
	}

	if len(recs) > 0 {
		outcomes, perr := prod.ProduceBatch(ctx, recs)
		if perr != nil {
			// Items stay in the processing list and are re-sent next pass (at-least-once).
			return 0, perr
		}
		for i, o := range outcomes {
			if outbox == protocol.KeyOutboxDLT && o.Err == nil && dltParsed[i].ID != "" {
				viewRec := dltParsed[i]
				viewRec.KafkaPartition = o.Partition
				viewRec.KafkaOffset = o.Offset
				// Keep Redis kb:view:dlt:items lightweight even when poison payloads are megabytes:
				// the full DLTRecord is already durably on kbatch.dead_letter at (Partition, Offset),
				// and replay_dlt fetches from Kafka whenever ArgsTruncated is set.
				if len(items[i]) > 8192 {
					if viewRec.Envelope != nil {
						envCopy := *viewRec.Envelope
						envCopy.Args = map[string]interface{}{
							"_truncated": "payload >8KiB stored on kbatch.dead_letter; replay reads full record from Kafka",
						}
						viewRec.Envelope = &envCopy
						viewRec.ArgsTruncated = true
					}
					if len(viewRec.Raw) > 2048 {
						viewRec.Raw = viewRec.Raw[:2048]
						viewRec.ArgsTruncated = true
					}
				}
				if verr := st.RecordDLTView(ctx, viewRec, 10000); verr != nil && st.Rec != nil {
					st.Rec.Log(ctx, "dlt_id", viewRec.ID, "err", verr).Warn("dlt archived on kafka but ui index update failed")
				}
			}
		}
	}
	if err := st.ClearOutboxProcessing(ctx, procKey, len(items)); err != nil {
		return 0, err
	}
	if st.Rec != nil {
		st.Rec.IncCounter(telemetry.MetricOutboxFlushed, int64(len(items)), map[string]string{"outbox": strings.TrimPrefix(outbox, "kb:outbox:")})
	}
	return len(items), nil
}

// ReturnOwnOutboxes hands this pod's in-progress outbox items back on graceful shutdown.
func ReturnOwnOutboxes(ctx context.Context, st *store.Store, podID string) (int64, error) {
	var total int64
	for _, outbox := range Outboxes {
		n, err := st.RecoverOutbox(ctx, protocol.OutboxProcessingKey(outbox, podID), outbox)
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

// RecoverOrphanedOutboxes returns processing lists owned by Control pods that are no longer
// heartbeating (crashed, OOM-killed, or restarted with a new pod id) to their outboxes.
func RecoverOrphanedOutboxes(ctx context.Context, st *store.Store, selfPodID string) (int64, error) {
	var total int64
	for _, outbox := range Outboxes {
		prefix := outbox + ":proc:"
		iter := st.RDB.Scan(ctx, 0, prefix+"*", 200).Iterator()
		for iter.Next(ctx) {
			key := iter.Val()
			pod := strings.TrimPrefix(key, prefix)
			if pod == "" || pod == selfPodID {
				continue
			}
			alive, err := st.RDB.Exists(ctx, protocol.KeyLiveControlPrefix+pod).Result()
			if err != nil {
				return total, err
			}
			if alive > 0 {
				continue
			}
			n, err := st.RecoverOutbox(ctx, key, outbox)
			if err != nil {
				return total, err
			}
			if n > 0 && st.Rec != nil {
				st.Rec.IncCounter(telemetry.MetricOutboxRecovered, n, map[string]string{"outbox": strings.TrimPrefix(outbox, "kb:outbox:")})
				st.Rec.Log(ctx, "dead_pod", pod, "outbox", outbox, "items", n).Warn("recovered outbox items from dead control pod")
			}
			total += n
		}
		if err := iter.Err(); err != nil {
			return total, err
		}
	}
	return total, nil
}

// DispatchDueDelayedOnce claims due pointers from kb:sched:pending, seeks full payloads from
// kbatch.delayed, filters cancelled/expired jobs, produces them to their live Kafka topics, and ACKs.
func DispatchDueDelayedOnce(ctx context.Context, st *store.Store, watcher *runtimecfg.Watcher, prod kafkabus.Producer, fetcher kafkabus.OffsetFetcher, batchSize int) (int, error) {
	if batchSize <= 0 {
		batchSize = 200
	}
	members, err := st.ClaimDueScheduled(ctx, 60*time.Second, batchSize)
	if err != nil || len(members) == 0 {
		return 0, err
	}

	type ptrMeta struct {
		member string
		part   int32
		offset int64
		jobID  string
	}
	parsed := make([]ptrMeta, 0, len(members))
	partOffsets := make(map[int32][]int64)
	var invalidMembers []string

	for _, m := range members {
		// format: "part:offset:job_id[\x1fmeta...]"
		parts := strings.SplitN(m, ":", 3)
		if len(parts) != 3 {
			invalidMembers = append(invalidMembers, m)
			continue
		}
		p, e1 := strconv.ParseInt(parts[0], 10, 32)
		off, e2 := strconv.ParseInt(parts[1], 10, 64)
		if e1 != nil || e2 != nil {
			invalidMembers = append(invalidMembers, m)
			continue
		}
		jobID, _, _ := strings.Cut(parts[2], protocol.SchedMetaSep)
		parsed = append(parsed, ptrMeta{member: m, part: int32(p), offset: off, jobID: jobID})
		partOffsets[int32(p)] = append(partOffsets[int32(p)], off)
	}

	if len(invalidMembers) > 0 {
		_ = st.AckScheduledPointers(ctx, invalidMembers)
	}
	if len(parsed) == 0 {
		return 0, nil
	}

	fetched, ferr := fetcher.FetchExactOffsets(ctx, protocol.TopicDelayed, partOffsets)
	if ferr != nil {
		return 0, ferr
	}

	var (
		toProduce   []*kafkabus.Record
		produceAcks []string
		ackMembers  []string
		terminal    []store.AckItem
	)
	nowMS := time.Now().UnixMilli()
	cancelled := 0

	for _, pm := range parsed {
		k := [2]int64{int64(pm.part), pm.offset}
		raw, ok := fetched.Found[k]
		if !ok {
			if fetched.Missing[k] {
				// The payload aged out of kbatch.delayed (retention shorter than the delay) and can
				// never run; surface it as a dead letter instead of retrying forever.
				src := fmt.Sprintf("%s/%d/%d", protocol.TopicDelayed, pm.part, pm.offset)
				b, _ := json.Marshal(protocol.DLTRecord{
					ID:           pm.jobID,
					Reason:       "payload_missing",
					FailedAtMS:   nowMS,
					ErrorClass:   "DelayedPayloadMissing",
					ErrorMessage: "delayed payload no longer on kafka (check kbatch.delayed retention.ms)",
					Source:       src,
				})
				terminal = append(terminal, store.AckItem{JobID: pm.jobID, Status: store.StatusDLTExternal, OutboxPayload: b})
				ackMembers = append(ackMembers, pm.member)
				if st.Rec != nil {
					st.Rec.IncCounter(telemetry.MetricDelayedPayloadMissing, 1, nil)
					st.Rec.Log(ctx, "job_id", pm.jobID, "source", src).Error("delayed payload missing from kafka")
				}
			}
			// Otherwise not visible yet: the inflight pointer lease expires back to pending.
			continue
		}
		env, uerr := protocol.UnmarshalEnvelope(raw)
		if uerr != nil {
			rawStr := string(raw)
			if len(rawStr) > maxRawDLTBytes {
				rawStr = rawStr[:maxRawDLTBytes]
			}
			b, _ := json.Marshal(protocol.DLTRecord{
				ID:           pm.jobID,
				Reason:       "corrupt_record",
				FailedAtMS:   nowMS,
				ErrorClass:   "EnvelopeDecodeError",
				ErrorMessage: uerr.Error(),
				Source:       fmt.Sprintf("%s/%d/%d", protocol.TopicDelayed, pm.part, pm.offset),
				Raw:          rawStr,
			})
			terminal = append(terminal, store.AckItem{JobID: pm.jobID, Status: store.StatusDLTExternal, OutboxPayload: b})
			ackMembers = append(ackMembers, pm.member)
			continue
		}
		if env.ID == "" {
			env.ID = pm.jobID
		}
		if env.BatchID != "" && watcher.IsBatchCancelled(env.BatchID) {
			cancelled++
			ackMembers = append(ackMembers, pm.member)
			continue
		}
		if env.ExpireAtMS > 0 && nowMS > env.ExpireAtMS {
			// Expired before its run time: skipped and settled as a batch success (no DLT entry).
			terminal = append(terminal, store.AckItem{
				JobID:     env.ID,
				Status:    store.StatusExpiredExternal,
				UniqHexFP: env.UniqFP,
				UniqMode:  env.UniqMode,
				BatchID:   env.BatchID,
				BatchSeq:  env.BatchSeq,
			})
			ackMembers = append(ackMembers, pm.member)
			continue
		}

		env.RunAtMS = 0
		env.HopAtMS = 0
		val, _ := env.MarshalJSONBytes()
		key := env.ID
		if env.TenantID != "" {
			key = env.TenantID
		}
		toProduce = append(toProduce, &kafkabus.Record{
			Topic:     client.ResolveTargetTopic(env),
			Key:       []byte(key),
			Value:     val,
			Partition: -1,
		})
		produceAcks = append(produceAcks, pm.member)
	}

	// Terminal outcomes go through ack_batch so batch failbits and uniq locks stay consistent.
	if len(terminal) > 0 {
		if _, err := st.AckBatch(ctx, terminal); err != nil {
			return 0, err
		}
	}

	dispatched := 0
	if len(toProduce) > 0 {
		outcomes, _ := prod.ProduceBatch(ctx, toProduce)
		for i, o := range outcomes {
			if o.Err == nil {
				ackMembers = append(ackMembers, produceAcks[i])
				dispatched++
			}
		}
	}
	if len(ackMembers) > 0 {
		if err := st.AckScheduledPointers(ctx, ackMembers); err != nil {
			return dispatched, err
		}
	}
	if cancelled > 0 {
		st.IncPerf(ctx, "cancelled", int64(cancelled))
	}
	if dispatched > 0 && st.Rec != nil {
		st.Rec.IncCounter(telemetry.MetricDelayedDispatched, int64(dispatched), nil)
	}
	return len(ackMembers), nil
}
