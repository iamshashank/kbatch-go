package control

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/iamshashank/kbatch-go/kafkabus"
	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/runtimecfg"
	"github.com/iamshashank/kbatch-go/store"
	"github.com/iamshashank/kbatch-go/telemetry"
	"github.com/iamshashank/kbatch-go/worker"
)

var (
	gcZeroInflightScript = redis.NewScript(`
local cur = tonumber(redis.call('HGET', KEYS[1], ARGV[1]) or '')
if cur ~= nil and cur <= 0 then
  return redis.call('HDEL', KEYS[1], ARGV[1])
end
return 0
`)

	gcIdleVTimeScript = redis.NewScript(`
if redis.call('ZSCORE', KEYS[2], ARGV[1]) ~= false then return 0 end
if (tonumber(redis.call('HGET', KEYS[3], ARGV[1]) or '0') or 0) > 0 then return 0 end
if redis.call('LLEN', KEYS[4]) > 0 then return 0 end
local vt = tonumber(redis.call('HGET', KEYS[1], ARGV[1]) or '')
if vt == nil then return 0 end
local floor = tonumber(ARGV[2]) or 0
if vt <= floor then
  return redis.call('HDEL', KEYS[1], ARGV[1])
end
return 0
`)
)

// GCIdleFairTenantsOnce incrementally prunes idle tenants from WFQ hashes via non-blocking HSCAN
// so Redis memory stays strictly bounded even in 24/7 clusters where the WFQ ring is never empty.
func GCIdleFairTenantsOnce(ctx context.Context, st *store.Store) (int, error) {
	cleaned := 0
	for _, lane := range []string{protocol.FairTime, protocol.FairThroughput} {
		infKey := protocol.FairTenantInflightKey(lane)
		var cursor uint64
		for page := 0; page < 5; page++ {
			kvs, next, err := st.RDB.HScan(ctx, infKey, cursor, "*", 200).Result()
			if err != nil {
				return cleaned, err
			}
			for i := 0; i+1 < len(kvs); i += 2 {
				if v, perr := strconv.ParseInt(kvs[i+1], 10, 64); perr == nil && v <= 0 {
					n, _ := gcZeroInflightScript.Run(ctx, st.RDB, []string{infKey}, kvs[i]).Int64()
					cleaned += int(n)
				}
			}
			cursor = next
			if cursor == 0 {
				break
			}
		}
	}

	infTimeKey := protocol.FairTenantInflightKey(protocol.FairTime)
	for _, rt := range []string{protocol.RuntimeGo, protocol.RuntimeRuby} {
		ringKey := protocol.FairRingKey(protocol.FairTime, rt)
		vtKey := protocol.FairVTimeKey(protocol.FairTime, rt)
		top, err := st.RDB.ZRangeWithScores(ctx, ringKey, 0, 0).Result()
		if err != nil || len(top) == 0 {
			continue
		}
		floorVT := top[0].Score
		floorStr := strconv.FormatFloat(floorVT, 'f', -1, 64)

		var cursor uint64
		for page := 0; page < 5; page++ {
			kvs, next, err := st.RDB.HScan(ctx, vtKey, cursor, "*", 200).Result()
			if err != nil {
				return cleaned, err
			}
			for i := 0; i+1 < len(kvs); i += 2 {
				tnt := kvs[i]
				vt, perr := strconv.ParseFloat(kvs[i+1], 64)
				if perr != nil || vt > floorVT {
					continue
				}
				readyKey := protocol.FairReadyKey(protocol.FairTime, rt, tnt)
				n, _ := gcIdleVTimeScript.Run(ctx, st.RDB, []string{vtKey, ringKey, infTimeKey, readyKey}, tnt, floorStr).Int64()
				cleaned += int(n)
			}
			cursor = next
			if cursor == 0 {
				break
			}
		}
	}
	return cleaned, nil
}

// ReclaimOrphanedLeasesOnce sweeps expired worker leases (from OOMKilled / crashed worker pods),
// fences off the dead worker, and routes each job to retry (if attempts remain) or DLT + batch failbit.
func ReclaimOrphanedLeasesOnce(ctx context.Context, st *store.Store, limit int) (int, error) {
	expired, err := st.ClaimExpiredLeases(ctx, 30*time.Second, limit)
	if err != nil || len(expired) == 0 {
		return 0, err
	}

	acks := make([]store.AckItem, 0, len(expired))
	nowMS := time.Now().UnixMilli()

	for _, item := range expired {
		env, uerr := protocol.UnmarshalEnvelope(item.Payload)
		if uerr != nil {
			dltBytes, _ := json.Marshal(protocol.DLTRecord{
				ID:           item.JobID,
				Reason:       "orphaned_corrupt",
				FailedAtMS:   nowMS,
				ErrorClass:   "OrphanReclaimError",
				ErrorMessage: uerr.Error(),
			})
			acks = append(acks, store.AckItem{
				JobID:         item.JobID,
				Fence:         item.NewFence,
				Status:        "dlt",
				UniqHexFP:     item.UniqHexFP,
				OutboxPayload: dltBytes,
				BatchID:       item.BatchID,
				BatchSeq:      item.BatchSeq,
			})
			continue
		}

		env.ID = item.JobID
		nextAttempt := env.Attempt + 1
		if nextAttempt <= env.MaxAttempts {
			retryEnv := *env
			retryEnv.Attempt = nextAttempt
			retryEnv.RunAtMS = time.Now().Add(worker.ComputeBackoff(nextAttempt)).UnixMilli()
			retryEnv.LastError = "worker lease expired (pod crash or stall)"
			retryEnv.LastErrCls = "LeaseExpiredError"
			retryBytes, _ := retryEnv.MarshalJSONBytes()

			acks = append(acks, store.AckItem{
				JobID:         env.ID,
				Fence:         item.NewFence,
				Status:        "retry",
				UniqHexFP:     env.UniqFP,
				UniqMode:      env.UniqMode,
				OutboxPayload: retryBytes,
				BatchID:       env.BatchID,
				BatchSeq:      env.BatchSeq,
			})
		} else {
			dltBytes, _ := json.Marshal(protocol.DLTRecord{
				ID:           env.ID,
				Reason:       "orphaned_exhausted",
				FailedAtMS:   nowMS,
				ErrorClass:   "LeaseExpiredError",
				ErrorMessage: "worker lease expired and max_attempts exhausted",
				Envelope:     env,
			})
			acks = append(acks, store.AckItem{
				JobID:         env.ID,
				Fence:         item.NewFence,
				Status:        "dlt",
				UniqHexFP:     env.UniqFP,
				UniqMode:      env.UniqMode,
				OutboxPayload: dltBytes,
				BatchID:       env.BatchID,
				BatchSeq:      env.BatchSeq,
			})
		}
	}

	if _, err := st.AckBatch(ctx, acks); err != nil {
		return 0, err
	}
	if st.Rec != nil {
		st.Rec.IncCounter(telemetry.MetricLeasesReclaimed, int64(len(acks)), nil)
		st.Rec.Log(ctx, "count", len(acks)).Warn("reclaimed expired worker leases")
	}
	return len(acks), nil
}

// EvaluateTenantGuardOnce inspects sliding 5-minute per-tenant error rates in kb:tguard:min:*
// and automatically throttles weight or pauses failing tenants (previously Ruby-only in v1!).
func EvaluateTenantGuardOnce(ctx context.Context, st *store.Store, rec *telemetry.Recorder, now time.Time) error {
	cfgMap, err := st.RDB.HGetAll(ctx, protocol.KeyCfgTenantGuard).Result()
	if err != nil || len(cfgMap) == 0 {
		return err
	}
	if cfgMap["enabled"] != "true" && cfgMap["enabled"] != "1" {
		return nil
	}

	minSamples, _ := strconv.ParseInt(cfgMap["min_samples"], 10, 64)
	if minSamples <= 0 {
		minSamples = 20
	}
	threshold, _ := strconv.ParseFloat(cfgMap["error_rate_threshold"], 64)
	if threshold <= 0 {
		threshold = 0.5 // 50% error rate
	}
	action := cfgMap["action"]
	if action == "" {
		action = "throttle"
	}

	curMin := now.Unix() / 60
	totals := make(map[string]int64)
	errs := make(map[string]int64)

	for m := curMin - 4; m <= curMin; m++ {
		bucket, berr := st.RDB.HGetAll(ctx, protocol.TenantStatsBucketKey(m)).Result()
		if berr != nil {
			continue
		}
		for k, vStr := range bucket {
			v, _ := strconv.ParseInt(vStr, 10, 64)
			if strings.HasSuffix(k, ":tot") {
				totals[strings.TrimSuffix(k, ":tot")] += v
			} else if strings.HasSuffix(k, ":err") {
				errs[strings.TrimSuffix(k, ":err")] += v
			}
		}
	}

	changed := false
	for tnt, tot := range totals {
		if tot < minSamples {
			continue
		}
		errRate := float64(errs[tnt]) / float64(tot)
		if errRate >= threshold {
			mitigated := false
			if action == "pause" {
				added, _ := st.RDB.SAdd(ctx, protocol.KeyCfgPausedTenants, tnt).Result()
				mitigated = added > 0
			} else {
				cur, _ := st.RDB.HGet(ctx, protocol.KeyCfgTenantWeights, tnt).Result()
				if cur != "0.1" {
					mitigated = st.RDB.HSet(ctx, protocol.KeyCfgTenantWeights, tnt, "0.1").Err() == nil
				}
			}
			if !mitigated {
				continue
			}
			changed = true
			alertJSON, _ := json.Marshal(map[string]interface{}{
				"type":       "tenant_guard_mitigated",
				"tenant_id":  tnt,
				"action":     action,
				"error_rate": errRate,
				"samples":    tot,
				"at_ms":      now.UnixMilli(),
			})
			_ = st.RDB.LPush(ctx, protocol.KeyViewAlerts, string(alertJSON)).Err()
			_ = st.RDB.LTrim(ctx, protocol.KeyViewAlerts, 0, 199).Err()
			if rec != nil {
				rec.IncCounter(telemetry.MetricTenantThrottled, 1, map[string]string{"action": action})
			}
		}
	}

	if changed {
		_ = st.RDB.Publish(ctx, protocol.ChannelConfigChanged, "tenant_guard").Err()
	}
	return nil
}

// ProcessOpsCommandOnce executes one UI command pushed by KBatch::Web into kb:ops:commands.
func ProcessOpsCommandOnce(ctx context.Context, st *store.Store, watcher *runtimecfg.Watcher, fetcher kafkabus.OffsetFetcher) (bool, error) {
	raw, err := st.RDB.LPop(ctx, protocol.KeyOpsCommands).Result()
	if err != nil || raw == "" {
		return false, nil
	}
	var cmd protocol.OpsCommand
	if err := json.Unmarshal([]byte(raw), &cmd); err != nil {
		return true, nil
	}

	result := map[string]interface{}{"id": cmd.ID, "op": cmd.Op, "ok": true, "at_ms": time.Now().UnixMilli()}

	switch cmd.Op {
	case "replay_dlt":
		replayed := 0
		for _, id := range cmd.IDs {
			itemRaw, gerr := st.RDB.HGet(ctx, protocol.KeyViewDLTHash, id).Result()
			if gerr != nil || itemRaw == "" {
				continue
			}
			var dlt protocol.DLTRecord
			if json.Unmarshal([]byte(itemRaw), &dlt) != nil {
				continue
			}
			env := dlt.Envelope
			if (env == nil || dlt.ArgsTruncated) && fetcher != nil {
				m, ferr := fetcher.FetchExactOffsets(ctx, protocol.TopicDeadLetter, map[int32][]int64{
					dlt.KafkaPartition: {dlt.KafkaOffset},
				})
				if ferr == nil {
					if fullRaw, ok := m.Found[[2]int64{int64(dlt.KafkaPartition), dlt.KafkaOffset}]; ok {
						var fullDLT protocol.DLTRecord
						if json.Unmarshal(fullRaw, &fullDLT) == nil && fullDLT.Envelope != nil {
							env = fullDLT.Envelope
						}
					}
				}
			}
			if env == nil {
				continue
			}
			env.Attempt = 0
			env.RunAtMS = 0
			env.HopAtMS = 0
			env.LastError = ""
			env.LastErrCls = ""
			envBytes, merr := env.MarshalJSONBytes()
			if merr != nil {
				continue
			}
			// Index removal and re-enqueue are one MULTI so a crash cannot drop the job from both.
			_, terr := st.RDB.TxPipelined(ctx, func(p redis.Pipeliner) error {
				p.RPush(ctx, protocol.KeyOutboxCallbacks, string(envBytes))
				p.ZRem(ctx, protocol.KeyViewDLTZSet, id)
				p.HDel(ctx, protocol.KeyViewDLTHash, id)
				return nil
			})
			if terr == nil {
				replayed++
			}
		}
		result["replayed"] = replayed

	case "delete_dlt":
		for _, id := range cmd.IDs {
			_ = st.RDB.ZRem(ctx, protocol.KeyViewDLTZSet, id).Err()
			_ = st.RDB.HDel(ctx, protocol.KeyViewDLTHash, id).Err()
		}

	case "purge_queue":
		n, perr := PurgeQueue(ctx, st, cmd.Params["queue"], cmd.By)
		result["dead_lettered"] = n
		if perr != nil {
			result["ok"] = false
			result["error"] = perr.Error()
		}

	case "sched_run_now":
		moved := 0
		nowMS := time.Now().UnixMilli()
		for _, member := range cmd.IDs {
			n, _ := st.RDB.ZAddArgs(ctx, protocol.KeySchedPending, redis.ZAddArgs{
				XX: true, Ch: true, Members: []redis.Z{{Score: float64(nowMS), Member: member}},
			}).Result()
			moved += int(n)
		}
		result["moved"] = moved

	case "trigger_cron":
		name := cmd.Params["name"]
		if rawSpec, e := st.RDB.HGet(ctx, protocol.KeyCfgCron, name).Result(); e == nil {
			var sp protocol.CronSpec
			if json.Unmarshal([]byte(rawSpec), &sp) == nil {
				if sp.Name == "" {
					sp.Name = name
				}
				env := buildCronEnvelope(sp, time.Now(), watcher)
				env.ID = fmt.Sprintf("cron:manual:%s:%d", sp.Name, time.Now().UnixMilli())
				if b, merr := env.MarshalJSONBytes(); merr == nil {
					_ = st.RDB.RPush(ctx, protocol.KeyOutboxCallbacks, string(b)).Err()
				}
			}
		}

	case "reset_vtime":
		tnt := cmd.Params["tenant_id"]
		for _, lane := range []string{protocol.FairTime, protocol.FairThroughput} {
			for _, rt := range []string{protocol.RuntimeGo, protocol.RuntimeRuby} {
				if tnt == "" {
					_ = st.RDB.Del(ctx, protocol.FairVTimeKey(lane, rt)).Err()
				} else {
					_ = st.RDB.HDel(ctx, protocol.FairVTimeKey(lane, rt), tnt).Err()
				}
			}
		}

	case "cancel_batch":
		bid := cmd.Params["batch_id"]
		if bid != "" {
			cancelled, _ := st.CancelBatch(ctx, bid)
			result["cancelled"] = cancelled
		}

	case "delete_batch":
		bid := cmd.Params["batch_id"]
		if bid != "" {
			deleted, _ := st.DeleteBatch(ctx, bid, "")
			result["deleted"] = deleted
		}

	case "cancel_scheduled":
		cancelled, cerr := CancelScheduledPointers(ctx, st, fetcher, cmd.IDs, cmd.By)
		result["cancelled"] = cancelled
		if cerr != nil {
			result["ok"] = false
			result["error"] = cerr.Error()
		}
	}

	resBytes, _ := json.Marshal(result)
	if cmd.ID != "" {
		_ = st.RDB.Set(ctx, protocol.KeyOpsResultPrefix+cmd.ID, string(resBytes), 5*time.Minute).Err()
	}
	audit, _ := json.Marshal(map[string]interface{}{
		"id": cmd.ID, "op": cmd.Op, "params": cmd.Params, "ids": len(cmd.IDs), "by": cmd.By,
		"requested_ms": cmd.CreatedAtMS, "result": result,
	})
	_, _ = st.RDB.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.LPush(ctx, protocol.KeyAuditLog, string(audit))
		p.LTrim(ctx, protocol.KeyAuditLog, 0, 999)
		return nil
	})
	return true, nil
}

// WriteUISnapshots aggregates live Redis & worker state into kb:view:overview and kb:view:tenants
// so KBatch::Web (Ruby) renders the entire console with fast O(1) Redis reads and zero Kafka sockets.
func WriteUISnapshots(ctx context.Context, st *store.Store, podID string) error {
	nowMS := time.Now().UnixMilli()

	descs, err := st.RDB.SMembers(ctx, protocol.KeyActiveQueuesSet).Result()
	if err != nil {
		return err
	}
	queueDepths := make(map[string]int64, len(descs))
	var readyTotal int64
	for _, d := range descs {
		n, _ := st.RDB.LLen(ctx, protocol.ReadyQueueKeyFromDesc(d)).Result()
		queueDepths[d] = n
		readyTotal += n
	}

	// Per-tenant WFQ ready lists: "<lane>:<rt>:<tenant>" -> depth.
	fairDepths := make(map[string]int64)
	for _, lane := range []string{protocol.FairTime, protocol.FairThroughput} {
		for _, rt := range []string{protocol.RuntimeGo, protocol.RuntimeRuby} {
			prefix := protocol.FairReadyPrefix(lane, rt)
			iter := st.RDB.Scan(ctx, 0, prefix+"*", 500).Iterator()
			for iter.Next(ctx) {
				n, _ := st.RDB.LLen(ctx, iter.Val()).Result()
				if n > 0 {
					fairDepths[lane+":"+rt+":"+strings.TrimPrefix(iter.Val(), prefix)] = n
					readyTotal += n
				}
			}
		}
	}

	outboxDepths := make(map[string]int64, len(Outboxes))
	for _, ob := range Outboxes {
		n, _ := st.RDB.LLen(ctx, ob).Result()
		iter := st.RDB.Scan(ctx, 0, ob+":proc:*", 200).Iterator()
		for iter.Next(ctx) {
			p, _ := st.RDB.LLen(ctx, iter.Val()).Result()
			n += p
		}
		outboxDepths[strings.TrimPrefix(ob, "kb:outbox:")] = n
	}

	inflightCount, _ := st.RDB.ZCard(ctx, protocol.KeyLeasesZSet).Result()
	schedPending, _ := st.RDB.ZCard(ctx, protocol.KeySchedPending).Result()
	schedInflight, _ := st.RDB.ZCard(ctx, protocol.KeySchedInflight).Result()
	var tierRetries, tierSched int64
	if lagRaw, lerr := st.RDB.Get(ctx, protocol.KeyViewLag).Result(); lerr == nil && lagRaw != "" {
		var lagObj map[string]interface{}
		if json.Unmarshal([]byte(lagRaw), &lagObj) == nil {
			if v, ok := lagObj["retry_tier_lag"].(float64); ok {
				tierRetries = int64(v)
			}
			if v, ok := lagObj["sched_tier_lag"].(float64); ok {
				tierSched = int64(v)
			}
		}
	}
	schedTotal := schedPending + schedInflight + tierRetries + tierSched
	dltCount, _ := st.RDB.ZCard(ctx, protocol.KeyViewDLTZSet).Result()
	batchCounts, _ := st.RDB.HGetAll(ctx, protocol.KeyBatchCounts).Result()

	workers := scanLiveJSON(ctx, st, protocol.KeyLiveWorkerPrefix)
	controls := scanLiveJSON(ctx, st, protocol.KeyLiveControlPrefix)

	curMin := time.Now().Unix() / 60
	perfCur, _ := st.RDB.HGetAll(ctx, protocol.PerfMinuteKey(curMin)).Result()
	perfPrev, _ := st.RDB.HGetAll(ctx, protocol.PerfMinuteKey(curMin-1)).Result()

	if rec := st.Rec; rec != nil {
		exportQueueGauges(ctx, st, rec, descs, queueDepths)
		exportWorkerGauges(rec, workers)
		exportClusterStats(ctx, st, rec)
		rec.SetGauge(telemetry.MetricPipelineReadyDepth, float64(readyTotal), nil)
		rec.SetGauge(telemetry.MetricPipelineInflight, float64(inflightCount), nil)
		rec.SetGauge(telemetry.MetricPipelineScheduled, float64(schedTotal), nil)
		rec.SetGauge(telemetry.MetricPipelineRetriesTiered, float64(tierRetries), nil)
		rec.SetGauge(telemetry.MetricPipelineSchedTiered, float64(tierSched), nil)
		rec.SetGauge(telemetry.MetricPipelineDLTIndexed, float64(dltCount), nil)
		rec.SetGauge(telemetry.MetricPipelineWorkersLive, float64(len(workers)), nil)
		running, _ := strconv.ParseFloat(batchCounts["running"], 64)
		rec.SetGauge(telemetry.MetricPipelineBatchesRunning, running, nil)
		for name, n := range outboxDepths {
			rec.SetGauge(telemetry.MetricPipelineOutboxDepth, float64(n), map[string]string{"outbox": name})
		}
	}

	overview := map[string]interface{}{
		"updated_ms":      nowMS,
		"control_pod":     podID,
		"control_pods":    controls,
		"queue_depths":    queueDepths,
		"fair_depths":     fairDepths,
		"ready_total":     readyTotal,
		"outbox_depths":   outboxDepths,
		"inflight_jobs":   inflightCount,
		"scheduled_jobs":  schedTotal,
		"dlt_count":       dltCount,
		"batch_counts":    batchCounts,
		"workers":         workers,
		"perf_current_m":  perfCur,
		"perf_previous_m": perfPrev,
	}
	if b, err := json.Marshal(overview); err == nil {
		_ = st.RDB.Set(ctx, protocol.KeyViewOverview, string(b), 30*time.Second).Err()
	}

	// Tenant fairness snapshot
	weights, _ := st.RDB.HGetAll(ctx, protocol.KeyCfgTenantWeights).Result()
	caps, _ := st.RDB.HGetAll(ctx, protocol.KeyCfgTenantCaps).Result()
	pausedT, _ := st.RDB.SMembers(ctx, protocol.KeyCfgPausedTenants).Result()
	timeInf, _ := st.RDB.HGetAll(ctx, protocol.FairTenantInflightKey(protocol.FairTime)).Result()
	tpInf, _ := st.RDB.HGetAll(ctx, protocol.FairTenantInflightKey(protocol.FairThroughput)).Result()
	vtGoTime, _ := st.RDB.HGetAll(ctx, protocol.FairVTimeKey(protocol.FairTime, protocol.RuntimeGo)).Result()
	vtRubyTime, _ := st.RDB.HGetAll(ctx, protocol.FairVTimeKey(protocol.FairTime, protocol.RuntimeRuby)).Result()

	tSnap := map[string]interface{}{
		"updated_ms":          nowMS,
		"weights":             weights,
		"caps":                caps,
		"paused_tenants":      pausedT,
		"inflight_time":       timeInf,
		"inflight_throughput": tpInf,
		"vtime_go_time":       vtGoTime,
		"vtime_ruby_time":     vtRubyTime,
	}
	if b, err := json.Marshal(tSnap); err == nil {
		_ = st.RDB.Set(ctx, protocol.KeyViewTenants, string(b), 30*time.Second).Err()
	}

	return nil
}

// exportWorkerGauges sums worker heartbeat slots per runtime (covers Go and Ruby pods).
func exportWorkerGauges(rec *telemetry.Recorder, workers []map[string]interface{}) {
	busy := map[string]float64{protocol.RuntimeGo: 0, protocol.RuntimeRuby: 0}
	total := map[string]float64{protocol.RuntimeGo: 0, protocol.RuntimeRuby: 0}
	quiet := map[string]float64{protocol.RuntimeGo: 0, protocol.RuntimeRuby: 0}
	for _, w := range workers {
		rt, _ := w["runtime"].(string)
		if rt == "" {
			continue
		}
		b, _ := w["busy_slots"].(float64)
		t, _ := w["total_slots"].(float64)
		busy[rt] += b
		total[rt] += t
		if q, _ := w["quiet"].(bool); q {
			quiet[rt]++
		}
	}
	for rt := range total {
		tags := map[string]string{"runtime": rt}
		rec.SetGauge(telemetry.MetricPipelineWorkerBusy, busy[rt], tags)
		rec.SetGauge(telemetry.MetricPipelineWorkerTotal, total[rt], tags)
		rec.SetGauge(telemetry.MetricPipelineWorkersQuiet, quiet[rt], tags)
	}
}

var (
	queueGaugeMu   sync.Mutex
	queueGaugeSeen = map[string]struct{}{}
)

// exportQueueGauges publishes ready depth and paused state per queue name. Queues that have
// drained out of the active set are zeroed so Grafana does not show stale depths.
func exportQueueGauges(ctx context.Context, st *store.Store, rec *telemetry.Recorder, descs []string, depths map[string]int64) {
	perQueue := map[string]int64{}
	for _, d := range descs {
		parts := strings.SplitN(d, ":", 3) // "{rt}:{padPrio}:{queue}"
		if len(parts) != 3 {
			continue
		}
		perQueue[parts[2]] += depths[d]
	}
	paused := map[string]bool{}
	if members, err := st.RDB.SMembers(ctx, protocol.KeyCfgPausedQueues).Result(); err == nil {
		for _, q := range members {
			paused[q] = true
			if _, ok := perQueue[q]; !ok {
				perQueue[q] = 0
			}
		}
	}
	queueGaugeMu.Lock()
	defer queueGaugeMu.Unlock()
	for q := range queueGaugeSeen {
		if _, ok := perQueue[q]; !ok {
			perQueue[q] = 0
		}
	}
	for q, n := range perQueue {
		queueGaugeSeen[q] = struct{}{}
		rec.SetGauge(telemetry.MetricPipelineQueueDepth, float64(n), map[string]string{"queue": q})
		p := 0.0
		if paused[q] {
			p = 1
		}
		rec.SetGauge(telemetry.MetricPipelineQueuePaused, p, map[string]string{"queue": q})
	}
}

// exportClusterStats mirrors the cumulative kb:stats:total counters (written by ack_batch.lua for
// every worker runtime) into the Prometheus page, with queue / job_type / status labels.
func exportClusterStats(ctx context.Context, st *store.Store, rec *telemetry.Recorder) {
	all, err := st.RDB.HGetAll(ctx, protocol.KeyStatsTotal).Result()
	if err != nil {
		return
	}
	for field, raw := range all {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			continue
		}
		switch {
		case field == "spooled":
			rec.SetCounterTotal(telemetry.MetricClusterSpooled, n, nil)
		case strings.HasPrefix(field, "q:") || strings.HasPrefix(field, "t:"):
			body := field[2:]
			i := strings.LastIndex(body, ":")
			if i < 0 {
				continue
			}
			name, metric := body[:i], body[i+1:]
			switch {
			case field[0] == 'q' && metric == "dur":
				rec.SetCounterTotal(telemetry.MetricClusterJobDurationMS, n, map[string]string{"queue": name})
			case field[0] == 'q':
				rec.SetCounterTotal(telemetry.MetricClusterJobs, n, map[string]string{"queue": name, "status": metric})
			case metric != "dur":
				rec.SetCounterTotal(telemetry.MetricClusterJobsByType, n, map[string]string{"job_type": name, "status": metric})
			}
		}
	}
}

func scanLiveJSON(ctx context.Context, st *store.Store, prefix string) []map[string]interface{} {
	out := []map[string]interface{}{}
	iter := st.RDB.Scan(ctx, 0, prefix+"*", 200).Iterator()
	for iter.Next(ctx) {
		raw, err := st.RDB.Get(ctx, iter.Val()).Result()
		if err != nil {
			continue
		}
		var m map[string]interface{}
		if json.Unmarshal([]byte(raw), &m) == nil {
			out = append(out, m)
		}
	}
	return out
}

// ConfigBackupSnapshot serializes kb:cfg:* to kbatch.config (compacted Kafka topic) so all cron
// schedules, tenant weights, and queue settings survive even an unpersisted Redis wipe.
type ConfigBackupSnapshot struct {
	SavedAtMS     int64             `json:"saved_at_ms"`
	Handlers      map[string]string `json:"handlers,omitempty"`
	Queues        map[string]string `json:"queues,omitempty"`
	TenantWeights map[string]string `json:"tenant_weights,omitempty"`
	TenantCaps    map[string]string `json:"tenant_caps,omitempty"`
	PausedTenants []string          `json:"paused_tenants,omitempty"`
	PausedQueues  []string          `json:"paused_queues,omitempty"`
	TenantGuard   map[string]string `json:"tenant_guard,omitempty"`
	Cron          map[string]string `json:"cron,omitempty"`
	Cluster       map[string]string `json:"cluster,omitempty"`
}

func BackupConfigToKafka(ctx context.Context, st *store.Store, prod kafkabus.Producer) error {
	snap := ConfigBackupSnapshot{SavedAtMS: time.Now().UnixMilli()}
	snap.Handlers, _ = st.RDB.HGetAll(ctx, protocol.KeyCfgHandlers).Result()
	snap.Queues, _ = st.RDB.HGetAll(ctx, protocol.KeyCfgQueues).Result()
	snap.TenantWeights, _ = st.RDB.HGetAll(ctx, protocol.KeyCfgTenantWeights).Result()
	snap.TenantCaps, _ = st.RDB.HGetAll(ctx, protocol.KeyCfgTenantCaps).Result()
	snap.PausedTenants, _ = st.RDB.SMembers(ctx, protocol.KeyCfgPausedTenants).Result()
	snap.PausedQueues, _ = st.RDB.SMembers(ctx, protocol.KeyCfgPausedQueues).Result()
	snap.TenantGuard, _ = st.RDB.HGetAll(ctx, protocol.KeyCfgTenantGuard).Result()
	snap.Cluster, _ = st.RDB.HGetAll(ctx, protocol.KeyCfgCluster).Result()
	snap.Cron, _ = st.RDB.HGetAll(ctx, protocol.KeyCfgCron).Result()

	b, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	_, err = prod.ProduceBatch(ctx, []*kafkabus.Record{{
		Topic:     protocol.TopicConfig,
		Key:       []byte("kbatch-config-v2"),
		Value:     b,
		Partition: 0,
	}})
	return err
}

func RestoreConfigSnapshot(ctx context.Context, st *store.Store, raw []byte) error {
	var snap ConfigBackupSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return err
	}
	pipe := st.RDB.Pipeline()
	putHash := func(key string, m map[string]string) {
		if len(m) == 0 {
			return
		}
		kv := make([]interface{}, 0, len(m)*2)
		for k, v := range m {
			kv = append(kv, k, v)
		}
		pipe.HSet(ctx, key, kv...)
	}
	putSet := func(key string, s []string) {
		if len(s) == 0 {
			return
		}
		vals := make([]interface{}, len(s))
		for i, v := range s {
			vals[i] = v
		}
		pipe.SAdd(ctx, key, vals...)
	}
	putHash(protocol.KeyCfgHandlers, snap.Handlers)
	putHash(protocol.KeyCfgQueues, snap.Queues)
	putHash(protocol.KeyCfgTenantWeights, snap.TenantWeights)
	putHash(protocol.KeyCfgTenantCaps, snap.TenantCaps)
	putSet(protocol.KeyCfgPausedTenants, snap.PausedTenants)
	putSet(protocol.KeyCfgPausedQueues, snap.PausedQueues)
	putHash(protocol.KeyCfgTenantGuard, snap.TenantGuard)
	putHash(protocol.KeyCfgCluster, snap.Cluster)
	putHash(protocol.KeyCfgCron, snap.Cron)
	_, err := pipe.Exec(ctx)
	return err
}
