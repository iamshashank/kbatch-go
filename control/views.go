package control

import (
	"context"
	"encoding/json"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/store"
)

// MinBacklogRetention is the shortest retention a feeder topic may have: a queue paused (or a
// feeder down) for longer than this loses records to Kafka retention before they reach Redis.
const MinBacklogRetention = 14 * 24 * time.Hour

var (
	feederTopicRe = regexp.MustCompile(FeederTopicsRegex)
	tierTopicRe   = regexp.MustCompile(TierTopicsRegex)
)

type partitionLag struct {
	Partition int32 `json:"partition"`
	Start     int64 `json:"start"`
	End       int64 `json:"end"`
	Committed int64 `json:"committed"`
	Lag       int64 `json:"lag"`
	// Expired counts records that left the log (retention) before the feeder ingested them.
	Expired int64 `json:"expired"`
}

type topicHealth struct {
	Topic             string         `json:"topic"`
	Queue             string         `json:"queue,omitempty"`
	Partitions        int            `json:"partitions"`
	ReplicationFactor int            `json:"replication_factor"`
	UnderReplicated   int            `json:"under_replicated"`
	RetentionMS       int64          `json:"retention_ms"`
	MinISR            int            `json:"min_insync_replicas"`
	Lag               int64          `json:"lag"`
	Expired           int64          `json:"expired"`
	PartitionLag      []partitionLag `json:"partition_lag"`
	Warnings          []string       `json:"warnings,omitempty"`
}

// KafkaViewer refreshes kb:view:lag and applies the topic retention guard.
type KafkaViewer struct {
	Adm         *kadm.Client
	Group       string
	TierGroup   string
	GuardTopics bool

	guarded     map[string]bool
	alertedLoss map[string]int64
}

func minRetention(topic string) time.Duration {
	if topic == protocol.TopicDelayed || protocol.IsSchedTierTopic(topic) {
		return 30 * 24 * time.Hour // 14d schedule horizon + 24h max retry backoff, with margin
	}
	return MinBacklogRetention
}

func (v *KafkaViewer) WriteOnce(ctx context.Context, st *store.Store) error {
	if v.guarded == nil {
		v.guarded = map[string]bool{}
		v.alertedLoss = map[string]int64{}
	}
	tds, err := v.Adm.ListTopics(ctx)
	if err != nil {
		return err
	}
	brokers, _ := v.Adm.ListBrokers(ctx)

	var feederTopics, tierTopics, allTopics []string
	for name := range tds {
		switch {
		case feederTopicRe.MatchString(name):
			feederTopics = append(feederTopics, name)
			allTopics = append(allTopics, name)
		case tierTopicRe.MatchString(name):
			tierTopics = append(tierTopics, name)
			allTopics = append(allTopics, name)
		}
	}
	sort.Strings(allTopics)
	if len(allTopics) == 0 {
		return nil
	}

	starts, err := v.Adm.ListStartOffsets(ctx, allTopics...)
	if err != nil {
		return err
	}
	ends, err := v.Adm.ListEndOffsets(ctx, allTopics...)
	if err != nil {
		return err
	}
	var committed kadm.OffsetResponses
	if len(feederTopics) > 0 {
		committed, err = v.Adm.FetchOffsetsForTopics(ctx, v.Group, feederTopics...)
		if err != nil {
			return err
		}
	}
	var tierCommitted kadm.OffsetResponses
	if len(tierTopics) > 0 {
		tg := v.TierGroup
		if tg == "" {
			tg = TierGroupName(v.Group)
		}
		tierCommitted, err = v.Adm.FetchOffsetsForTopics(ctx, tg, tierTopics...)
		if err != nil {
			return err
		}
	}
	cfgs, _ := v.Adm.DescribeTopicConfigs(ctx, allTopics...)
	cfgOf := map[string]map[string]string{}
	for _, rc := range cfgs {
		m := map[string]string{}
		for _, c := range rc.Configs {
			if c.Value != nil {
				m[c.Key] = *c.Value
			}
		}
		cfgOf[rc.Name] = m
	}

	out := make([]topicHealth, 0, len(allTopics))
	var totalLag, retryTierLag, schedTierLag, totalExpired int64
	for _, name := range allTopics {
		isTier := tierTopicRe.MatchString(name)
		td := tds[name]
		th := topicHealth{Topic: name, Partitions: len(td.Partitions)}
		if strings.HasPrefix(name, "kbatch.jobs.") {
			th.Queue = strings.TrimPrefix(name, "kbatch.jobs.")
		}
		for _, p := range td.Partitions {
			if len(p.Replicas) > th.ReplicationFactor {
				th.ReplicationFactor = len(p.Replicas)
			}
			if len(p.ISR) < len(p.Replicas) {
				th.UnderReplicated++
			}
			pl := partitionLag{Partition: p.Partition, Committed: -1}
			if o, ok := starts.Lookup(name, p.Partition); ok && o.Err == nil {
				pl.Start = o.Offset
			}
			if o, ok := ends.Lookup(name, p.Partition); ok && o.Err == nil {
				pl.End = o.Offset
			}
			srcCommitted := committed
			if isTier {
				srcCommitted = tierCommitted
			}
			if srcCommitted != nil {
				if o, ok := srcCommitted.Lookup(name, p.Partition); ok && o.Err == nil && o.At >= 0 {
					pl.Committed = o.At
				}
			}
			from := pl.Committed
			if from < 0 {
				from = pl.Start
			}
			if from < pl.Start {
				pl.Expired = pl.Start - from
				from = pl.Start
			}
			if pl.End > from {
				pl.Lag = pl.End - from
			}
			th.Lag += pl.Lag
			th.Expired += pl.Expired
			th.PartitionLag = append(th.PartitionLag, pl)
		}
		sort.Slice(th.PartitionLag, func(i, j int) bool { return th.PartitionLag[i].Partition < th.PartitionLag[j].Partition })

		c := cfgOf[name]
		th.RetentionMS, _ = strconv.ParseInt(c["retention.ms"], 10, 64)
		th.MinISR, _ = strconv.Atoi(c["min.insync.replicas"])
		want := minRetention(name).Milliseconds()
		if th.RetentionMS >= 0 && th.RetentionMS < want {
			if v.GuardTopics && !v.guarded[name] {
				val := strconv.FormatInt(want, 10)
				_, aerr := v.Adm.AlterTopicConfigs(ctx, []kadm.AlterConfig{{Op: kadm.SetConfig, Name: "retention.ms", Value: &val}}, name)
				if aerr == nil {
					v.guarded[name] = true
					pushAlertOnce(ctx, st, "retention:"+name+":"+val, map[string]interface{}{"type": "topic_retention_raised", "topic": name, "from_ms": th.RetentionMS, "to_ms": want})
				}
			}
			th.Warnings = append(th.Warnings, "retention shorter than "+minRetention(name).String()+": a long pause or outage can age out unprocessed jobs")
		}
		if len(brokers) >= 3 && th.ReplicationFactor < 3 {
			th.Warnings = append(th.Warnings, "replication factor below 3: a single broker loss can lose acknowledged jobs")
		}
		if th.ReplicationFactor >= 2 && th.MinISR < 2 {
			th.Warnings = append(th.Warnings, "min.insync.replicas < 2: acks=all does not guarantee a second copy")
		}
		if th.UnderReplicated > 0 {
			th.Warnings = append(th.Warnings, strconv.Itoa(th.UnderReplicated)+" under-replicated partitions")
		}
		if th.Expired > 0 {
			th.Warnings = append(th.Warnings, strconv.FormatInt(th.Expired, 10)+" records expired from Kafka before ingestion")
			if v.alertedLoss[name] != th.Expired {
				v.alertedLoss[name] = th.Expired
				pushAlertOnce(ctx, st, "expired:"+name+":"+strconv.FormatInt(th.Expired, 10), map[string]interface{}{"type": "records_expired_before_ingest", "topic": name, "count": th.Expired})
			}
		}
		switch {
		case protocol.IsRetryTierTopic(name):
			retryTierLag += th.Lag
		case protocol.IsSchedTierTopic(name):
			schedTierLag += th.Lag
		default:
			totalLag += th.Lag
		}
		totalExpired += th.Expired
		out = append(out, th)
	}

	b, _ := json.Marshal(map[string]interface{}{
		"captured_at_ms": time.Now().UnixMilli(),
		"group":          v.Group,
		"tier_group":     TierGroupName(v.Group),
		"brokers":        len(brokers),
		"total_lag":      totalLag,
		"retry_tier_lag": retryTierLag,
		"sched_tier_lag": schedTierLag,
		"total_expired":  totalExpired,
		"topics":         out,
	})
	return st.RDB.Set(ctx, protocol.KeyViewLag, string(b), 2*time.Minute).Err()
}

func pushAlert(ctx context.Context, st *store.Store, ev map[string]interface{}) {
	ev["at_ms"] = time.Now().UnixMilli()
	b, _ := json.Marshal(ev)
	_, _ = st.RDB.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.LPush(ctx, protocol.KeyViewAlerts, string(b))
		p.LTrim(ctx, protocol.KeyViewAlerts, 0, 199)
		return nil
	})
}

// pushAlertOnce dedupes an alert across control pods, which all observe the same cluster.
func pushAlertOnce(ctx context.Context, st *store.Store, key string, ev map[string]interface{}) {
	if ok, err := st.RDB.SetNX(ctx, protocol.KeyAlertOncePrefix+key, 1, 24*time.Hour).Result(); err == nil && !ok {
		return
	}
	pushAlert(ctx, st, ev)
}

const (
	busyScanCap  = 20000
	busyListSize = 500
)

var busyFields = []string{"id", "q", "rt", "lane", "tnt", "wid", "type", "att", "max_att", "chk_at", "bid"}

// WriteBusyView snapshots the jobs currently leased by workers into kb:view:busy: the
// longest-running ones in full plus per-queue / per-worker / per-type counts.
func WriteBusyView(ctx context.Context, st *store.Store) error {
	leases, err := st.RDB.ZRangeWithScores(ctx, protocol.KeyLeasesZSet, 0, busyScanCap-1).Result()
	if err != nil {
		return err
	}
	total, _ := st.RDB.ZCard(ctx, protocol.KeyLeasesZSet).Result()
	cmds := make([]*redis.SliceCmd, len(leases))
	_, _ = st.RDB.Pipelined(ctx, func(p redis.Pipeliner) error {
		for i, z := range leases {
			cmds[i] = p.HMGet(ctx, protocol.KeyInflightPrefix+z.Member.(string), busyFields...)
		}
		return nil
	})
	nowMS := time.Now().UnixMilli()
	byQueue, byWorker, byType := map[string]int{}, map[string]int{}, map[string]int{}
	jobs := make([]map[string]interface{}, 0, len(leases))
	for i, c := range cmds {
		vals, err := c.Result()
		if err != nil {
			continue
		}
		j := make(map[string]interface{}, len(busyFields)+1)
		for k, f := range busyFields {
			if s, ok := vals[k].(string); ok {
				j[f] = s
			}
		}
		if j["id"] == nil {
			continue
		}
		j["lease_expires_ms"] = int64(leases[i].Score)
		if s, _ := j["chk_at"].(string); s != "" {
			at, _ := strconv.ParseInt(s, 10, 64)
			j["running_ms"] = nowMS - at
		}
		q, _ := j["q"].(string)
		if lane, _ := j["lane"].(string); lane != "" {
			q = "fair:" + lane
		}
		byQueue[q]++
		if w, _ := j["wid"].(string); w != "" {
			byWorker[w]++
		}
		if t, _ := j["type"].(string); t != "" {
			byType[t]++
		}
		jobs = append(jobs, j)
	}
	sort.Slice(jobs, func(a, b int) bool {
		ra, _ := jobs[a]["running_ms"].(int64)
		rb, _ := jobs[b]["running_ms"].(int64)
		return ra > rb
	})
	if len(jobs) > busyListSize {
		jobs = jobs[:busyListSize]
	}
	b, _ := json.Marshal(map[string]interface{}{
		"captured_at_ms": nowMS,
		"total":          total,
		"truncated":      total > busyScanCap,
		"by_queue":       byQueue,
		"by_worker":      byWorker,
		"by_type":        byType,
		"jobs":           jobs,
	})
	return st.RDB.Set(ctx, protocol.KeyViewBusy, string(b), time.Minute).Err()
}

// WriteRedisHealth records whether Redis is configured so that it cannot silently drop jobs:
// eviction must be disabled and persistence (AOF) on. Managed Redis that blocks CONFIG falls back
// to INFO, and anything unknown is reported as such rather than assumed safe.
func WriteRedisHealth(ctx context.Context, st *store.Store) error {
	h := map[string]interface{}{"captured_at_ms": time.Now().UnixMilli()}
	var warnings []string

	info, err := st.RDB.Info(ctx, "memory", "persistence", "replication", "server", "clients", "stats").Result()
	if err != nil {
		return err
	}
	kv := map[string]string{}
	for _, line := range strings.Split(info, "\n") {
		if k, v, ok := strings.Cut(strings.TrimSpace(line), ":"); ok {
			kv[k] = v
		}
	}
	for _, k := range []string{"redis_version", "used_memory", "used_memory_human", "maxmemory", "maxmemory_human", "maxmemory_policy",
		"aof_enabled", "aof_last_write_status", "rdb_last_bgsave_status", "role", "connected_slaves", "connected_clients",
		"evicted_keys", "uptime_in_seconds", "instantaneous_ops_per_sec"} {
		if v, ok := kv[k]; ok {
			h[k] = v
		}
	}
	policy := kv["maxmemory_policy"]
	if policy == "" {
		if m, cerr := st.RDB.ConfigGet(ctx, "maxmemory-policy").Result(); cerr == nil {
			policy = m["maxmemory-policy"]
			h["maxmemory_policy"] = policy
		}
	}
	switch {
	case policy == "":
		warnings = append(warnings, "maxmemory-policy unknown (CONFIG/INFO blocked): verify it is noeviction")
	case policy != "noeviction":
		warnings = append(warnings, "maxmemory-policy is "+policy+": Redis may evict queued or in-flight jobs; set noeviction")
	}
	if kv["aof_enabled"] == "0" {
		warnings = append(warnings, "AOF persistence disabled: a Redis restart loses jobs already committed from Kafka")
	}
	if s := kv["aof_last_write_status"]; s != "" && s != "ok" {
		warnings = append(warnings, "AOF last write failed: "+s)
	}
	if ev, _ := strconv.ParseInt(kv["evicted_keys"], 10, 64); ev > 0 {
		warnings = append(warnings, strconv.FormatInt(ev, 10)+" keys evicted since Redis start")
	}
	used, _ := strconv.ParseFloat(kv["used_memory"], 64)
	maxm, _ := strconv.ParseFloat(kv["maxmemory"], 64)
	if maxm > 0 {
		h["memory_used_pct"] = used / maxm * 100
		if used/maxm > 0.85 {
			warnings = append(warnings, "Redis memory above 85% of maxmemory: feeder backpressure imminent")
		}
	}
	h["warnings"] = warnings
	h["ok"] = len(warnings) == 0
	b, _ := json.Marshal(h)
	return st.RDB.Set(ctx, protocol.KeyViewHealth, string(b), 2*time.Minute).Err()
}

const schedScanCap = 50000

// WriteSchedView summarises the delayed/retry wheel into kb:view:sched: per-queue scheduled and
// retry counts (from the pointer metadata), the next due time, and how many are overdue (a
// stalled dispatcher shows up here long before anyone notices late jobs).
func WriteSchedView(ctx context.Context, st *store.Store) error {
	total, err := st.RDB.ZCard(ctx, protocol.KeySchedPending).Result()
	if err != nil {
		return err
	}
	dispatching, _ := st.RDB.ZCard(ctx, protocol.KeySchedInflight).Result()
	nowMS := time.Now().UnixMilli()
	overdue, _ := st.RDB.ZCount(ctx, protocol.KeySchedPending, "-inf", strconv.FormatInt(nowMS-60_000, 10)).Result()
	members, err := st.RDB.ZRangeWithScores(ctx, protocol.KeySchedPending, 0, schedScanCap-1).Result()
	if err != nil {
		return err
	}
	type counts struct {
		Scheduled int64 `json:"scheduled"`
		Retries   int64 `json:"retries"`
	}
	byQueue := map[string]*counts{}
	var retries, nextDue int64
	for i, z := range members {
		if i == 0 {
			nextDue = int64(z.Score)
		}
		m, _ := z.Member.(string)
		_, meta, _ := strings.Cut(m, protocol.SchedMetaSep)
		f := strings.Split(meta, protocol.SchedMetaSep)
		q := "default"
		if len(f) > 1 && f[1] != "" {
			q = f[1]
		}
		c := byQueue[q]
		if c == nil {
			c = &counts{}
			byQueue[q] = c
		}
		if len(f) > 2 && f[2] != "" && f[2] != "0" {
			c.Retries++
			retries++
		} else {
			c.Scheduled++
		}
	}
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
	b, _ := json.Marshal(map[string]interface{}{
		"captured_at_ms":     nowMS,
		"total":              total + tierRetries + tierSched,
		"near_horizon_total": total,
		"dispatching":        dispatching,
		"overdue":            overdue,
		"retries":            retries + tierRetries,
		"tier_retries":       tierRetries,
		"tier_scheduled":     tierSched,
		"next_due_ms":        nextDue,
		"truncated":          total > schedScanCap,
		"by_queue":           byQueue,
	})
	return st.RDB.Set(ctx, protocol.KeyViewSched, string(b), 2*time.Minute).Err()
}
