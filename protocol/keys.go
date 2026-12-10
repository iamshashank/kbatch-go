package protocol

import (
	"fmt"
	"strings"
)

const (
	// WireVersion is the canonical envelope schema version shared by Go and Ruby.
	WireVersion = 2

	// Runtime identifiers.
	RuntimeGo   = "go"
	RuntimeRuby = "ruby"

	// Fairness lane identifiers.
	FairNone       = ""
	FairTime       = "time"
	FairThroughput = "throughput"

	// Default queue & priority constants.
	DefaultQueue    = "default"
	CallbacksQueue  = "callbacks"
	UnroutedQueue   = "unrouted"
	DefaultPriority = 50 // lower integer = higher priority (0 = critical, 50 = normal, 100 = low)

	// Uniqueness modes.
	UniqModeUntilExecuted  = "until_executed"
	UniqModeWhileExecuting = "while_executing"

	// MaxQueueNameLen bounds sanitized queue/identifier names to prevent giant Redis keys & illegal Kafka topic names.
	MaxQueueNameLen = 64

	// Kafka topic names & prefixes.
	TopicPrefix         = "kbatch"
	TopicJobsPrefix     = "kbatch.jobs."
	TopicFairTime       = "kbatch.fair.time"
	TopicFairThroughput = "kbatch.fair.throughput"
	TopicFairTimeGo     = "kbatch.fair.time.go"
	TopicFairTimeRuby   = "kbatch.fair.time.ruby"
	TopicFairThruGo     = "kbatch.fair.throughput.go"
	TopicFairThruRuby   = "kbatch.fair.throughput.ruby"
	TopicDelayed        = "kbatch.delayed"
	TopicDeadLetter     = "kbatch.dead_letter"
	TopicConfig         = "kbatch.config"

	// Cascading fixed-step Kafka retry & scheduled delay tier topics (0 Redis bytes while waiting!).
	TopicRetryPrefix = "kbatch.retry."
	TopicRetry15s    = "kbatch.retry.15s"
	TopicRetry2m     = "kbatch.retry.2m"
	TopicRetry15m    = "kbatch.retry.15m"
	TopicRetry2h     = "kbatch.retry.2h"

	TopicSchedPrefix = "kbatch.sched."
	TopicSched2m     = "kbatch.sched.2m"
	TopicSched15m    = "kbatch.sched.15m"
	TopicSched2h     = "kbatch.sched.2h"
	TopicSched24h    = "kbatch.sched.24h"

	// Redis pub/sub channel for sub-100ms live config & batch-cancellation push.
	ChannelConfigChanged = "kb:cfg:changed"

	// Declarative configuration keys (written by Ruby UI / worker boot, read by Go + Workers).
	KeyCfgHandlers      = "kb:cfg:handlers"       // HASH: job_type -> HandlerSpec JSON
	KeyCfgQueues        = "kb:cfg:queues"         // HASH: queue -> QueueConfig JSON
	KeyCfgTenantWeights = "kb:cfg:tenant_weights" // HASH: tenant_id -> float weight
	KeyCfgTenantCaps    = "kb:cfg:tenant_caps"    // HASH: tenant_id -> int max_in_flight
	KeyCfgPausedTenants = "kb:cfg:paused_tenants" // SET: tenant_id
	KeyCfgPausedQueues  = "kb:cfg:paused_queues"  // SET: queue
	KeyCfgTenantGuard   = "kb:cfg:tenant_guard"   // HASH: field -> value / JSON
	KeyCfgCron          = "kb:cfg:cron"           // HASH: name -> CronSpec JSON
	KeyCfgCluster       = "kb:cfg:cluster"        // HASH: param -> value (live UI overrides)
	KeyCfgRateLimits    = "kb:cfg:ratelimits"     // HASH: limiter_name -> JSON rule override

	// Async UI command queue (Ruby UI pushes, Go Control Plane executes).
	KeyOpsCommands     = "kb:ops:commands" // LIST: OpsCommand JSON
	KeyOpsResultPrefix = "kb:ops:result:"  // STRING: kb:ops:result:<cmd_id>
	KeyAlertOncePrefix = "kb:alert:once:"  // STRING per deduped alert (24h)
	KeyAuditLog        = "kb:audit"        // LIST: executed ops commands, newest first (capped 1000)

	// Pre-aggregated UI read views (Go Control writes, Ruby UI reads — zero Kafka in Rails web).
	KeyViewOverview  = "kb:view:overview"   // STRING: OverviewSnapshot JSON
	KeyViewDLTZSet   = "kb:view:dlt:index"  // ZSET: dlt_id scored by failed_at_ms (capped 10k)
	KeyViewDLTHash   = "kb:view:dlt:items"  // HASH: dlt_id -> DLTRecord JSON
	KeyViewCronState = "kb:view:cron_state" // HASH: name -> CronState JSON
	KeyViewTenants   = "kb:view:tenants"    // STRING: TenantSnapshot JSON
	KeyViewAlerts    = "kb:view:alerts"     // LIST: recent alert events (capped 200)
	KeyViewLag       = "kb:view:lag"        // STRING: Kafka backlog + topic health JSON
	KeyViewBusy      = "kb:view:busy"       // STRING: longest-running leased jobs + per-queue counts
	KeyViewHealth    = "kb:view:health"     // STRING: Redis durability / memory health JSON
	KeyViewSched     = "kb:view:sched"      // STRING: delayed/retry wheel summary JSON

	// Execution & lease coordination keys.
	KeyStatsTotal      = "kb:stats:total"   // HASH: cumulative job counters per status / queue / type (never expires)
	KeyActiveQueuesSet = "kb:queues:active" // SET of "{rt}:{padPrio}:{queue}" descriptors
	KeyLeasesZSet      = "kb:leases"        // ZSET: job_id -> lease_expire_ms
	KeyInflightPrefix  = "kb:inflight:"     // HASH: kb:inflight:<job_id> {data, fence, wid, rt, lane, tnt, q}
	KeyFenceSeq        = "kb:fence:seq"     // INT: global monotonic fence counter

	// Zero-Kafka worker outboxes (flushed to Kafka by Go Control Plane).
	KeyOutboxCallbacks = "kb:outbox:callbacks" // LIST: Envelope JSON (callbacks & cron jobs)
	KeyOutboxDelayed   = "kb:outbox:delayed"   // LIST: Envelope JSON (retries & delayed)
	KeyOutboxDLT       = "kb:outbox:dlt"       // LIST: DLTRecord JSON

	// Delayed / Retry pointer wheel (payloads stay on Kafka kbatch.delayed).
	KeySchedPending  = "kb:sched:pending"  // ZSET: "part:offset:job_id" -> run_at_ms
	KeySchedInflight = "kb:sched:inflight" // ZSET: "part:offset:job_id" -> lease_expire_ms

	// Batch keys & indexes.
	KeyBatchCounts     = "kb:b:counts"          // HASH: running, success, complete, cancelled
	KeyBatchIndexAll   = "kb:b:index:all"       // ZSET: bid -> created_at_ms (capped)
	KeyBatchIndexRun   = "kb:b:index:running"   // ZSET: bid -> created_at_ms
	KeyBatchIndexDone  = "kb:b:index:done"      // ZSET: bid -> finished_at_ms
	KeyBatchCancelled  = "kb:b:index:cancelled" // ZSET: bid -> cancelled_at_ms
	KeyReconcilerLock  = "kb:lock:reconciler"   // STRING NX EX
	KeyControlLeadLock = "kb:lock:leader"       // STRING NX EX

	// Compact uniqueness prefix (16 raw binary bytes appended -> 24-byte total key!).
	KeyUniqPrefix = "kb:uniq:"

	// Worker & Control liveness heartbeats.
	KeyLiveWorkerPrefix  = "kb:live:worker:"  // STRING JSON EX 60s
	KeyLiveControlPrefix = "kb:live:control:" // STRING JSON EX 30s
)

// NormalizeRuntime canonicalizes a runtime string to "go" or "ruby" (defaulting to "go").
func NormalizeRuntime(rt string) string {
	if strings.EqualFold(strings.TrimSpace(rt), RuntimeRuby) {
		return RuntimeRuby
	}
	return RuntimeGo
}

// JobsTopic returns the legacy shared Kafka topic name for a logical plain queue.
func JobsTopic(queue string) string {
	q := SanitizeName(queue)
	if q == "" {
		q = DefaultQueue
	}
	return TopicJobsPrefix + q
}

// JobsTopicForRuntime returns a runtime-isolated Kafka topic ("kbatch.jobs.<runtime>.<queue>")
// so a slow runtime can never head-of-line block a fast runtime on the same logical queue.
func JobsTopicForRuntime(queue, runtime string) string {
	q := SanitizeName(queue)
	if q == "" {
		q = DefaultQueue
	}
	return TopicJobsPrefix + NormalizeRuntime(runtime) + "." + q
}

// FairTopic returns the legacy Kafka ingest topic for a WFQ lane ("time" or "throughput").
func FairTopic(lane string) string {
	switch lane {
	case FairTime:
		return TopicFairTime
	case FairThroughput:
		return TopicFairThroughput
	default:
		return ""
	}
}

// FairTopicForRuntime returns a runtime-isolated Kafka ingest topic ("kbatch.fair.<lane>.<runtime>")
// so slow Ruby workers hitting their tenant window cap never pause fast Go workers' partitions.
func FairTopicForRuntime(lane, runtime string) string {
	base := FairTopic(lane)
	if base == "" {
		return ""
	}
	return base + "." + NormalizeRuntime(runtime)
}

// IsFairTopic reports whether topic is a legacy or runtime-isolated WFQ fair topic,
// returning the lane ("time" or "throughput") and true when matched.
func IsFairTopic(topic string) (string, bool) {
	switch topic {
	case TopicFairTime, TopicFairTimeGo, TopicFairTimeRuby:
		return FairTime, true
	case TopicFairThroughput, TopicFairThruGo, TopicFairThruRuby:
		return FairThroughput, true
	default:
		return "", false
	}
}

// QueueFromJobsTopic extracts the logical queue name from either "kbatch.jobs.<rt>.<q>" or "kbatch.jobs.<q>".
func QueueFromJobsTopic(topic string) string {
	rest := strings.TrimPrefix(topic, TopicJobsPrefix)
	if strings.HasPrefix(rest, RuntimeGo+".") {
		return strings.TrimPrefix(rest, RuntimeGo+".")
	}
	if strings.HasPrefix(rest, RuntimeRuby+".") {
		return strings.TrimPrefix(rest, RuntimeRuby+".")
	}
	return rest
}

// FeederOffsetKey tracks the highest ingested Kafka offset per partition for idempotent replay.
func FeederOffsetKey(topic string) string {
	return "kb:feeder:off:" + topic
}

// TierOffsetKey tracks the highest processed Kafka offset per partition on cascading delay tier topics.
func TierOffsetKey(topic string) string {
	return "kb:tier:off:" + topic
}

// DelayTier defines one fixed-step Kafka delay topic in the cascading timing wheel.
type DelayTier struct {
	Topic  string
	StepMS int64
}

// RetryTiers lists retry delay topics from largest to smallest step.
var RetryTiers = []DelayTier{
	{Topic: TopicRetry2h, StepMS: 2 * 3600 * 1000},
	{Topic: TopicRetry15m, StepMS: 15 * 60 * 1000},
	{Topic: TopicRetry2m, StepMS: 2 * 60 * 1000},
	{Topic: TopicRetry15s, StepMS: 15 * 1000},
}

// SchedTiers lists scheduled delay topics from largest to smallest step.
var SchedTiers = []DelayTier{
	{Topic: TopicSched24h, StepMS: 24 * 3600 * 1000},
	{Topic: TopicSched2h, StepMS: 2 * 3600 * 1000},
	{Topic: TopicSched15m, StepMS: 15 * 60 * 1000},
	{Topic: TopicSched2m, StepMS: 2 * 60 * 1000},
}

// TierStepMS returns the fixed hop duration in ms for a tier topic, or 0 if topic is not a tier topic.
func TierStepMS(topic string) int64 {
	for _, t := range RetryTiers {
		if t.Topic == topic {
			return t.StepMS
		}
	}
	for _, t := range SchedTiers {
		if t.Topic == topic {
			return t.StepMS
		}
	}
	return 0
}

// IsRetryTierTopic reports whether topic is one of the kbatch.retry.* tier topics.
func IsRetryTierTopic(topic string) bool {
	return strings.HasPrefix(topic, TopicRetryPrefix) && TierStepMS(topic) > 0
}

// IsSchedTierTopic reports whether topic is one of the kbatch.sched.* tier topics.
func IsSchedTierTopic(topic string) bool {
	return strings.HasPrefix(topic, TopicSchedPrefix) && TierStepMS(topic) > 0
}

// RouteDelayedTopic selects the next Kafka topic for env at nowMS and stamps env.HopAtMS when
// routing into a fixed-step Kafka delay tier. Near-horizon jobs (<15s for retries, <2m for
// scheduled) enter kbatch.delayed for millisecond-accurate Redis precision dispatch; due jobs
// (RunAtMS <= nowMS) go straight to their live execution topic.
func RouteDelayedTopic(env *Envelope, nowMS int64) string {
	rem := env.RunAtMS - nowMS
	if rem <= 0 {
		env.RunAtMS = 0
		env.HopAtMS = 0
		if ft := FairTopicForRuntime(env.Fairness, env.Runtime); ft != "" {
			return ft
		}
		return JobsTopicForRuntime(env.Queue, env.Runtime)
	}

	tiers := SchedTiers
	if env.Attempt > 0 || env.Resched > 0 {
		tiers = RetryTiers
	}
	for _, tier := range tiers {
		if rem >= tier.StepMS {
			env.HopAtMS = nowMS + tier.StepMS
			return tier.Topic
		}
	}
	env.HopAtMS = 0
	return TopicDelayed
}

// ReadyQueueDescriptor encodes runtime + zero-padded priority + queue for lexicographic priority sorting.
func ReadyQueueDescriptor(runtime string, priority int, queue string) string {
	if priority < 0 {
		priority = 0
	}
	if priority > 999 {
		priority = 999
	}
	return fmt.Sprintf("%s:%03d:%s", runtime, priority, SanitizeName(queue))
}

// ReadyQueueKey returns the bounded Redis LIST key for a plain queue.
func ReadyQueueKey(runtime string, priority int, queue string) string {
	return "kb:q:" + ReadyQueueDescriptor(runtime, priority, queue) + ":ready"
}

// ReadyQueueKeyFromDesc builds the Redis LIST key from an active queue descriptor.
func ReadyQueueKeyFromDesc(desc string) string {
	return "kb:q:" + desc + ":ready"
}

// FairRingKey returns the per-runtime WFQ virtual-time sorted set.
func FairRingKey(lane, runtime string) string {
	return fmt.Sprintf("kb:fair:%s:ring:%s", lane, runtime)
}

// FairVTimeKey returns the per-runtime virtual-time hash for tenants.
func FairVTimeKey(lane, runtime string) string {
	return fmt.Sprintf("kb:fair:%s:vtime:%s", lane, runtime)
}

// FairReadyPrefix returns the prefix for per-tenant ready lists in a lane/runtime.
func FairReadyPrefix(lane, runtime string) string {
	return fmt.Sprintf("kb:fair:%s:ready:%s:", lane, runtime)
}

// FairReadyKey returns the bounded Redis LIST for a specific tenant in a WFQ lane.
func FairReadyKey(lane, runtime, tenantID string) string {
	return FairReadyPrefix(lane, runtime) + tenantID
}

// FairTenantInflightKey tracks active in-flight count per tenant for O(1) cap enforcement.
func FairTenantInflightKey(lane string) string {
	return fmt.Sprintf("kb:fair:%s:inflight_cnt", lane) // HASH: tenant_id -> int
}

// InflightKey returns the Redis HASH key holding an active checked-out job.
func InflightKey(jobID string) string {
	return KeyInflightPrefix + jobID
}

// BatchKey returns the Redis HASH key for batch metadata.
func BatchKey(batchID string) string {
	return "kb:b:" + batchID
}

// BatchSeqKey returns the atomic 1-based sequence counter key for a batch.
func BatchSeqKey(batchID string) string {
	return "kb:b:" + batchID + ":seq"
}

// BatchTouchBitKey returns the bitmap tracking first execution ("executed" | "ok" | "dlt").
func BatchTouchBitKey(batchID string) string {
	return "kb:b:" + batchID + ":touchbit"
}

// BatchOkBitKey returns the bitmap tracking successful completions.
func BatchOkBitKey(batchID string) string {
	return "kb:b:" + batchID + ":okbit"
}

// BatchFailBitKey returns the bitmap tracking terminal failures.
func BatchFailBitKey(batchID string) string {
	return "kb:b:" + batchID + ":failbit"
}

// CronFiredKey is the NX deduplication guard for a specific cron schedule instant.
func CronFiredKey(name string, fireUnixSec int64) string {
	return fmt.Sprintf("kb:cron:fired:%s:%d", name, fireUnixSec)
}

// PerfMinuteKey stores 1-minute bucketed telemetry counters/histograms for the UI (48h TTL).
func PerfMinuteKey(epochMin int64) string {
	return fmt.Sprintf("kb:perf:min:%d", epochMin)
}

// TenantStatsBucketKey stores per-minute success/error counts per tenant for Tenant Guard.
func TenantStatsBucketKey(epochMin int64) string {
	return fmt.Sprintf("kb:tguard:min:%d", epochMin)
}

// OutboxProcessingKey holds items moved out of an outbox while a Control pod produces to Kafka.
func OutboxProcessingKey(outboxKey, podID string) string {
	return outboxKey + ":proc:" + podID
}

// SanitizeName normalizes queue names to safe ASCII topic/key tokens (bounded to MaxQueueNameLen).
func SanitizeName(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if len(s) > MaxQueueNameLen {
		s = s[:MaxQueueNameLen]
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

// SchedMetaSep separates the scheduled pointer identity from its display metadata.
const SchedMetaSep = "\x1f"

// SchedMember builds the kb:sched:pending member "part:offset:job_id" followed by
// \x1f-separated job_type, queue, attempt, tenant, runtime so the UI can list scheduled
// jobs and retries without reading Kafka.
func SchedMember(partition int32, offset int64, env *Envelope) string {
	clean := func(s string) string { return strings.ReplaceAll(s, SchedMetaSep, " ") }
	return fmt.Sprintf("%d:%d:%s%s%s%s%s%s%d%s%s%s%s",
		partition, offset, clean(env.ID),
		SchedMetaSep, clean(env.JobType),
		SchedMetaSep, clean(env.Queue),
		SchedMetaSep, env.Attempt,
		SchedMetaSep, clean(env.TenantID),
		SchedMetaSep, clean(env.Runtime))
}
