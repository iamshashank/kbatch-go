package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/telemetry"
)

var (
	ErrBatchNotFound      = errors.New("kbatch: batch not found")
	ErrBatchCancelled     = errors.New("kbatch: batch is cancelled")
	ErrBatchAlreadySealed = errors.New("kbatch: batch is already sealed")
)

// Store wraps Redis and exposes typed, instrumented methods over KBatch v2's atomic Lua state machines.
type Store struct {
	RDB              redis.UniversalClient
	Rec              *telemetry.Recorder
	BatchRunningTTL  time.Duration
	BatchFinishedTTL time.Duration
	AllIndexMaxSize  int
}

func New(rdb redis.UniversalClient, rec *telemetry.Recorder) *Store {
	return &Store{
		RDB:              rdb,
		Rec:              rec,
		BatchRunningTTL:  21 * 24 * time.Hour, // > 14d schedule horizon + retry backoff
		BatchFinishedTTL: 24 * time.Hour,
		AllIndexMaxSize:  200000,
	}
}

func (s *Store) observeLua(op string, start time.Time) {
	if s.Rec != nil {
		s.Rec.ObserveHistogram(telemetry.MetricRedisLuaDurationMS, float64(time.Since(start).Microseconds())/1000.0, map[string]string{"op": op})
	}
}

// PlainIngestRecord represents one Kafka record ready to push into a plain queue.
type PlainIngestRecord struct {
	Offset     int64
	FramedItem string
}

// FairIngestRecord represents one Kafka record ready to push into a WFQ lane.
type FairIngestRecord struct {
	Offset     int64
	Runtime    string
	TenantID   string
	FramedItem string
}

type FeederResult struct {
	Accepted      int
	WindowFull    bool
	HighestOffset int64
}

func (s *Store) IngestPlainBatch(ctx context.Context, topic string, partition int32, runtime string, priority int, queue string, windowCap int, recs []PlainIngestRecord) (FeederResult, error) {
	if len(recs) == 0 {
		return FeederResult{}, nil
	}
	start := time.Now()
	defer s.observeLua("feeder_plain", start)

	desc := protocol.ReadyQueueDescriptor(runtime, priority, queue)
	keys := []string{
		protocol.FeederOffsetKey(topic),
		protocol.ReadyQueueKeyFromDesc(desc),
		protocol.KeyActiveQueuesSet,
	}
	args := make([]interface{}, 0, 3+len(recs)*2)
	args = append(args, strconv.FormatInt(int64(partition), 10), desc, windowCap)
	for _, r := range recs {
		args = append(args, FormatOffsetStr(r.Offset), r.FramedItem)
	}

	vals, err := feederPlainScript.Run(ctx, s.RDB, keys, args...).Int64Slice()
	if err != nil {
		return FeederResult{}, err
	}
	return FeederResult{
		Accepted:      int(vals[0]),
		WindowFull:    vals[1] == 1,
		HighestOffset: vals[2],
	}, nil
}

func (s *Store) IngestFairBatch(ctx context.Context, topic string, partition int32, lane string, tenantWindowCap int, recs []FairIngestRecord) (FeederResult, error) {
	if len(recs) == 0 {
		return FeederResult{}, nil
	}
	start := time.Now()
	defer s.observeLua("feeder_fair", start)

	keys := []string{
		protocol.FeederOffsetKey(topic),
		protocol.FairRingKey(lane, protocol.RuntimeGo),
		protocol.FairVTimeKey(lane, protocol.RuntimeGo),
		protocol.FairRingKey(lane, protocol.RuntimeRuby),
		protocol.FairVTimeKey(lane, protocol.RuntimeRuby),
	}
	args := make([]interface{}, 0, 3+len(recs)*4)
	args = append(args, strconv.FormatInt(int64(partition), 10), lane, tenantWindowCap)
	for _, r := range recs {
		args = append(args, FormatOffsetStr(r.Offset), r.Runtime, r.TenantID, r.FramedItem)
	}

	vals, err := feederFairScript.Run(ctx, s.RDB, keys, args...).Int64Slice()
	if err != nil {
		return FeederResult{}, err
	}
	return FeederResult{
		Accepted:      int(vals[0]),
		WindowFull:    vals[1] == 1,
		HighestOffset: vals[2],
	}, nil
}

type CheckedOutJob struct {
	JobID   string
	Fence   string
	Payload []byte
}

type CheckoutParams struct {
	Runtime          string
	WorkerID         string
	MaxCount         int
	LeaseTTL         time.Duration
	DefaultWeight    float64
	GlobalFairBudget int
	DefaultTenantCap int
	WeightSumHint    float64
	AllowedQueues    []string
}

func (s *Store) CheckoutBatch(ctx context.Context, p CheckoutParams) ([]CheckedOutJob, error) {
	if p.MaxCount <= 0 {
		return nil, nil
	}
	start := time.Now()
	defer s.observeLua("checkout_batch", start)

	if p.Runtime == "" {
		p.Runtime = protocol.RuntimeGo
	}
	if p.LeaseTTL <= 0 {
		p.LeaseTTL = 3 * time.Minute
	}
	if p.DefaultWeight <= 0 {
		p.DefaultWeight = 1.0
	}
	if p.GlobalFairBudget <= 0 {
		p.GlobalFairBudget = 256
	}
	if p.WeightSumHint <= 0 {
		p.WeightSumHint = 1.0
	}

	keys := []string{
		protocol.KeyActiveQueuesSet,
		protocol.KeyCfgPausedQueues,
		protocol.KeyCfgPausedTenants,
		protocol.KeyCfgTenantWeights,
		protocol.KeyCfgTenantCaps,
		protocol.KeyLeasesZSet,
		protocol.KeyFenceSeq,
	}
	args := make([]interface{}, 0, 9+len(p.AllowedQueues))
	args = append(args,
		p.Runtime,
		p.WorkerID,
		p.MaxCount,
		p.LeaseTTL.Milliseconds(),
		time.Now().UnixMilli(),
		p.DefaultWeight,
		p.GlobalFairBudget,
		p.DefaultTenantCap,
		p.WeightSumHint,
	)
	for _, q := range p.AllowedQueues {
		args = append(args, q)
	}

	raw, err := checkoutBatchScript.Run(ctx, s.RDB, keys, args...).StringSlice()
	if err != nil {
		return nil, err
	}
	out := make([]CheckedOutJob, 0, len(raw)/3)
	for i := 0; i+2 < len(raw); i += 3 {
		out = append(out, CheckedOutJob{
			JobID:   raw[i],
			Fence:   raw[i+1],
			Payload: []byte(raw[i+2]),
		})
	}
	return out, nil
}

func (s *Store) RenewLeases(ctx context.Context, pairs [][2]string, leaseTTL time.Duration) (int64, error) {
	if len(pairs) == 0 {
		return 0, nil
	}
	start := time.Now()
	defer s.observeLua("renew_leases", start)

	expMS := time.Now().Add(leaseTTL).UnixMilli()
	args := make([]interface{}, 0, 1+len(pairs)*2)
	args = append(args, expMS)
	for _, p := range pairs {
		args = append(args, p[0], p[1])
	}
	return renewLeasesScript.Run(ctx, s.RDB, []string{protocol.KeyLeasesZSet}, args...).Int64()
}

// Ack statuses understood by ack_batch.lua.
const (
	StatusOK          = "ok"
	StatusRetry       = "retry"
	StatusDLT         = "dlt"
	StatusResched     = "resched" // rate limiter put the job back; not an error, no attempt consumed
	StatusDLTExternal = "dlt_ext" // terminal failure for a job that was never checked out
	// StatusExpired: a checked-out job whose exp_at deadline passed. Like Sidekiq Pro expiring
	// jobs it counts as a batch success and is not dead-lettered.
	StatusExpired = "expired"
	// StatusExpiredExternal: same, for a job that expired before it was ever checked out.
	StatusExpiredExternal = "expired_ext"
)

type AckItem struct {
	JobID         string
	Fence         string
	Status        string // StatusOK | StatusRetry | StatusDLT | StatusDLTExternal | StatusExpired | StatusExpiredExternal
	DurationMS    int64
	UniqHexFP     string
	UniqMode      string // "" ("until_executed") | "while_executing"
	OutboxPayload []byte // Envelope JSON for "retry", DLTRecord JSON for "dlt"
	BatchID       string
	BatchSeq      int64
}

func (s *Store) AckBatch(ctx context.Context, items []AckItem) (int64, error) {
	if len(items) == 0 {
		return 0, nil
	}
	start := time.Now()
	defer s.observeLua("ack_batch", start)

	now := time.Now()
	keys := []string{
		protocol.KeyLeasesZSet,
		protocol.KeyCfgTenantWeights,
		protocol.KeyBatchIndexRun,
		protocol.KeyBatchIndexDone,
		protocol.KeyBatchCounts,
		protocol.KeyOutboxCallbacks,
		protocol.KeyOutboxDelayed,
		protocol.KeyOutboxDLT,
	}
	args := make([]interface{}, 0, 5+len(items)*8)
	args = append(args,
		strconv.FormatInt(now.UnixMilli(), 10),
		strconv.FormatInt(now.Unix()/60, 10),
		"1",
		int(s.BatchRunningTTL.Seconds()),
		int(s.BatchFinishedTTL.Seconds()),
	)
	for _, it := range items {
		uniqArg := ""
		if it.UniqHexFP != "" {
			uniqArg = protocol.FormatUniqAckArg(it.UniqHexFP, it.JobID, it.UniqMode)
		}
		args = append(args,
			it.JobID,
			it.Fence,
			it.Status,
			it.DurationMS,
			uniqArg,
			string(it.OutboxPayload),
			it.BatchID,
			it.BatchSeq,
		)
	}
	return ackBatchScript.Run(ctx, s.RDB, keys, args...).Int64()
}

type BatchStatus struct {
	ID             string
	Description    string
	Status         string
	TotalJobs      int64
	TouchedCount   int64
	CompletedCount int64
	FailedCount    int64
	CreatedAtMS    int64
	LockedAtMS     int64
	FinishedAtMS   int64
}

func (s *Store) CreateBatch(ctx context.Context, bid, description string, onCompleteEnvJSON, onSuccessEnvJSON, onDeathEnvJSON string) error {
	start := time.Now()
	defer s.observeLua("create_batch", start)

	keys := []string{
		protocol.BatchKey(bid),
		protocol.KeyBatchIndexAll,
		protocol.KeyBatchIndexRun,
		protocol.KeyBatchCounts,
	}
	_, err := createBatchScript.Run(ctx, s.RDB, keys,
		bid,
		description,
		time.Now().UnixMilli(),
		int(s.BatchRunningTTL.Seconds()),
		s.AllIndexMaxSize,
		onCompleteEnvJSON,
		onSuccessEnvJSON,
		onDeathEnvJSON,
	).Int64()
	if err == nil && s.Rec != nil {
		s.Rec.IncCounter(telemetry.MetricBatchesCreated, 1, nil)
	}
	return err
}

func (s *Store) AddBatchJobs(ctx context.Context, bid string, delta int64) (seqStart, seqEnd, newTotal int64, err error) {
	start := time.Now()
	defer s.observeLua("add_batch_jobs", start)

	keys := []string{protocol.BatchKey(bid), protocol.BatchSeqKey(bid)}
	res, err := addJobsScript.Run(ctx, s.RDB, keys, delta, int(s.BatchRunningTTL.Seconds())).Slice()
	if err != nil {
		return 0, 0, 0, err
	}
	okCode, _ := toInt64(res[0])
	if okCode == 0 {
		reason := fmt.Sprint(res[1])
		switch reason {
		case "not_found":
			return 0, 0, 0, ErrBatchNotFound
		case "cancelled":
			return 0, 0, 0, ErrBatchCancelled
		case "already_sealed":
			return 0, 0, 0, ErrBatchAlreadySealed
		default:
			return 0, 0, 0, fmt.Errorf("kbatch: add batch jobs failed: %s", reason)
		}
	}
	s1, _ := toInt64(res[1])
	s2, _ := toInt64(res[2])
	tot, _ := toInt64(res[3])
	return s1, s2, tot, nil
}

func (s *Store) SealBatch(ctx context.Context, bid string) (string, error) {
	start := time.Now()
	defer s.observeLua("seal_batch", start)

	keys := []string{
		protocol.BatchKey(bid),
		protocol.BatchTouchBitKey(bid),
		protocol.BatchOkBitKey(bid),
		protocol.BatchFailBitKey(bid),
		protocol.BatchSeqKey(bid),
		protocol.KeyBatchIndexRun,
		protocol.KeyBatchIndexDone,
		protocol.KeyBatchCounts,
		protocol.KeyOutboxCallbacks,
	}
	res, err := sealBatchScript.Run(ctx, s.RDB, keys,
		bid,
		strconv.FormatInt(time.Now().UnixMilli(), 10),
		int(s.BatchRunningTTL.Seconds()),
		int(s.BatchFinishedTTL.Seconds()),
	).Slice()
	if err != nil {
		return "", err
	}
	okCode, _ := toInt64(res[0])
	state := fmt.Sprint(res[1])
	if okCode == 0 {
		if state == "not_found" {
			return "", ErrBatchNotFound
		}
		if state == "cancelled" {
			return "", ErrBatchCancelled
		}
		return "", fmt.Errorf("kbatch: seal failed: %s", state)
	}
	return state, nil
}

func (s *Store) CancelBatch(ctx context.Context, bid string) (bool, error) {
	start := time.Now()
	defer s.observeLua("cancel_batch", start)

	keys := []string{
		protocol.BatchKey(bid),
		protocol.KeyBatchIndexRun,
		protocol.KeyBatchIndexDone,
		protocol.KeyBatchCancelled,
		protocol.KeyBatchCounts,
	}
	n, err := cancelBatchScript.Run(ctx, s.RDB, keys,
		bid,
		time.Now().UnixMilli(),
		protocol.ChannelConfigChanged,
		int(s.BatchFinishedTTL.Seconds()),
	).Int64()
	return n == 1, err
}

// DeleteBatch atomically deletes a batch and all of its bitmaps, adjusts kb:b:counts without drift,
// and records a cancellation tombstone if the batch was still running so queued Kafka jobs skip execution.
func (s *Store) DeleteBatch(ctx context.Context, bid, auditJSON string) (bool, error) {
	start := time.Now()
	defer s.observeLua("delete_batch", start)

	keys := []string{
		protocol.BatchKey(bid),
		protocol.BatchSeqKey(bid),
		protocol.BatchTouchBitKey(bid),
		protocol.BatchOkBitKey(bid),
		protocol.BatchFailBitKey(bid),
		protocol.KeyBatchIndexAll,
		protocol.KeyBatchIndexRun,
		protocol.KeyBatchIndexDone,
		protocol.KeyBatchCancelled,
		protocol.KeyBatchCounts,
		protocol.KeyAuditLog,
	}
	n, err := deleteBatchScript.Run(ctx, s.RDB, keys,
		bid,
		time.Now().UnixMilli(),
		protocol.ChannelConfigChanged,
		48*3600*1000,
		s.AllIndexMaxSize,
		auditJSON,
	).Int64()
	return n == 1, err
}

// SpillOutbox atomically pushes up to maxLen failed Kafka records into kb:outbox:callbacks,
// returning the count accepted (0 when the spill buffer is full).
func (s *Store) SpillOutbox(ctx context.Context, maxLen int, payloads []string) (int, error) {
	if len(payloads) == 0 {
		return 0, nil
	}
	start := time.Now()
	defer s.observeLua("spill_outbox", start)

	if maxLen <= 0 {
		maxLen = 100000
	}
	args := make([]interface{}, 0, 1+len(payloads))
	args = append(args, maxLen)
	for _, p := range payloads {
		args = append(args, p)
	}
	n, err := spillOutboxScript.Run(ctx, s.RDB, []string{protocol.KeyOutboxCallbacks, protocol.KeyStatsTotal}, args...).Int64()
	return int(n), err
}

func (s *Store) GetBatch(ctx context.Context, bid string) (*BatchStatus, error) {
	m, err := s.RDB.HGetAll(ctx, protocol.BatchKey(bid)).Result()
	if err != nil {
		return nil, err
	}
	if len(m) == 0 {
		return nil, ErrBatchNotFound
	}
	parse := func(k string) int64 {
		v, _ := strconv.ParseInt(m[k], 10, 64)
		return v
	}
	return &BatchStatus{
		ID:             m["id"],
		Description:    m["description"],
		Status:         m["status"],
		TotalJobs:      parse("total_jobs"),
		TouchedCount:   parse("touched_count"),
		CompletedCount: parse("completed_count"),
		FailedCount:    parse("failed_count"),
		CreatedAtMS:    parse("created_at_ms"),
		LockedAtMS:     parse("locked_at_ms"),
		FinishedAtMS:   parse("finished_at_ms"),
	}, nil
}

type ExpiredLeaseItem struct {
	JobID     string
	NewFence  string
	Payload   []byte
	BatchID   string
	BatchSeq  int64
	UniqHexFP string
}

func (s *Store) ClaimExpiredLeases(ctx context.Context, reclaimGrace time.Duration, limit int) ([]ExpiredLeaseItem, error) {
	raw, err := claimExpiredLeasesScript.Run(ctx, s.RDB,
		[]string{protocol.KeyLeasesZSet, protocol.KeyFenceSeq},
		time.Now().UnixMilli(),
		reclaimGrace.Milliseconds(),
		limit,
	).StringSlice()
	if err != nil {
		return nil, err
	}
	out := make([]ExpiredLeaseItem, 0, len(raw)/6)
	for i := 0; i+5 < len(raw); i += 6 {
		bseq, _ := strconv.ParseInt(raw[i+4], 10, 64)
		out = append(out, ExpiredLeaseItem{
			JobID:     raw[i],
			NewFence:  raw[i+1],
			Payload:   []byte(raw[i+2]),
			BatchID:   raw[i+3],
			BatchSeq:  bseq,
			UniqHexFP: raw[i+5],
		})
	}
	return out, nil
}

type DelayedPointerEntry struct {
	Offset  int64
	RunAtMS int64
	Member  string // "part:offset:job_id"
}

func (s *Store) IndexDelayedBatch(ctx context.Context, partition int32, windowCap int, entries []DelayedPointerEntry) (FeederResult, error) {
	if len(entries) == 0 {
		return FeederResult{}, nil
	}
	if windowCap <= 0 {
		windowCap = 50000
	}
	keys := []string{
		protocol.FeederOffsetKey(protocol.TopicDelayed),
		protocol.KeySchedPending,
	}
	args := make([]interface{}, 0, 2+len(entries)*3)
	args = append(args, strconv.FormatInt(int64(partition), 10), windowCap)
	for _, e := range entries {
		args = append(args, FormatOffsetStr(e.Offset), strconv.FormatInt(e.RunAtMS, 10), e.Member)
	}
	vals, err := indexDelayedScript.Run(ctx, s.RDB, keys, args...).Int64Slice()
	if err != nil {
		return FeederResult{}, err
	}
	return FeederResult{
		Accepted:      int(vals[0]),
		WindowFull:    vals[1] == 1,
		HighestOffset: vals[2],
	}, nil
}

func (s *Store) ClaimDueScheduled(ctx context.Context, leaseTTL time.Duration, limit int) ([]string, error) {
	return claimDueScheduledScript.Run(ctx, s.RDB,
		[]string{protocol.KeySchedPending, protocol.KeySchedInflight},
		time.Now().UnixMilli(),
		leaseTTL.Milliseconds(),
		limit,
	).StringSlice()
}

func (s *Store) AckScheduledPointers(ctx context.Context, members []string) error {
	if len(members) == 0 {
		return nil
	}
	vals := make([]interface{}, len(members))
	for i, m := range members {
		vals[i] = m
	}
	return s.RDB.ZRem(ctx, protocol.KeySchedInflight, vals...).Err()
}

func (s *Store) FireCronInstant(ctx context.Context, name string, fireUnixSec int64, state protocol.CronState, env *protocol.Envelope) (bool, error) {
	stJSON, err := json.Marshal(state)
	if err != nil {
		return false, err
	}
	envJSON, err := env.MarshalJSONBytes()
	if err != nil {
		return false, err
	}
	keys := []string{
		protocol.CronFiredKey(name, fireUnixSec),
		protocol.KeyViewCronState,
		protocol.KeyOutboxCallbacks,
	}
	n, err := cronFireScript.Run(ctx, s.RDB, keys, name, env.ID, string(stJSON), string(envJSON), 604800).Int64()
	return n == 1, err
}

func (s *Store) DrainOutbox(ctx context.Context, outboxKey, podID string, limit int) ([]string, string, error) {
	procKey := protocol.OutboxProcessingKey(outboxKey, podID)
	items, err := drainOutboxScript.Run(ctx, s.RDB, []string{outboxKey, procKey}, limit).StringSlice()
	return items, procKey, err
}

func (s *Store) ClearOutboxProcessing(ctx context.Context, procKey string, count int) error {
	if count <= 0 {
		return nil
	}
	return s.RDB.LTrim(ctx, procKey, int64(count), -1).Err()
}

// RecoverOutbox moves everything in procKey back to the head of outboxKey, preserving order.
func (s *Store) RecoverOutbox(ctx context.Context, procKey, outboxKey string) (int64, error) {
	return recoverOutboxScript.Run(ctx, s.RDB, []string{procKey, outboxKey}).Int64()
}

// FeederOffset returns the highest Kafka offset ingested into Redis for (topic, partition).
func (s *Store) FeederOffset(ctx context.Context, topic string, partition int32) (int64, bool, error) {
	v, err := s.RDB.HGet(ctx, protocol.FeederOffsetKey(topic), strconv.FormatInt(int64(partition), 10)).Result()
	if err == redis.Nil {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	n, perr := strconv.ParseInt(v, 10, 64)
	return n, perr == nil, perr
}

func (s *Store) ResetFeederOffset(ctx context.Context, topic string, partition int32) error {
	return s.RDB.HDel(ctx, protocol.FeederOffsetKey(topic), strconv.FormatInt(int64(partition), 10)).Err()
}

func (s *Store) ResetQuiescentVTime(ctx context.Context, lane, runtime string) (bool, error) {
	keys := []string{
		protocol.FairRingKey(lane, runtime),
		protocol.FairVTimeKey(lane, runtime),
		protocol.FairTenantInflightKey(lane),
	}
	n, err := resetQuiescentVTimeScript.Run(ctx, s.RDB, keys).Int64()
	return n == 1, err
}

func (s *Store) RecordDLTView(ctx context.Context, rec protocol.DLTRecord, maxEntries int) error {
	if maxEntries <= 0 {
		maxEntries = 10000
	}
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return recordDLTViewScript.Run(ctx, s.RDB,
		[]string{protocol.KeyViewDLTZSet, protocol.KeyViewDLTHash},
		rec.ID,
		rec.FailedAtMS,
		string(b),
		maxEntries,
	).Err()
}

func toInt64(v interface{}) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case int:
		return int64(n), true
	case string:
		parsed, err := strconv.ParseInt(n, 10, 64)
		return parsed, err == nil
	default:
		return 0, false
	}
}

// IncPerf adds n to a field of the current minute's throughput bucket (kb:perf:min:<minute>).
func (s *Store) IncPerf(ctx context.Context, field string, n int64) {
	k := "kb:perf:min:" + strconv.FormatInt(time.Now().Unix()/60, 10)
	_, _ = s.RDB.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.HIncrBy(ctx, k, field, n)
		p.Expire(ctx, k, 48*time.Hour)
		return nil
	})
}
