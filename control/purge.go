package control

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/iamshashank/kbatch-go/kafkabus"
	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/store"
)

const (
	keyPurging    = "kb:purging"
	keyPurgeLock  = "kb:lock:purge"
	purgeChunk    = 500
	purgeLockTTL  = 2 * time.Minute
	purgeMaxItems = 1_000_000
)

// PurgeQueue empties every ready list of a plain queue into the dead letter queue (reason
// "purged") instead of deleting it, so a purge is always reversible from the DLT page and batch
// counters, uniq locks and throughput counters stay exact. Items are moved one at a time into
// kb:purging first (LMOVE is atomic) and only trimmed from there after ack_batch recorded them,
// so a crash mid-purge leaves them in kb:purging for RecoverPurging.
func PurgeQueue(ctx context.Context, st *store.Store, queue, by string) (int, error) {
	queue = protocol.SanitizeName(queue)
	if queue == "" {
		return 0, nil
	}
	unlock, ok := lockPurge(ctx, st)
	if !ok {
		return 0, errPurgeBusy
	}
	defer unlock()

	if _, err := drainPurging(ctx, st, by); err != nil {
		return 0, err
	}
	descs, err := st.RDB.SMembers(ctx, protocol.KeyActiveQueuesSet).Result()
	if err != nil {
		return 0, err
	}
	total := 0
	for _, d := range descs {
		if !strings.HasSuffix(d, ":"+queue) {
			continue
		}
		src := protocol.ReadyQueueKeyFromDesc(d)
		for total < purgeMaxItems {
			moved, err := moveChunk(ctx, st, src)
			if err != nil {
				return total, err
			}
			n, err := drainPurging(ctx, st, by)
			total += n
			if err != nil {
				return total, err
			}
			if moved < purgeChunk {
				break
			}
		}
	}
	return total, nil
}

// RecoverPurging finishes a purge interrupted by a crash.
func RecoverPurging(ctx context.Context, st *store.Store) (int, error) {
	if n, err := st.RDB.LLen(ctx, keyPurging).Result(); err != nil || n == 0 {
		return 0, err
	}
	unlock, ok := lockPurge(ctx, st)
	if !ok {
		return 0, nil
	}
	defer unlock()
	return drainPurging(ctx, st, "recovery")
}

type purgeErr string

func (e purgeErr) Error() string { return string(e) }

const errPurgeBusy = purgeErr("another purge is in progress")

func lockPurge(ctx context.Context, st *store.Store) (func(), bool) {
	token := strconv.FormatInt(time.Now().UnixNano(), 36)
	ok, err := st.RDB.SetNX(ctx, keyPurgeLock, token, purgeLockTTL).Result()
	if err != nil || !ok {
		return func() {}, false
	}
	return func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if v, _ := st.RDB.Get(c, keyPurgeLock).Result(); v == token {
			st.RDB.Del(c, keyPurgeLock)
		}
	}, true
}

func moveChunk(ctx context.Context, st *store.Store, src string) (int, error) {
	cmds, err := st.RDB.Pipelined(ctx, func(p redis.Pipeliner) error {
		for i := 0; i < purgeChunk; i++ {
			p.LMove(ctx, src, keyPurging, "LEFT", "RIGHT")
		}
		return nil
	})
	if err != nil && err != redis.Nil {
		return 0, err
	}
	moved := 0
	for _, c := range cmds {
		if c.Err() == nil {
			moved++
		}
	}
	return moved, nil
}

func drainPurging(ctx context.Context, st *store.Store, by string) (int, error) {
	done := 0
	for {
		items, err := st.RDB.LRange(ctx, keyPurging, 0, 31).Result()
		if err != nil || len(items) == 0 {
			return done, err
		}
		st.RDB.Expire(ctx, keyPurgeLock, purgeLockTTL)
		nowMS := time.Now().UnixMilli()
		acks := make([]store.AckItem, 0, len(items))
		for _, it := range items {
			acks = append(acks, purgedAck(it, by, nowMS))
		}
		if _, err := st.AckBatch(ctx, acks); err != nil {
			return done, err
		}
		if err := st.RDB.LTrim(ctx, keyPurging, int64(len(items)), -1).Err(); err != nil {
			return done, err
		}
		done += len(items)
	}
}

// purgedAck turns a framed ready item ("hdr\npayload") into a dead-letter ack.
func purgedAck(item, by string, nowMS int64) store.AckItem {
	hdr, payload, _ := strings.Cut(item, "\n")
	f := strings.Split(hdr, "\t")
	field := func(i int) string {
		if i < len(f) {
			return f[i]
		}
		return ""
	}
	rec := protocol.DLTRecord{
		ID:           field(0),
		Reason:       "purged",
		FailedAtMS:   nowMS,
		ErrorClass:   "QueuePurged",
		ErrorMessage: "purged from queue " + field(2) + " by " + by,
	}
	var uniqMode string
	if env, err := protocol.UnmarshalEnvelope([]byte(payload)); err == nil {
		if env.ID == "" {
			env.ID = rec.ID
		}
		uniqMode = env.UniqMode
		rec.Envelope = env
	} else {
		rec.Raw = payload
		if len(rec.Raw) > maxRawDLTBytes {
			rec.Raw = rec.Raw[:maxRawDLTBytes]
		}
	}
	b, _ := json.Marshal(rec)
	seq, _ := strconv.ParseInt(field(6), 10, 64)
	return store.AckItem{
		JobID:         rec.ID,
		Status:        store.StatusDLTExternal,
		UniqHexFP:     field(9),
		UniqMode:      uniqMode,
		OutboxPayload: b,
		BatchID:       field(5),
		BatchSeq:      seq,
	}
}

var stageSchedPurgeScript = redis.NewScript(`
if redis.call('ZREM', KEYS[1], ARGV[1]) == 1 then
  redis.call('RPUSH', KEYS[2], ARGV[2])
  return 1
end
return 0
`)

var reconcileBatchIdxScript = redis.NewScript(`
local runIdx = KEYS[1]
local allIdx = KEYS[2]
local doneIdx = KEYS[3]
local cancIdx = KEYS[4]
local bCounts = KEYS[5]
local cutoffMS = tonumber(ARGV[1]) or 0

local cleaned = 0
local ids = redis.call('ZRANGE', runIdx, 0, 199)
for i = 1, #ids do
  local bid = ids[i]
  if redis.call('EXISTS', 'kb:b:' .. bid) == 0 then
    redis.call('ZREM', runIdx, bid)
    redis.call('ZREM', allIdx, bid)
    local rem = redis.call('HINCRBY', bCounts, 'running', -1)
    if rem < 0 then redis.call('HSET', bCounts, 'running', '0') end
    cleaned = cleaned + 1
  end
end

redis.call('ZREMRANGEBYSCORE', doneIdx, '-inf', cutoffMS)
redis.call('ZREMRANGEBYSCORE', cancIdx, '-inf', cutoffMS)
return cleaned
`)

// CancelScheduledPointers removes scheduled/retrying pointers from kb:sched:pending in a crash-safe
// two-phase handoff through kb:purging -> AckBatch(StatusDLTExternal), ensuring batch failbits,
// uniq locks, and dead-letter archive records are never lost or miscounted.
func CancelScheduledPointers(ctx context.Context, st *store.Store, fetcher kafkabus.OffsetFetcher, members []string, by string) (int, error) {
	if len(members) == 0 {
		return 0, nil
	}
	unlock, ok := lockPurge(ctx, st)
	if !ok {
		return 0, errPurgeBusy
	}
	defer unlock()

	if _, err := drainPurging(ctx, st, by); err != nil {
		return 0, err
	}

	type target struct {
		member  string
		part    int32
		offset  int64
		jobID   string
		jobType string
		queue   string
		runtime string
		tenant  string
	}
	var targets []target
	partOffsets := map[int32][]int64{}

	for _, m := range members {
		if m == "" {
			continue
		}
		if _, err := st.RDB.ZScore(ctx, protocol.KeySchedPending, m).Result(); err != nil {
			continue
		}
		head, meta, _ := strings.Cut(m, protocol.SchedMetaSep)
		parts := strings.SplitN(head, ":", 3)
		if len(parts) != 3 {
			continue
		}
		p, e1 := strconv.ParseInt(parts[0], 10, 32)
		off, e2 := strconv.ParseInt(parts[1], 10, 64)
		if e1 != nil || e2 != nil {
			continue
		}
		mf := strings.Split(meta, protocol.SchedMetaSep)
		getM := func(i int) string {
			if i < len(mf) {
				return mf[i]
			}
			return ""
		}
		q := getM(1)
		if q == "" {
			q = protocol.DefaultQueue
		}
		t := target{
			member:  m,
			part:    int32(p),
			offset:  off,
			jobID:   parts[2],
			jobType: getM(0),
			queue:   q,
			tenant:  getM(3),
			runtime: getM(4),
		}
		targets = append(targets, t)
		partOffsets[t.part] = append(partOffsets[t.part], t.offset)
	}
	if len(targets) == 0 {
		return 0, nil
	}

	var fetched kafkabus.FetchResult
	if fetcher != nil {
		var ferr error
		fetched, ferr = fetcher.FetchExactOffsets(ctx, protocol.TopicDelayed, partOffsets)
		if ferr != nil {
			return 0, ferr
		}
	}

	staged := 0
	for _, t := range targets {
		var framed string
		if raw, ok := fetched.Found[[2]int64{int64(t.part), t.offset}]; ok {
			if env, uerr := protocol.UnmarshalEnvelope(raw); uerr == nil {
				if env.ID == "" {
					env.ID = t.jobID
				}
				framed = store.FormatReadyItem(env, protocol.EncodeForRedis(raw))
			}
		}
		if framed == "" {
			fallbackEnv := &protocol.Envelope{
				Version: protocol.WireVersion,
				ID:      t.jobID,
				JobType: t.jobType,
				Runtime: t.runtime,
				Queue:   t.queue,
				TenantID: t.tenant,
			}
			b, _ := fallbackEnv.MarshalJSONBytes()
			framed = store.FormatReadyItem(fallbackEnv, b)
		}
		n, err := stageSchedPurgeScript.Run(ctx, st.RDB, []string{protocol.KeySchedPending, keyPurging}, t.member, framed).Int64()
		if err != nil {
			return staged, err
		}
		if n == 1 {
			staged++
		}
	}
	if staged == 0 {
		return 0, nil
	}
	return drainPurging(ctx, st, by)
}

// ReconcileBatchIndexesOnce removes stale entries in kb:b:index:running whose batch hash expired
// (e.g. an unsealed batch abandoned for >21d) so kb:b:counts[running] and ZSET memory never drift,
// and prunes kb:b:index:done / kb:b:index:cancelled entries older than 48h.
func ReconcileBatchIndexesOnce(ctx context.Context, st *store.Store, now time.Time) (int, error) {
	cutoffMS := now.Add(-48 * time.Hour).UnixMilli()
	keys := []string{
		protocol.KeyBatchIndexRun,
		protocol.KeyBatchIndexAll,
		protocol.KeyBatchIndexDone,
		protocol.KeyBatchCancelled,
		protocol.KeyBatchCounts,
	}
	n, err := reconcileBatchIdxScript.Run(ctx, st.RDB, keys, cutoffMS).Int64()
	return int(n), err
}
