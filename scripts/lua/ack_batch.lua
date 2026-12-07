-- ack_batch: settles up to 32 job outcomes atomically.
--
-- KEYS[1] kb:leases            KEYS[5] kb:b:counts
-- KEYS[2] kb:cfg:tenant_weights KEYS[6] kb:outbox:callbacks
-- KEYS[3] kb:b:index:running   KEYS[7] kb:outbox:delayed
-- KEYS[4] kb:b:index:done      KEYS[8] kb:outbox:dlt
-- ARGV[1] now_ms, ARGV[2] minute_epoch, ARGV[3] default_weight,
-- ARGV[4] running_batch_ttl_sec, ARGV[5] finished_batch_ttl_sec
-- ARGV[6..] groups of 8: job_id, fence, status, duration_ms, uniq_arg, outbox_payload, bid, bseq
--
-- uniq_arg encoding (backward-compatible):
--   ''                         -> no uniqueness lock
--   24-byte key                -> legacy raw kb:uniq:<16B>, release on terminal if GET == jid
--   24-byte key .. tok         -> until_executed: release on terminal if GET == tok or jid
--   24-byte key .. 'E:' .. tok -> while_executing: release on ANY outcome (including retry/resched)
local leasesKey = KEYS[1]
local weightsKey = KEYS[2]
local bRunIdx = KEYS[3]
local bDoneIdx = KEYS[4]
local bCounts = KEYS[5]
local cbOutbox = KEYS[6]
local delayOutbox = KEYS[7]
local dltOutbox = KEYS[8]

local nowMS = ARGV[1]
local nowNum = tonumber(nowMS) or 0
local minEpoch = ARGV[2]
local defWeight = tonumber(ARGV[3]) or 1
local runTTL = tonumber(ARGV[4]) or 1814400
local finTTL = tonumber(ARGV[5]) or 86400

local perfKey = 'kb:perf:min:' .. minEpoch
local statsKey = 'kb:stats:total'
local tgKey = 'kb:tguard:min:' .. minEpoch
local acked = 0
local latencyBuckets = {10, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000, 300000}

-- Guard Redis RAM and Prometheus scrape cardinality against dynamic queue / job_type strings:
-- known series pass via O(1) HEXISTS; excess unknown series roll into _other.
local MAX_STATS_FIELDS = 2000
local MAX_PERF_FIELDS = 500

local function safeIncr(hkey, field, fallbackField, delta, maxFields)
  if redis.call('HEXISTS', hkey, field) == 1 or redis.call('HLEN', hkey) < maxFields then
    redis.call('HINCRBY', hkey, field, delta)
  else
    redis.call('HINCRBY', hkey, fallbackField, delta)
  end
end

local function latencyField(ms)
  for _, le in ipairs(latencyBuckets) do
    if ms <= le then return 'h:' .. le end
  end
  return 'h:inf'
end

local function applyBatchBit(bid, seq, status)
  if bid == '' or seq < 1 then return end
  local bkey = 'kb:b:' .. bid
  if redis.call('EXISTS', bkey) == 0 then return end

  local bStatus = redis.call('HGET', bkey, 'status')
  if bStatus == 'cancelled' then return end

  local touchKey = bkey .. ':touchbit'
  local okKey = bkey .. ':okbit'
  local failKey = bkey .. ':failbit'
  local seqKey = bkey .. ':seq'

  -- A terminal batch whose bitmaps already expired (or compacted on success) needs no reconciliation.
  if (bStatus == 'success' or bStatus == 'complete') and redis.call('EXISTS', touchKey) == 0 then
    return
  end

  local effTTL = runTTL
  if bStatus == 'success' or bStatus == 'complete' then
    effTTL = finTTL
  end

  local bit = seq - 1
  local changed = false

  if redis.call('GETBIT', touchKey, bit) == 0 then
    redis.call('SETBIT', touchKey, bit, 1)
    redis.call('EXPIRE', touchKey, effTTL)
    redis.call('HINCRBY', bkey, 'touched_count', 1)
    changed = true
  end

  if status == 'ok' then
    if redis.call('GETBIT', okKey, bit) == 0 then
      redis.call('SETBIT', okKey, bit, 1)
      redis.call('EXPIRE', okKey, effTTL)
      redis.call('HINCRBY', bkey, 'completed_count', 1)
      changed = true
      if redis.call('GETBIT', failKey, bit) == 1 then
        redis.call('SETBIT', failKey, bit, 0)
        redis.call('HINCRBY', bkey, 'failed_count', -1)
      end
    end
  elseif status == 'dlt' then
    if redis.call('GETBIT', okKey, bit) == 0 and redis.call('GETBIT', failKey, bit) == 0 then
      redis.call('SETBIT', failKey, bit, 1)
      redis.call('EXPIRE', failKey, effTTL)
      redis.call('HINCRBY', bkey, 'failed_count', 1)
      changed = true
      local onDeath = redis.call('HGET', bkey, 'on_death_env') or ''
      if onDeath ~= '' and redis.call('HSETNX', bkey, 'death_cb_at', nowMS) == 1 then
        redis.call('RPUSH', cbOutbox, onDeath)
      end
    end
  end

  if not changed then return end

  local lockedAt = redis.call('HGET', bkey, 'locked_at_ms') or ''
  if lockedAt == '' then
    redis.call('EXPIRE', bkey, effTTL)
    return
  end

  local total = tonumber(redis.call('HGET', bkey, 'total_jobs') or '0')
  local touched = tonumber(redis.call('HGET', bkey, 'touched_count') or '0')
  local completed = tonumber(redis.call('HGET', bkey, 'completed_count') or '0')
  local failed = tonumber(redis.call('HGET', bkey, 'failed_count') or '0')

  if touched >= total then
    local onComp = redis.call('HGET', bkey, 'on_complete_env') or ''
    if onComp ~= '' and redis.call('HSETNX', bkey, 'complete_cb_at', nowMS) == 1 then
      redis.call('RPUSH', cbOutbox, onComp)
    end
  end

  if completed >= total then
    local onSucc = redis.call('HGET', bkey, 'on_success_env') or ''
    if onSucc ~= '' and redis.call('HSETNX', bkey, 'success_cb_at', nowMS) == 1 then
      redis.call('RPUSH', cbOutbox, onSucc)
    end
  end

  if (completed + failed) >= total and bStatus == 'running' then
    local term = 'complete'
    if failed == 0 then term = 'success' end
    redis.call('HSET', bkey, 'status', term, 'finished_at_ms', nowMS)
    redis.call('HDEL', bkey, 'seq')
    redis.call('DEL', seqKey)
    redis.call('ZREM', bRunIdx, bid)
    redis.call('ZADD', bDoneIdx, nowNum, bid)
    redis.call('ZREMRANGEBYSCORE', bDoneIdx, '-inf', nowNum - math.max(finTTL * 1000, 172800000))
    local dCard = redis.call('ZCARD', bDoneIdx)
    if dCard > 200000 then
      redis.call('ZREMRANGEBYRANK', bDoneIdx, 0, dCard - 200001)
    end
    redis.call('HINCRBY', bCounts, 'running', -1)
    redis.call('HINCRBY', bCounts, term, 1)
    redis.call('EXPIRE', bkey, finTTL)
    if term == 'success' then
      -- Succeeded batches never need bitmaps or callback payloads again: free ~75% of keys immediately.
      redis.call('DEL', touchKey, okKey, failKey)
      redis.call('HDEL', bkey, 'on_complete_env', 'on_success_env', 'on_death_env')
    else
      redis.call('HDEL', bkey, 'on_complete_env', 'on_death_env')
      redis.call('EXPIRE', touchKey, finTTL)
      redis.call('EXPIRE', okKey, finTTL)
      redis.call('EXPIRE', failKey, finTTL)
    end
  elseif bStatus == 'complete' and failed == 0 and completed >= total then
    -- Every dead-lettered job was replayed successfully: upgrade complete -> success and compact!
    redis.call('HSET', bkey, 'status', 'success')
    redis.call('HINCRBY', bCounts, 'complete', -1)
    redis.call('HINCRBY', bCounts, 'success', 1)
    redis.call('DEL', touchKey, okKey, failKey, seqKey)
    redis.call('HDEL', bkey, 'seq', 'on_complete_env', 'on_success_env', 'on_death_env')
  else
    redis.call('EXPIRE', bkey, effTTL)
  end
end

local function releaseUniq(uniqArg, jid, isRetryOrResched)
  if uniqArg == '' then return end
  local ukey = uniqArg
  local utok = ''
  local execOnly = false
  if #uniqArg > 24 then
    ukey = string.sub(uniqArg, 1, 24)
    local rest = string.sub(uniqArg, 25)
    if string.sub(rest, 1, 2) == 'E:' then
      execOnly = true
      utok = string.sub(rest, 3)
    else
      utok = rest
    end
  end
  if isRetryOrResched and not execOnly then return end
  local cur = redis.call('GET', ukey)
  if cur ~= false and (cur == utok or cur == jid) then
    redis.call('DEL', ukey)
  end
end

local i = 6
while i <= #ARGV do
  local jid = ARGV[i]
  local fence = ARGV[i + 1]
  local status = ARGV[i + 2]
  local durMS = tonumber(ARGV[i + 3]) or 0
  local uniqArg = ARGV[i + 4]
  local outboxData = ARGV[i + 5]
  local fbBid = ARGV[i + 6]
  local fbSeq = tonumber(ARGV[i + 7]) or 0

  if status == 'expired_ext' then
    redis.call('HINCRBY', perfKey, 'expired', 1)
    redis.call('HINCRBY', perfKey, 'expired_ext', 1)
    redis.call('HINCRBY', statsKey, 'expired', 1)
    redis.call('EXPIRE', perfKey, 172800)
    releaseUniq(uniqArg, jid, false)
    applyBatchBit(fbBid, fbSeq, 'ok')
    acked = acked + 1
  elseif status == 'dlt_ext' then
    if outboxData ~= '' then
      redis.call('RPUSH', dltOutbox, outboxData)
    end
    redis.call('HINCRBY', perfKey, 'dlt', 1)
    redis.call('HINCRBY', perfKey, 'dlt_ext', 1)
    redis.call('HINCRBY', statsKey, 'dlt', 1)
    redis.call('EXPIRE', perfKey, 172800)
    releaseUniq(uniqArg, jid, false)
    applyBatchBit(fbBid, fbSeq, 'dlt')
    acked = acked + 1
  else
    local infKey = 'kb:inflight:' .. jid
    local curFence = redis.call('HGET', infKey, 'fence')
    local fenceMatch = (curFence == fence)

    local bid = fbBid
    local bseq = fbSeq
    local lane = ''
    local tnt = ''
    local rt = 'go'
    local q = ''
    local jt = ''

    if curFence then
      lane = redis.call('HGET', infKey, 'lane') or ''
      tnt = redis.call('HGET', infKey, 'tnt') or ''
      rt = redis.call('HGET', infKey, 'rt') or 'go'
      q = redis.call('HGET', infKey, 'q') or ''
      jt = redis.call('HGET', infKey, 'type') or ''
      if bid == '' then bid = redis.call('HGET', infKey, 'bid') or '' end
      if bseq == 0 then bseq = tonumber(redis.call('HGET', infKey, 'bseq') or '0') or 0 end
    end

    if fenceMatch then
      redis.call('DEL', infKey)
      redis.call('ZREM', leasesKey, jid)
      acked = acked + 1

      if lane ~= '' and tnt ~= '' then
        local infCntKey = 'kb:fair:' .. lane .. ':inflight_cnt'
        local rem = redis.call('HINCRBY', infCntKey, tnt, -1)
        if rem <= 0 then
          redis.call('HDEL', infCntKey, tnt)
        end

        if lane == 'time' then
          local w = tonumber(redis.call('HGET', weightsKey, tnt) or '') or defWeight
          if w <= 0 then w = defWeight end
          local vtKey = 'kb:fair:time:vtime:' .. rt
          local ringKey = 'kb:fair:time:ring:' .. rt
          local rKey = 'kb:fair:time:ready:' .. rt .. ':' .. tnt
          local incSec = (durMS / 1000.0) / w
          if incSec < 0.001 then incSec = 0.001 end
          local vt = (tonumber(redis.call('HGET', vtKey, tnt) or '0') or 0) + incSec
          redis.call('HSET', vtKey, tnt, tostring(vt))
          if redis.call('LLEN', rKey) > 0 then
            redis.call('ZADD', ringKey, vt, tnt)
          end
        end
      end

      if tnt ~= '' then
        safeIncr(tgKey, tnt .. ':tot', '_other:tot', 1, MAX_PERF_FIELDS)
        if status ~= 'ok' and status ~= 'expired' and status ~= 'resched' then
          safeIncr(tgKey, tnt .. ':err', '_other:err', 1, MAX_PERF_FIELDS)
        end
        redis.call('EXPIRE', tgKey, 600)
      end

      local ran = (status ~= 'expired')
      redis.call('HINCRBY', perfKey, status, 1)
      redis.call('HINCRBY', statsKey, status, 1)
      if ran then
        redis.call('HINCRBY', perfKey, 'dur_ms_sum', math.floor(durMS))
        redis.call('HINCRBY', perfKey, latencyField(durMS), 1)
      end
      if q ~= '' then
        safeIncr(perfKey, 'q:' .. q .. ':' .. status, 'q:_other:' .. status, 1, MAX_PERF_FIELDS)
        safeIncr(statsKey, 'q:' .. q .. ':' .. status, 'q:_other:' .. status, 1, MAX_STATS_FIELDS)
        if ran then
          local dFloor = math.floor(durMS)
          safeIncr(perfKey, 'q:' .. q .. ':dur', 'q:_other:dur', dFloor, MAX_PERF_FIELDS)
          safeIncr(statsKey, 'q:' .. q .. ':dur', 'q:_other:dur', dFloor, MAX_STATS_FIELDS)
        end
      end
      if jt ~= '' then
        safeIncr(perfKey, 't:' .. jt .. ':' .. status, 't:_other:' .. status, 1, MAX_PERF_FIELDS)
        safeIncr(statsKey, 't:' .. jt .. ':' .. status, 't:_other:' .. status, 1, MAX_STATS_FIELDS)
        if ran then
          safeIncr(perfKey, 't:' .. jt .. ':dur', 't:_other:dur', math.floor(durMS), MAX_PERF_FIELDS)
        end
      end
      redis.call('EXPIRE', perfKey, 172800)

      if (status == 'retry' or status == 'resched') and outboxData ~= '' then
        redis.call('RPUSH', delayOutbox, outboxData)
      elseif status == 'dlt' and outboxData ~= '' then
        redis.call('RPUSH', dltOutbox, outboxData)
      end
    end

    if status == 'ok' or status == 'expired' or (status == 'dlt' and fenceMatch) then
      releaseUniq(uniqArg, jid, false)
    elseif (status == 'retry' or status == 'resched') and fenceMatch then
      releaseUniq(uniqArg, jid, true)
    end

    local bitStatus = status
    if status == 'expired' then bitStatus = 'ok' end
    if bitStatus == 'ok' or fenceMatch then
      applyBatchBit(bid, bseq, bitStatus)
    end
  end

  i = i + 8
end

return acked
