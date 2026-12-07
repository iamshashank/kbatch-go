local leasesKey = KEYS[1]
local fenceSeqKey = KEYS[2]
local nowMS = tonumber(ARGV[1]) or 0
local graceMS = tonumber(ARGV[2]) or 30000
local limit = tonumber(ARGV[3]) or 100

local expired = redis.call('ZRANGEBYSCORE', leasesKey, '-inf', nowMS, 'LIMIT', 0, limit)
local out = {}

for i = 1, #expired do
  local jid = expired[i]
  local infKey = 'kb:inflight:' .. jid
  if redis.call('EXISTS', infKey) == 0 then
    -- The payload is gone (only possible if Redis evicted or lost the inflight hash): count it
    -- so the loss is visible instead of silently dropping the lease.
    redis.call('ZREM', leasesKey, jid)
    local t = redis.call('TIME')
    local pk = 'kb:perf:min:' .. math.floor(tonumber(t[1]) / 60)
    redis.call('HINCRBY', pk, 'lost', 1)
    redis.call('EXPIRE', pk, 172800)
    redis.call('LPUSH', 'kb:view:alerts', cjson.encode({type = 'orphan_lease_without_payload', job_id = jid, at_ms = nowMS}))
    redis.call('LTRIM', 'kb:view:alerts', 0, 199)
  else
    local newFence = tostring(redis.call('INCR', fenceSeqKey))
    redis.call('HSET', infKey, 'fence', newFence, 'wid', 'control:reclaimer')
    redis.call('ZADD', leasesKey, nowMS + graceMS, jid)
    local data = redis.call('HGET', infKey, 'data') or ''
    local bid = redis.call('HGET', infKey, 'bid') or ''
    local bseq = redis.call('HGET', infKey, 'bseq') or '0'
    local ufp = redis.call('HGET', infKey, 'ufp') or ''
    out[#out + 1] = jid
    out[#out + 1] = newFence
    out[#out + 1] = data
    out[#out + 1] = bid
    out[#out + 1] = bseq
    out[#out + 1] = ufp
  end
end

return out
