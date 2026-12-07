local bkey = KEYS[1]
local legacySeqKey = KEYS[2]
local delta = tonumber(ARGV[1]) or 0
local ttl = tonumber(ARGV[2]) or 1814400

if redis.call('EXISTS', bkey) == 0 then
  return {0, 'not_found', 0, 0}
end

local status = redis.call('HGET', bkey, 'status')
if status == 'cancelled' then
  return {0, 'cancelled', 0, 0}
end

if delta > 0 then
  local locked = redis.call('HGET', bkey, 'locked_at_ms')
  if locked and locked ~= '' then
    return {0, 'already_sealed', 0, 0}
  end
  -- Rolling-upgrade migration: fold any legacy separate :seq key into bkey['seq'] once.
  if legacySeqKey and legacySeqKey ~= '' and redis.call('EXISTS', legacySeqKey) == 1 and redis.call('HEXISTS', bkey, 'seq') == 0 then
    local legacySeq = tonumber(redis.call('GET', legacySeqKey) or '0') or 0
    redis.call('HSET', bkey, 'seq', tostring(legacySeq))
    redis.call('DEL', legacySeqKey)
  end
  local newTotal = redis.call('HINCRBY', bkey, 'total_jobs', delta)
  local seqEnd = redis.call('HINCRBY', bkey, 'seq', delta)
  redis.call('EXPIRE', bkey, ttl)
  local seqStart = seqEnd - delta + 1
  return {1, seqStart, seqEnd, newTotal}
elseif delta < 0 then
  local newTotal = redis.call('HINCRBY', bkey, 'total_jobs', delta)
  if newTotal < 0 then
    redis.call('HSET', bkey, 'total_jobs', '0')
    newTotal = 0
  end
  return {1, 0, 0, newTotal}
end

return {1, 0, 0, tonumber(redis.call('HGET', bkey, 'total_jobs') or '0')}
