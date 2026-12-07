local bkey = KEYS[1]
if redis.call('EXISTS', bkey) == 0 then
  return {0, 'not_found'}
end

local status = redis.call('HGET', bkey, 'status')
if status == 'cancelled' then
  return {0, 'cancelled'}
end

local existingLock = redis.call('HGET', bkey, 'locked_at_ms')
if existingLock and existingLock ~= '' then
  return {1, status}
end

local nowMS = ARGV[2]
local runTTL = tonumber(ARGV[3]) or 1814400
local finTTL = tonumber(ARGV[4]) or 86400

redis.call('HSET', bkey, 'locked_at_ms', nowMS)
redis.call('HDEL', bkey, 'seq')
if KEYS[5] and KEYS[5] ~= '' then
  redis.call('DEL', KEYS[5])
end

local total = tonumber(redis.call('HGET', bkey, 'total_jobs') or '0')
local touched = tonumber(redis.call('HGET', bkey, 'touched_count') or '0')
local completed = tonumber(redis.call('HGET', bkey, 'completed_count') or '0')
local failed = tonumber(redis.call('HGET', bkey, 'failed_count') or '0')

if total > 0 and (completed + failed) < total then
  local maxBit = total - 1
  if redis.call('GETBIT', KEYS[2], maxBit) == 0 then redis.call('SETBIT', KEYS[2], maxBit, 0) end
  if redis.call('GETBIT', KEYS[3], maxBit) == 0 then redis.call('SETBIT', KEYS[3], maxBit, 0) end
  if redis.call('GETBIT', KEYS[4], maxBit) == 0 then redis.call('SETBIT', KEYS[4], maxBit, 0) end
  redis.call('EXPIRE', KEYS[2], runTTL)
  redis.call('EXPIRE', KEYS[3], runTTL)
  redis.call('EXPIRE', KEYS[4], runTTL)
end

local onComp = redis.call('HGET', bkey, 'on_complete_env') or ''
local onSucc = redis.call('HGET', bkey, 'on_success_env') or ''

if touched >= total and onComp ~= '' then
  if redis.call('HSETNX', bkey, 'complete_cb_at', nowMS) == 1 then
    redis.call('RPUSH', KEYS[9], onComp)
  end
end

if completed >= total and onSucc ~= '' then
  if redis.call('HSETNX', bkey, 'success_cb_at', nowMS) == 1 then
    redis.call('RPUSH', KEYS[9], onSucc)
  end
end

if (completed + failed) >= total and status == 'running' then
  local termStatus = 'complete'
  if failed == 0 then termStatus = 'success' end
  redis.call('HSET', bkey, 'status', termStatus, 'finished_at_ms', nowMS)
  redis.call('ZREM', KEYS[6], ARGV[1])
  local nowNum = tonumber(nowMS) or 0
  redis.call('ZADD', KEYS[7], nowNum, ARGV[1])
  redis.call('ZREMRANGEBYSCORE', KEYS[7], '-inf', nowNum - math.max(finTTL * 1000, 172800000))
  local dCard = redis.call('ZCARD', KEYS[7])
  if dCard > 200000 then
    redis.call('ZREMRANGEBYRANK', KEYS[7], 0, dCard - 200001)
  end
  redis.call('HINCRBY', KEYS[8], 'running', -1)
  redis.call('HINCRBY', KEYS[8], termStatus, 1)
  redis.call('EXPIRE', bkey, finTTL)
  if termStatus == 'success' then
    -- Succeeded batches never need bitmaps or callback envelopes again: free ~75% of keys immediately.
    redis.call('DEL', KEYS[2], KEYS[3], KEYS[4])
    redis.call('HDEL', bkey, 'on_complete_env', 'on_success_env', 'on_death_env')
  elseif total > 0 then
    redis.call('HDEL', bkey, 'on_complete_env', 'on_death_env')
    redis.call('EXPIRE', KEYS[2], finTTL)
    redis.call('EXPIRE', KEYS[3], finTTL)
    redis.call('EXPIRE', KEYS[4], finTTL)
  end
  return {1, termStatus}
end

redis.call('EXPIRE', bkey, runTTL)
return {1, 'running'}
