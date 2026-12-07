-- delete_batch: atomically deletes a batch and its bitmaps, updates kb:b:counts without drift,
-- and publishes a cancellation tombstone if the batch was still running so queued/delayed jobs
-- on Kafka skip execution and never resurrect deleted Redis keys.
--
-- KEYS[1]  kb:b:<bid>
-- KEYS[2]  kb:b:<bid>:seq
-- KEYS[3]  kb:b:<bid>:touchbit
-- KEYS[4]  kb:b:<bid>:okbit
-- KEYS[5]  kb:b:<bid>:failbit
-- KEYS[6]  kb:b:index:all
-- KEYS[7]  kb:b:index:running
-- KEYS[8]  kb:b:index:done
-- KEYS[9]  kb:b:index:cancelled
-- KEYS[10] kb:b:counts
-- KEYS[11] kb:audit
-- ARGV[1]  bid
-- ARGV[2]  now_ms
-- ARGV[3]  cfg_channel (kb:cfg:changed)
-- ARGV[4]  cancel_keep_ms (default 172800000 = 48h)
-- ARGV[5]  max_idx (default 200000)
-- ARGV[6]  audit_json (optional)
local bkey = KEYS[1]
local bid = ARGV[1]
local nowMS = tonumber(ARGV[2]) or 0
local chan = ARGV[3] or ''
local keepMS = tonumber(ARGV[4]) or 172800000
local maxIdx = tonumber(ARGV[5]) or 200000
local auditJSON = ARGV[6] or ''

local prev = redis.call('HGET', bkey, 'status')
local existed = (prev ~= false and prev ~= nil)

if prev == 'running' or prev == 'complete' or prev == 'success' or prev == 'cancelled' then
  local rem = redis.call('HINCRBY', KEYS[10], prev, -1)
  if rem < 0 then
    redis.call('HSET', KEYS[10], prev, '0')
  end
end

if prev == 'running' then
  redis.call('ZADD', KEYS[9], nowMS, bid)
  redis.call('ZREMRANGEBYSCORE', KEYS[9], '-inf', nowMS - keepMS)
  local cCard = redis.call('ZCARD', KEYS[9])
  if cCard > maxIdx then
    redis.call('ZREMRANGEBYRANK', KEYS[9], 0, cCard - maxIdx - 1)
  end
  if chan ~= '' then
    redis.call('PUBLISH', chan, 'cancel:' .. bid)
  end
else
  redis.call('ZREM', KEYS[9], bid)
end

redis.call('DEL', KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5])
redis.call('ZREM', KEYS[6], bid)
redis.call('ZREM', KEYS[7], bid)
redis.call('ZREM', KEYS[8], bid)

if auditJSON ~= '' then
  redis.call('LPUSH', KEYS[11], auditJSON)
  redis.call('LTRIM', KEYS[11], 0, 999)
end

if existed then
  return 1
end
return 0
