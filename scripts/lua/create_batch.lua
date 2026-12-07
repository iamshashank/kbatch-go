local bkey = KEYS[1]
if redis.call('HSETNX', bkey, 'id', ARGV[1]) == 0 then
  return 0
end

local nowMS = tonumber(ARGV[3]) or 0
local ttl = tonumber(ARGV[4]) or 1814400
local maxIdx = tonumber(ARGV[5]) or 200000

redis.call('HSET', bkey,
  'description', ARGV[2],
  'status', 'running',
  'total_jobs', '0',
  'touched_count', '0',
  'completed_count', '0',
  'failed_count', '0',
  'created_at_ms', tostring(nowMS),
  'locked_at_ms', '',
  'finished_at_ms', '',
  'on_complete_env', ARGV[6],
  'on_success_env', ARGV[7],
  'on_death_env', ARGV[8] or ''
)
redis.call('EXPIRE', bkey, ttl)

redis.call('ZADD', KEYS[2], nowMS, ARGV[1])
local allCard = redis.call('ZCARD', KEYS[2])
if allCard > maxIdx then
  redis.call('ZREMRANGEBYRANK', KEYS[2], 0, allCard - maxIdx - 1)
end

redis.call('ZADD', KEYS[3], nowMS, ARGV[1])
redis.call('HINCRBY', KEYS[4], 'running', 1)
return 1
