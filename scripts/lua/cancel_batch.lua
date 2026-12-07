local bkey = KEYS[1]
local bid = ARGV[1]
local nowMS = tonumber(ARGV[2]) or 0
local chan = ARGV[3]
local finTTL = tonumber(ARGV[4]) or 86400
local keepMS = math.max(finTTL * 1000, 172800000)

redis.call('ZADD', KEYS[4], nowMS, bid)
redis.call('ZREMRANGEBYSCORE', KEYS[4], '-inf', nowMS - keepMS)
local cCard = redis.call('ZCARD', KEYS[4])
if cCard > 200000 then
  redis.call('ZREMRANGEBYRANK', KEYS[4], 0, cCard - 200001)
end
redis.call('PUBLISH', chan, 'cancel:' .. bid)

if redis.call('EXISTS', bkey) == 0 then
  return 0
end

local prev = redis.call('HGET', bkey, 'status')
if prev == 'cancelled' or prev == 'success' or prev == 'complete' then
  return 0
end

redis.call('HSET', bkey, 'status', 'cancelled', 'finished_at_ms', tostring(nowMS))
redis.call('HDEL', bkey, 'seq', 'on_complete_env', 'on_success_env', 'on_death_env')
redis.call('EXPIRE', bkey, finTTL)
redis.call('DEL', bkey .. ':seq', bkey .. ':touchbit', bkey .. ':okbit', bkey .. ':failbit')
redis.call('ZREM', KEYS[2], bid)
redis.call('ZADD', KEYS[3], nowMS, bid)
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', nowMS - keepMS)
local dCard = redis.call('ZCARD', KEYS[3])
if dCard > 200000 then
  redis.call('ZREMRANGEBYRANK', KEYS[3], 0, dCard - 200001)
end
if prev == 'running' then
  redis.call('HINCRBY', KEYS[5], 'running', -1)
end
redis.call('HINCRBY', KEYS[5], 'cancelled', 1)
return 1
