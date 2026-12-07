local pendingKey = KEYS[1]
local inflightKey = KEYS[2]
local nowMS = tonumber(ARGV[1]) or 0
local leaseMS = tonumber(ARGV[2]) or 60000
local limit = tonumber(ARGV[3]) or 200

-- 1. Recover any timed-out inflight scheduled pointers back to pending (score = 0 so drained next).
local stale = redis.call('ZRANGEBYSCORE', inflightKey, '-inf', nowMS, 'LIMIT', 0, limit)
for i = 1, #stale do
  redis.call('ZREM', inflightKey, stale[i])
  redis.call('ZADD', pendingKey, 0, stale[i])
end

-- 2. Claim due pointers.
local due = redis.call('ZRANGEBYSCORE', pendingKey, '-inf', nowMS, 'LIMIT', 0, limit)
for i = 1, #due do
  redis.call('ZREM', pendingKey, due[i])
  redis.call('ZADD', inflightKey, nowMS + leaseMS, due[i])
end
return due
