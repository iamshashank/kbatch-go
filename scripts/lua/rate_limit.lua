-- rate_limit: one atomic admission check for the three limiter kinds shared by Go and Ruby.
--
-- KEYS[1] limiter key (kb:rl:<name>)
-- ARGV[1] kind     'concurrent' | 'window' | 'bucket'
-- ARGV[2] limit    max holders / hits
-- ARGV[3] span_ms  concurrent: lease duration (a crashed holder frees its slot after this)
--                  window:     sliding window length (O(1) 25-sub-bucket ring hash, ~260B max)
--                  bucket:     fixed-window length (windows are aligned to the epoch)
-- ARGV[4] now_ms
-- ARGV[5] token    unique holder / hit id
--
-- Returns {allowed, retry_in_ms}: allowed is 1 when the caller may proceed (concurrent: the
-- token now holds a slot until released with ZREM or until the lease expires), 0 otherwise.
local key = KEYS[1]
local kind = ARGV[1]
local limit = tonumber(ARGV[2])
local span = tonumber(ARGV[3])
local now = tonumber(ARGV[4])
local token = ARGV[5]

if kind == 'concurrent' then
  if limit > 50000 then limit = 50000 end
  redis.call('ZREMRANGEBYSCORE', key, '-inf', now)
  if redis.call('ZCARD', key) < limit then
    redis.call('ZADD', key, now + span, token)
    redis.call('PEXPIRE', key, span + 1000)
    return {1, 0}
  end
  local first = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
  local wait = tonumber(first[2]) - now
  if wait < 100 then wait = 100 end
  if wait > 1000 then wait = 1000 end
  return {0, wait}

elseif kind == 'window' then
  -- O(1)-memory sliding window using at most 26 sub-buckets in a single Hash on KEYS[1].
  -- Memory stays ~260 bytes whether limit is 3 or 100,000,000, and works on Redis Cluster.
  local kt = redis.call('TYPE', key)['ok']
  if kt ~= 'none' and kt ~= 'hash' then
    redis.call('DEL', key)
  end
  local step = math.floor(span / 25)
  if step < 1 then step = 1 end
  local curB = now - (now % step)
  local expireCutoff = now - span - step

  local raw = redis.call('HGETALL', key)
  local total = 0
  local oldestB = nil
  for i = 1, #raw, 2 do
    local b = tonumber(raw[i])
    local cnt = tonumber(raw[i + 1]) or 0
    if not b or b <= expireCutoff then
      redis.call('HDEL', key, raw[i])
    else
      total = total + cnt
      if oldestB == nil or b < oldestB then
        oldestB = b
      end
    end
  end

  if total < limit then
    redis.call('HINCRBY', key, tostring(curB), 1)
    redis.call('PEXPIRE', key, span + step + 1000)
    return {1, 0}
  end

  local wait = span
  if oldestB ~= nil then
    wait = (oldestB + step + span) - now
  end
  if wait > span then wait = span end
  local minWait = 50
  if span < minWait then minWait = span end
  if minWait < 1 then minWait = 1 end
  if wait < minWait then wait = minWait end
  return {0, wait}

else -- bucket
  local start = now - (now % span)
  local k = key .. ':' .. start
  local n = redis.call('INCR', k)
  if n == 1 then redis.call('PEXPIRE', k, span + 1000) end
  if n <= limit then return {1, 0} end
  redis.call('DECR', k) -- a rejected hit must not eat the next caller's budget
  local wait = start + span - now
  if wait < 50 then wait = 50 end
  return {0, wait}
end
