local offKey = KEYS[1]
local readyKey = KEYS[2]
local activeKey = KEYS[3]

local part = ARGV[1]
local desc = ARGV[2]
local cap = tonumber(ARGV[3]) or 5000
local MAX_ACTIVE_QUEUES = 512

local lastOff = tonumber(redis.call('HGET', offKey, part) or '-1')
local curLen = redis.call('LLEN', readyKey)
local accepted = 0
local highest = lastOff
local pushedAny = false

-- Guard against runaway dynamic queue names spawning thousands of 5,000-item Redis ready lists.
local queueAllowed = (curLen > 0) or (redis.call('SISMEMBER', activeKey, desc) == 1) or (redis.call('SCARD', activeKey) < MAX_ACTIVE_QUEUES)

local pushed = 0
local function flushPerf(field)
  if pushed > 0 then
    local t = redis.call('TIME')
    local k = 'kb:perf:min:' .. math.floor(tonumber(t[1]) / 60)
    redis.call('HINCRBY', k, field, pushed)
    redis.call('EXPIRE', k, 172800)
  end
end
local i = 4
while i <= #ARGV do
  local off = tonumber(ARGV[i])
  local item = ARGV[i + 1]
  if off <= lastOff then
    accepted = accepted + 1
    if off > highest then highest = off end
  else
    if not queueAllowed or curLen >= cap then
      if pushedAny then
        redis.call('SADD', activeKey, desc)
      end
      if highest > lastOff then
        redis.call('HSET', offKey, part, tostring(highest))
      end
      flushPerf('ingested')
      return {accepted, 1, highest}
    end
    redis.call('RPUSH', readyKey, item)
    pushed = pushed + 1
    curLen = curLen + 1
    accepted = accepted + 1
    highest = off
    pushedAny = true
  end
  i = i + 2
end

if pushedAny then
  redis.call('SADD', activeKey, desc)
end
if highest > lastOff then
  redis.call('HSET', offKey, part, tostring(highest))
end
flushPerf('ingested')
return {accepted, 0, highest}
