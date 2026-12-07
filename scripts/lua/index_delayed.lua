local offKey = KEYS[1]
local pendingKey = KEYS[2]
local part = ARGV[1]
local cap = tonumber(ARGV[2]) or 50000

local lastOff = tonumber(redis.call('HGET', offKey, part) or '-1')
local curCard = redis.call('ZCARD', pendingKey)
local highest = lastOff
local accepted = 0
local pushed = 0

local function flushPerf(field)
  if pushed > 0 then
    local t = redis.call('TIME')
    local k = 'kb:perf:min:' .. math.floor(tonumber(t[1]) / 60)
    redis.call('HINCRBY', k, field, pushed)
    redis.call('EXPIRE', k, 172800)
  end
end

local i = 3
while i <= #ARGV do
  local off = tonumber(ARGV[i])
  local runAt = tonumber(ARGV[i + 1]) or 0
  local member = ARGV[i + 2]
  if off <= lastOff then
    accepted = accepted + 1
    if off > highest then highest = off end
  else
    if curCard >= cap then
      if highest > lastOff then
        redis.call('HSET', offKey, part, tostring(highest))
      end
      flushPerf('scheduled')
      return {accepted, 1, highest}
    end
    local added = redis.call('ZADD', pendingKey, runAt, member)
    curCard = curCard + (tonumber(added) or 0)
    accepted = accepted + 1
    pushed = pushed + 1
    highest = off
  end
  i = i + 3
end

if highest > lastOff then
  redis.call('HSET', offKey, part, tostring(highest))
end
flushPerf('scheduled')
return {accepted, 0, highest}
