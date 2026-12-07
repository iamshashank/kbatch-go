local offKey = KEYS[1]
local part = ARGV[1]
local lane = ARGV[2]
local cap = tonumber(ARGV[3]) or 500

local lastOff = tonumber(redis.call('HGET', offKey, part) or '-1')
local accepted = 0
local highest = lastOff

local pushed = 0
local function flushPerf(field)
  if pushed > 0 then
    local t = redis.call('TIME')
    local k = 'kb:perf:min:' .. math.floor(tonumber(t[1]) / 60)
    redis.call('HINCRBY', k, field, pushed)
    redis.call('EXPIRE', k, 172800)
  end
end
local function minRingScore(ringKey)
  local top = redis.call('ZRANGE', ringKey, 0, 0, 'WITHSCORES')
  if top and #top >= 2 then
    return tonumber(top[2]) or 0
  end
  return 0
end

local i = 4
while i <= #ARGV do
  local off = tonumber(ARGV[i])
  local rt = ARGV[i + 1]
  local tnt = ARGV[i + 2]
  local item = ARGV[i + 3]
  if tnt == '' then tnt = 'default' end

  if off <= lastOff then
    accepted = accepted + 1
    if off > highest then highest = off end
  else
    local ringKey = KEYS[2]
    local vtKey = KEYS[3]
    if rt == 'ruby' then
      ringKey = KEYS[4]
      vtKey = KEYS[5]
    else
      rt = 'go'
    end

    local readyKey = 'kb:fair:' .. lane .. ':ready:' .. rt .. ':' .. tnt
    local qlen = redis.call('LLEN', readyKey)
    -- Bound lane-wide Redis memory even if tens of thousands of tenants burst simultaneously:
    -- divide a 50k global lane budget across currently active tenants in the ring (min 1 per tenant).
    local effCap = cap
    local activeTenants = redis.call('ZCARD', ringKey)
    if activeTenants > 0 then
      local shareCap = math.floor(50000 / activeTenants)
      if shareCap < 1 then shareCap = 1 end
      if shareCap < effCap then effCap = shareCap end
    end
    if qlen >= effCap then
      if highest > lastOff then
        redis.call('HSET', offKey, part, tostring(highest))
      end
      flushPerf('ingested')
      return {accepted, 1, highest}
    end

    -- Start-time WFQ floor: newly active or returning idle tenants enter at max(saved_vt, min_active_vt)
    -- so an idle tenant cannot accumulate historical credit and starve active tenants.
    local savedVT = tonumber(redis.call('HGET', vtKey, tnt) or '0') or 0
    local floorVT = minRingScore(ringKey)
    local effVT = savedVT
    if floorVT > effVT then
      effVT = floorVT
      redis.call('HSET', vtKey, tnt, tostring(effVT))
    end

    redis.call('RPUSH', readyKey, item)
    pushed = pushed + 1
    if redis.call('ZSCORE', ringKey, tnt) == false then
      redis.call('ZADD', ringKey, effVT, tnt)
    end

    accepted = accepted + 1
    highest = off
  end
  i = i + 4
end

if highest > lastOff then
  redis.call('HSET', offKey, part, tostring(highest))
end
flushPerf('ingested')
return {accepted, 0, highest}
