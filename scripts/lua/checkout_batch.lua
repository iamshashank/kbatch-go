local activeKey = KEYS[1]
local pausedQKey = KEYS[2]
local pausedTKey = KEYS[3]
local weightsKey = KEYS[4]
local capsKey = KEYS[5]
local leasesKey = KEYS[6]
local fenceSeqKey = KEYS[7]

local rt = ARGV[1]
local wid = ARGV[2]
local maxCount = tonumber(ARGV[3]) or 1
local leaseMS = tonumber(ARGV[4]) or 180000
local nowMS = tonumber(ARGV[5]) or 0
local defWeight = tonumber(ARGV[6]) or 1
local budget = tonumber(ARGV[7]) or 200
local defCap = tonumber(ARGV[8]) or 0
local sumW = tonumber(ARGV[9]) or 1
if sumW <= 0 then sumW = 1 end

local allowAll = (#ARGV < 10)
local allowed = {}
for idx = 10, #ARGV do
  allowed[ARGV[idx]] = true
end

local out = {}
local claimed = 0
local expMS = nowMS + leaseMS

local function splitFields(hdr)
  local fields = {}
  local start = 1
  for _ = 1, 10 do
    local pos = string.find(hdr, '\t', start, true)
    if not pos then break end
    fields[#fields + 1] = string.sub(hdr, start, pos - 1)
    start = pos + 1
  end
  fields[#fields + 1] = string.sub(hdr, start)
  return fields
end

local function recordCheckout(item)
  local nl = string.find(item, '\n', 1, true)
  if not nl then return end
  local hdr = string.sub(item, 1, nl - 1)
  local payload = string.sub(item, nl + 1)
  local f = splitFields(hdr)
  local jid = f[1] or ''
  if jid == '' then return end

  local fence = redis.call('INCR', fenceSeqKey)
  local fStr = tostring(fence)
  local infKey = 'kb:inflight:' .. jid

  redis.call('HSET', infKey,
    'id', jid,
    'fence', fStr,
    'wid', wid,
    'rt', f[2] or rt,
    'q', f[3] or 'default',
    'lane', f[4] or '',
    'tnt', f[5] or '',
    'bid', f[6] or '',
    'bseq', f[7] or '0',
    'att', f[8] or '0',
    'max_att', f[9] or '5',
    'ufp', f[10] or '',
    'type', f[11] or '',
    'chk_at', tostring(nowMS),
    'data', payload
  )
  redis.call('ZADD', leasesKey, expMS, jid)
  out[#out + 1] = jid
  out[#out + 1] = fStr
  out[#out + 1] = payload
  claimed = claimed + 1
end

-- 1. Collect active plain queues matching this runtime and sort lexicographically by zero-padded priority.
local descs = redis.call('SMEMBERS', activeKey)
local rtPrefix = rt .. ':'
local matchingDescs = {}
for i = 1, #descs do
  local d = descs[i]
  if string.sub(d, 1, #rtPrefix) == rtPrefix then
    matchingDescs[#matchingDescs + 1] = d
  end
end
table.sort(matchingDescs)

-- Drain high-priority plain queues (prio < 050) first, then WFQ fair lanes, then normal/low plain queues.
local function drainPlainRange(minPrio, maxPrio)
  for i = 1, #matchingDescs do
    if claimed >= maxCount then return end
    local d = matchingDescs[i]
    -- format: "<rt>:<3digitPrio>:<queue>"
    local pStr = string.sub(d, #rtPrefix + 1, #rtPrefix + 3)
    local qName = string.sub(d, #rtPrefix + 5)
    local pNum = tonumber(pStr) or 50
    if pNum >= minPrio and pNum <= maxPrio then
      if (allowAll or allowed[qName]) and redis.call('SISMEMBER', pausedQKey, qName) == 0 then
        local rKey = 'kb:q:' .. d .. ':ready'
        while claimed < maxCount do
          local item = redis.call('LPOP', rKey)
          if not item then
            redis.call('SREM', activeKey, d)
            break
          end
          recordCheckout(item)
        end
      end
    end
  end
end

local function drainFairLane(lane)
  if not allowAll and not allowed['fair:' .. lane] and not allowed['fair'] then
    return
  end
  if redis.call('SISMEMBER', pausedQKey, 'fair:' .. lane) == 1 then
    return
  end
  local ringKey = 'kb:fair:' .. lane .. ':ring:' .. rt
  local vtKey = 'kb:fair:' .. lane .. ':vtime:' .. rt
  local infCntKey = 'kb:fair:' .. lane .. ':inflight_cnt'

  while claimed < maxCount do
    local members = redis.call('ZRANGE', ringKey, 0, 31)
    if not members or #members == 0 then return end

    local poppedInPass = false
    for round = 1, 2 do
      local fallback = (round == 2)
      for i = 1, #members do
        local tnt = members[i]
        if redis.call('SISMEMBER', pausedTKey, tnt) == 0 then
          local tin = tonumber(redis.call('HGET', infCntKey, tnt) or '0') or 0
          if tin < 0 then tin = 0 end

          local w = tonumber(redis.call('HGET', weightsKey, tnt) or '') or defWeight
          if w <= 0 then w = defWeight end

          local tCap = tonumber(redis.call('HGET', capsKey, tnt) or '') or defCap
          local canRun = false
          if fallback then
            canRun = (tCap <= 0 or tin < tCap)
          else
            local share = math.floor(budget * w / sumW)
            if share < 1 then share = 1 end
            if tCap > 0 and tCap < share then share = tCap end
            canRun = (tin < share)
          end

          if canRun then
            local rKey = 'kb:fair:' .. lane .. ':ready:' .. rt .. ':' .. tnt
            local item = redis.call('LPOP', rKey)
            if item then
              if lane == 'throughput' then
                local curVT = tonumber(redis.call('ZSCORE', ringKey, tnt) or '0') or 0
                local nextVT = curVT + (1.0 / w)
                redis.call('HSET', vtKey, tnt, tostring(nextVT))
                if redis.call('LLEN', rKey) == 0 then
                  redis.call('ZREM', ringKey, tnt)
                else
                  redis.call('ZADD', ringKey, nextVT, tnt)
                end
              else
                if redis.call('LLEN', rKey) == 0 then
                  redis.call('ZREM', ringKey, tnt)
                end
              end
              redis.call('HINCRBY', infCntKey, tnt, 1)
              recordCheckout(item)
              poppedInPass = true
              break
            else
              redis.call('ZREM', ringKey, tnt)
            end
          end
        end
      end
      if poppedInPass then break end
    end

    if not poppedInPass then
      return
    end
  end
end

drainPlainRange(0, 49)
if claimed < maxCount then drainFairLane('time') end
if claimed < maxCount then drainFairLane('throughput') end
if claimed < maxCount then drainPlainRange(50, 999) end

return out
