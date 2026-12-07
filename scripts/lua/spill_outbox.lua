-- spill_outbox: atomically bounds client spill into kb:outbox:callbacks so a prolonged Kafka
-- outage can never blow up Redis coordinator memory.
--
-- KEYS[1] kb:outbox:callbacks
-- KEYS[2] kb:stats:total
-- ARGV[1] max_len (<= 0 defaults to 100000)
-- ARGV[2..] envelope JSON payloads
local outboxKey = KEYS[1]
local statsKey = KEYS[2]
local maxLen = tonumber(ARGV[1]) or 100000
if maxLen <= 0 then maxLen = 100000 end

local curLen = redis.call('LLEN', outboxKey)
local avail = maxLen - curLen
if avail <= 0 then
  return 0
end

local total = #ARGV - 1
local toPush = total
if toPush > avail then
  toPush = avail
end

for i = 1, toPush do
  redis.call('RPUSH', outboxKey, ARGV[i + 1])
end
if toPush > 0 then
  redis.call('HINCRBY', statsKey, 'spooled', toPush)
end
return toPush
