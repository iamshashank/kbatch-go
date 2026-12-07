local leasesKey = KEYS[1]
local expMS = tonumber(ARGV[1]) or 0
local renewed = 0

local i = 2
while i <= #ARGV do
  local jid = ARGV[i]
  local fence = ARGV[i + 1]
  local curFence = redis.call('HGET', 'kb:inflight:' .. jid, 'fence')
  if curFence == fence then
    redis.call('ZADD', leasesKey, expMS, jid)
    renewed = renewed + 1
  end
  i = i + 2
end
return renewed
