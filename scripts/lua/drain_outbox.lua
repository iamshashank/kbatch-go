local src = KEYS[1]
local dst = KEYS[2]
local limit = tonumber(ARGV[1]) or 200
local out = {}

-- First return any leftover items already in dst from an earlier partial flush on this pod.
local existing = redis.call('LRANGE', dst, 0, limit - 1)
if existing and #existing > 0 then
  return existing
end

for _ = 1, limit do
  local v = redis.call('LPOP', src)
  if not v then break end
  redis.call('RPUSH', dst, v)
  out[#out + 1] = v
end
return out
