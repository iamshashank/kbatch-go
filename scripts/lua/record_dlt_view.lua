local zkey = KEYS[1]
local hkey = KEYS[2]
local id = ARGV[1]
local ts = tonumber(ARGV[2]) or 0
local maxN = tonumber(ARGV[4]) or 10000

redis.call('HSET', hkey, id, ARGV[3])
redis.call('ZADD', zkey, ts, id)

local count = redis.call('ZCARD', zkey)
if count > maxN then
  local evict = redis.call('ZRANGE', zkey, 0, count - maxN - 1)
  if #evict > 0 then
    redis.call('ZREMRANGEBYRANK', zkey, 0, count - maxN - 1)
    redis.call('HDEL', hkey, unpack(evict))
  end
end
return 1
