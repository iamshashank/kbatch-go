if redis.call('SET', KEYS[1], ARGV[2], 'NX', 'EX', tonumber(ARGV[5]) or 604800) == false then
  redis.call('HSET', KEYS[2], ARGV[1], ARGV[3])
  return 0
end
redis.call('HSET', KEYS[2], ARGV[1], ARGV[3])
redis.call('RPUSH', KEYS[3], ARGV[4])
return 1
