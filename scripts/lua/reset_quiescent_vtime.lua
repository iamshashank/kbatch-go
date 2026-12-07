if redis.call('ZCARD', KEYS[1]) > 0 then
  return 0
end
if redis.call('HLEN', KEYS[3]) > 0 then
  return 0
end
redis.call('DEL', KEYS[2])
redis.call('DEL', KEYS[3])
return 1
