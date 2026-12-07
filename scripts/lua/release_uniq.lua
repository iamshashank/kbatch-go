local cur = redis.call('GET', KEYS[1])
if cur == ARGV[1] or (ARGV[2] and ARGV[2] ~= '' and cur == ARGV[2]) then
  return redis.call('DEL', KEYS[1])
end
return 0
