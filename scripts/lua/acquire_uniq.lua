-- acquire_uniq: acquires or re-enters a uniqueness lock for owner token ARGV[1] with TTL ARGV[2] sec.
-- Re-entrant for the same owner token (ARGV[1]) or legacy job_id (ARGV[3]) so a reclaimed lease
-- retrying the same job_id never deadlocks against its own prior lock.
local cur = redis.call('GET', KEYS[1])
local tok = ARGV[1]
local ttl = tonumber(ARGV[2]) or 86400
local jid = ARGV[3] or ''
if cur == false then
  redis.call('SET', KEYS[1], tok, 'EX', ttl)
  return 1
end
if cur == tok or (jid ~= '' and cur == jid) then
  redis.call('SET', KEYS[1], tok, 'EX', ttl)
  return 1
end
return 0
