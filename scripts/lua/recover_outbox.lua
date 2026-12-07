-- recover_outbox: returns every item parked in a Control pod's processing list to the head of
-- its outbox (order preserved) so a crashed or restarted pod never strands callbacks, retries,
-- cron fires, or DLT records.
--
-- KEYS[1] processing list (kb:outbox:<name>:proc:<pod_id>)
-- KEYS[2] outbox list     (kb:outbox:<name>)
-- Returns the number of items moved.
local moved = 0
while true do
  local v = redis.call('RPOP', KEYS[1])
  if not v then break end
  redis.call('LPUSH', KEYS[2], v)
  moved = moved + 1
end
return moved
