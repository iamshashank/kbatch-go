-- mutate_config: single atomic Lua state machine for administrative state & config changes
-- across KBatch::API (Ruby), KBatch::Web, and Go Control Plane. Eliminates read-modify-write
-- races on JSON hashes while recording bounded audit entries and publishing config invalidations.
local op = ARGV[1]

local function appendAudit(auditKey, auditJSON)
  if auditKey and auditKey ~= '' and auditJSON and auditJSON ~= '' then
    redis.call('LPUSH', auditKey, auditJSON)
    redis.call('LTRIM', auditKey, 0, 999)
  end
end

local function decodeObj(raw)
  if not raw or raw == '' then return {} end
  local ok, val = pcall(cjson.decode, raw)
  if ok and type(val) == 'table' then return val end
  return {}
end

-- KEYS[1]=kb:cfg:queues, KEYS[2]=kb:cfg:paused_queues, KEYS[3]=kb:audit
-- ARGV={"queue_pause", queue, is_fair("1"|"0"), paused("1"|"0"), now_ms, chan, audit_json}
if op == 'queue_pause' then
  local q = ARGV[2]
  local isFair = (ARGV[3] == '1')
  local paused = (ARGV[4] == '1')
  local nowMS = tonumber(ARGV[5]) or 0
  local chan = ARGV[6] or ''
  local outJSON = '{}'

  if paused then
    redis.call('SADD', KEYS[2], q)
  else
    redis.call('SREM', KEYS[2], q)
  end

  if not isFair then
    local cfg = decodeObj(redis.call('HGET', KEYS[1], q))
    cfg['queue'] = q
    cfg['paused'] = paused
    cfg['updated_at_ms'] = nowMS
    outJSON = cjson.encode(cfg)
    redis.call('HSET', KEYS[1], q, outJSON)
  end

  appendAudit(KEYS[3], ARGV[7])
  if chan ~= '' then redis.call('PUBLISH', chan, 'queues') end
  return outJSON

-- KEYS[1]=kb:cfg:queues, KEYS[2]=kb:cfg:paused_queues, KEYS[3]=kb:audit
-- ARGV={"queue_config", queue, patch_json, reset("1"|"0"), now_ms, chan, audit_json}
elseif op == 'queue_config' then
  local q = ARGV[2]
  local reset = (ARGV[4] == '1')
  local nowMS = tonumber(ARGV[5]) or 0
  local chan = ARGV[6] or ''

  if reset then
    redis.call('HDEL', KEYS[1], q)
    redis.call('SREM', KEYS[2], q)
    appendAudit(KEYS[3], ARGV[7])
    if chan ~= '' then redis.call('PUBLISH', chan, 'queues') end
    return '{}'
  end

  local cfg = decodeObj(redis.call('HGET', KEYS[1], q))
  local patch = decodeObj(ARGV[3])
  cfg['queue'] = q
  cfg['updated_at_ms'] = nowMS

  if patch['paused'] ~= nil and patch['paused'] ~= cjson.null then
    local p = (patch['paused'] == true)
    cfg['paused'] = p
    if p then redis.call('SADD', KEYS[2], q) else redis.call('SREM', KEYS[2], q) end
  end

  local intFields = {'window_max', 'prefetch', 'max_attempts', 'timeout_ms'}
  for _, f in ipairs(intFields) do
    local v = patch[f]
    if v ~= nil then
      if v == cjson.null or tonumber(v) == 0 then
        cfg[f] = nil
      else
        local n = tonumber(v)
        if n and n > 0 then cfg[f] = math.floor(n) end
      end
    end
  end

  local outJSON = cjson.encode(cfg)
  redis.call('HSET', KEYS[1], q, outJSON)
  appendAudit(KEYS[3], ARGV[7])
  if chan ~= '' then redis.call('PUBLISH', chan, 'queues') end
  return outJSON

-- KEYS[1]=kb:cfg:cron, KEYS[2]=kb:view:cron_state, KEYS[3]=kb:audit
-- ARGV={"cron_upsert", name, spec_json, now_ms, chan, audit_json}
elseif op == 'cron_upsert' then
  local name = ARGV[2]
  local specJSON = ARGV[3]
  local nowMS = tonumber(ARGV[4]) or 0
  local chan = ARGV[5] or ''

  redis.call('HSET', KEYS[1], name, specJSON)
  -- Reset next_run_ms to 0 while preserving last_fire_ms/last_job_id so schedule edits take effect immediately.
  local curStateRaw = redis.call('HGET', KEYS[2], name)
  if curStateRaw and curStateRaw ~= '' then
    local st = decodeObj(curStateRaw)
    st['name'] = name
    st['next_run_ms'] = 0
    st['last_error'] = nil
    st['updated_at_ms'] = nowMS
    redis.call('HSET', KEYS[2], name, cjson.encode(st))
  end

  appendAudit(KEYS[3], ARGV[6])
  if chan ~= '' then redis.call('PUBLISH', chan, 'cron') end
  return specJSON

-- KEYS[1]=kb:cfg:cron, KEYS[2]=kb:view:cron_state, KEYS[3]=kb:audit
-- ARGV={"cron_toggle", name, enabled("1"|"0"), now_ms, chan, audit_json}
elseif op == 'cron_toggle' then
  local name = ARGV[2]
  local enabled = (ARGV[3] == '1')
  local nowMS = tonumber(ARGV[4]) or 0
  local chan = ARGV[5] or ''

  local raw = redis.call('HGET', KEYS[1], name)
  if not raw or raw == '' then
    return nil
  end
  local spec = decodeObj(raw)
  spec['name'] = name
  spec['enabled'] = enabled
  spec['updated_at_ms'] = nowMS
  local outJSON = cjson.encode(spec)
  redis.call('HSET', KEYS[1], name, outJSON)

  if enabled then
    local curStateRaw = redis.call('HGET', KEYS[2], name)
    if curStateRaw and curStateRaw ~= '' then
      local st = decodeObj(curStateRaw)
      st['name'] = name
      st['next_run_ms'] = 0
      st['last_error'] = nil
      st['updated_at_ms'] = nowMS
      redis.call('HSET', KEYS[2], name, cjson.encode(st))
    end
  end

  appendAudit(KEYS[3], ARGV[6])
  if chan ~= '' then redis.call('PUBLISH', chan, 'cron') end
  return outJSON

-- KEYS[1]=kb:cfg:cron, KEYS[2]=kb:view:cron_state, KEYS[3]=kb:audit
-- ARGV={"cron_delete", name, chan, audit_json}
elseif op == 'cron_delete' then
  local name = ARGV[2]
  local chan = ARGV[3] or ''
  local removed = redis.call('HDEL', KEYS[1], name)
  redis.call('HDEL', KEYS[2], name)
  appendAudit(KEYS[3], ARGV[4])
  if chan ~= '' then redis.call('PUBLISH', chan, 'cron') end
  return removed

-- KEYS[1]=kb:cfg:tenant_weights, KEYS[2]=kb:cfg:tenant_caps, KEYS[3]=kb:cfg:paused_tenants, KEYS[4]=kb:audit
-- ARGV={"tenant_config", tnt, w_mode("keep"|"set"|"del"), w_val, c_mode("keep"|"set"|"del"), c_val, p_mode("keep"|"1"|"0"), chan, audit_json}
elseif op == 'tenant_config' then
  local tnt = ARGV[2]
  local wMode, wVal = ARGV[3], ARGV[4]
  local cMode, cVal = ARGV[5], ARGV[6]
  local pMode = ARGV[7]
  local chan = ARGV[8] or ''

  if wMode == 'set' then
    redis.call('HSET', KEYS[1], tnt, wVal)
  elseif wMode == 'del' then
    redis.call('HDEL', KEYS[1], tnt)
  end

  if cMode == 'set' then
    redis.call('HSET', KEYS[2], tnt, cVal)
  elseif cMode == 'del' then
    redis.call('HDEL', KEYS[2], tnt)
  end

  if pMode == '1' then
    redis.call('SADD', KEYS[3], tnt)
  elseif pMode == '0' then
    redis.call('SREM', KEYS[3], tnt)
  end

  appendAudit(KEYS[4], ARGV[9])
  if chan ~= '' then
    local topic = (pMode ~= 'keep' and wMode == 'keep' and cMode == 'keep') and 'paused_tenants' or 'tenant_weights'
    redis.call('PUBLISH', chan, topic)
  end
  return 1

-- KEYS[1]=kb:cfg:tenant_guard, KEYS[2]=kb:audit
-- ARGV={"tenant_guard", enabled, min_samples, threshold, action, chan, audit_json}
elseif op == 'tenant_guard' then
  redis.call('HSET', KEYS[1],
    'enabled', ARGV[2],
    'min_samples', ARGV[3],
    'error_rate_threshold', ARGV[4],
    'action', ARGV[5]
  )
  appendAudit(KEYS[2], ARGV[7])
  if (ARGV[6] or '') ~= '' then redis.call('PUBLISH', ARGV[6], 'tenant_guard') end
  return 1

-- KEYS[1]=kb:cfg:cluster, KEYS[2]=kb:audit
-- ARGV={"cluster_config", field, mode("set"|"del"), value, chan, audit_json}
elseif op == 'cluster_config' then
  local field = ARGV[2] or ''
  local mode = ARGV[3] or 'set'
  local val = ARGV[4] or ''
  local chan = ARGV[5] or ''
  if field == '' then return 0 end
  if mode == 'del' then
    redis.call('HDEL', KEYS[1], field)
  else
    redis.call('HSET', KEYS[1], field, val)
  end
  appendAudit(KEYS[2], ARGV[6])
  if chan ~= '' then redis.call('PUBLISH', chan, 'cluster_config') end
  return 1

-- KEYS[1]=kb:sched:pending, KEYS[2]=kb:audit
-- ARGV={"sched_run_now", now_ms, audit_json, member1, member2, ...}
elseif op == 'sched_run_now' then
  local nowMS = tonumber(ARGV[2]) or 0
  local moved = 0
  for i = 4, #ARGV do
    local m = ARGV[i]
    if m and m ~= '' then
      moved = moved + (tonumber(redis.call('ZADD', KEYS[1], 'XX', 'CH', nowMS, m)) or 0)
    end
  end
  if moved > 0 then appendAudit(KEYS[2], ARGV[3]) end
  return moved

-- KEYS[1]=kb:view:dlt:index, KEYS[2]=kb:view:dlt:items, KEYS[3]=kb:audit
-- ARGV={"dlt_delete", clear_all("1"|"0"), audit_json, id1, id2, ...}
elseif op == 'dlt_delete' then
  local clearAll = (ARGV[2] == '1')
  local removed = 0
  if clearAll then
    removed = redis.call('ZCARD', KEYS[1])
    redis.call('DEL', KEYS[1], KEYS[2])
  else
    for i = 4, #ARGV do
      local id = ARGV[i]
      if id and id ~= '' then
        removed = removed + redis.call('ZREM', KEYS[1], id)
        redis.call('HDEL', KEYS[2], id)
      end
    end
  end
  if removed > 0 or clearAll then appendAudit(KEYS[3], ARGV[3]) end
  return removed

-- KEYS[1]=kb:ops:commands
-- ARGV={"enqueue_op", max_pending, cmd_json}
elseif op == 'enqueue_op' then
  local maxPending = tonumber(ARGV[2]) or 10000
  if redis.call('LLEN', KEYS[1]) >= maxPending then
    return 0
  end
  redis.call('RPUSH', KEYS[1], ARGV[3])
  return 1
end

return redis.error_reply('unknown mutate_config op: ' .. tostring(op))
