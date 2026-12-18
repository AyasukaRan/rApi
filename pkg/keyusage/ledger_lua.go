package keyusage

// Window totals are updated with every state transition. History is separate:
// admission only visits candidates and newly expired events, never 30 days of
// traffic. Cleanup yields after bounded batches so it cannot monopolize Redis.
const ledgerLua = `
local op = ARGV[1]
local args = cjson.decode(ARGV[2])
local satellite = ARGV[3] == 'satellite'
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local window_start = now - 86400000
-- An offline satellite must not age out unacknowledged delivery data.
local history_start = satellite and 0 or now - 2592000000
local lease_duration = 900000
local fields = {'i', 'o', 'c', 'r', 'a', 'e', 'u', 'p', 'pi', 'po', 'pc', 'pk'}

local function result(value)
  return cjson.encode(value)
end

` + spendLua + `
local function read_event(id)
  local raw = redis.call('HGET', KEYS[2], id)
  if raw then return cjson.decode(raw) end
end

local function read_total(identity, key)
  local raw = redis.call('HGET', key or KEYS[5], identity)
  local total = raw and cjson.decode(raw) or {}
  for _, field in ipairs(fields) do total[field] = tonumber(total[field]) or 0 end
  return total
end

local function contribution(event)
  local value = {i=0, o=0, c=0, r=1, a=0, e=0, u=0, p=0, pi=0, po=0, pc=0, pk=0}
  if event.status == 'pending' then
    value.p, value.pi, value.po = 1, event.input_tokens, event.output_tokens
    if type(event.cost_usd) == 'number' then value.pc, value.pk = event.cost_usd, 1 end
  else
    value.i, value.o = event.input_tokens, event.output_tokens
    if type(event.cost_usd) == 'number' then
      value.c = event.cost_usd
      if event.cost_actual then value.a = 1 else value.e = 1 end
    else
      value.u = 1
    end
  end
  return value
end

local function change_total(before, after, key)
  key = key or KEYS[5]
  local identity = after and after.key_identity or before.key_identity
  local total = read_total(identity, key)
  local old = before and contribution(before)
  local new = after and contribution(after)
  for _, field in ipairs(fields) do
    local value = total[field] - (old and old[field] or 0) + (new and new[field] or 0)
    if value > 9007199254740991 then return false end
    total[field] = math.max(0, value)
  end
  if total.r == 0 then
    redis.call('HDEL', key, identity)
  else
    -- String values preserve integer precision beyond cjson's 14-digit encoder.
    for _, field in ipairs(fields) do
      local format = (field == 'c' or field == 'pc') and '%.17g' or '%.0f'
      total[field] = string.format(format, total[field])
    end
    redis.call('HSET', key, identity, cjson.encode(total))
  end
  return true
end

local function save_event(event)
  redis.call('HSET', KEYS[2], event.id, cjson.encode(event))
end

local function release(event)
  event.status, event.input_tokens, event.output_tokens = 'released', 0, 0
  event.tokens_estimated = false
  if not event.cost_actual then event.cost_usd = cjson.null end
end

local function touch()
  for i = 1, 5 do
    if satellite then redis.call('PERSIST', KEYS[i])
    else redis.call('EXPIRE', KEYS[i], 2678400) end
  end
end

local expired = redis.call('ZRANGEBYSCORE', KEYS[3], '-inf', window_start, 'LIMIT', 0, 256)
for _, id in ipairs(expired) do
  local event = read_event(id)
  if event then change_total(event, nil) end
  redis.call('ZREM', KEYS[3], id)
end

expired = redis.call('ZRANGEBYSCORE', KEYS[4], '-inf', now, 'LIMIT', 0, 256)
for _, id in ipairs(expired) do
  local before = read_event(id)
  if before and before.status == 'pending' then
    local after = cjson.decode(cjson.encode(before))
    if before.spend then
      change_spend(before, -before.spend.estimate, 0)
      after.spend.estimate = 0
    end
    release(after)
    after.revision = (before.revision or 0) + 1
    if redis.call('ZSCORE', KEYS[3], id) then change_total(before, after) end
    save_event(after)
  end
  redis.call('ZREM', KEYS[4], id)
end

expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', history_start, 'LIMIT', 0, 256)
for _, id in ipairs(expired) do
  if redis.call('ZSCORE', KEYS[3], id) then
    local event = read_event(id)
    if event then change_total(event, nil) end
    redis.call('ZREM', KEYS[3], id)
  end
  redis.call('ZREM', KEYS[4], id)
  redis.call('HDEL', KEYS[2], id)
  redis.call('ZREM', KEYS[1], id)
end

if redis.call('ZCOUNT', KEYS[3], '-inf', window_start) > 0 or
   redis.call('ZCOUNT', KEYS[4], '-inf', now) > 0 or
   redis.call('ZCOUNT', KEYS[1], '-inf', history_start) > 0 then
  return result({again=true})
end

-- Rank offsets alone skip live siblings when an earlier timestamp-tied attempt
-- is archived between pages. Locate the strict tuple successor atomically.
local function event_page(from, ending, cursor, limit)
  local count = redis.call('ZCARD', KEYS[1])
  local first, last = 0, count
  if cursor.id == '' then
    first = redis.call('ZCOUNT', KEYS[1], '-inf', from)
    last = first
  else
    local rank = redis.call('ZRANK', KEYS[1], cursor.id)
    local score = redis.call('ZSCORE', KEYS[1], cursor.id)
    if rank and tonumber(score) == cursor.started_at then
      first, last = rank + 1, rank + 1
    end
  end
  while first < last do
    local middle = math.floor((first + last) / 2)
    local item = redis.call('ZRANGE', KEYS[1], middle, middle, 'WITHSCORES')
    local score = tonumber(item[2])
    if score < cursor.started_at or (score == cursor.started_at and item[1] <= cursor.id) then
      first = middle + 1
    else
      last = middle
    end
  end
  local rows = redis.call('ZRANGE', KEYS[1], first, first + limit - 1, 'WITHSCORES')
  local items, next_cursor = {}, cursor
  for index = 1, #rows, 2 do
    local id, score = rows[index], tonumber(rows[index + 1])
    if score > ending then return items, next_cursor, true end
    next_cursor = {started_at=score, id=id}
    local raw = redis.call('HGET', KEYS[2], id)
    if not raw then return nil end
    table.insert(items, raw)
  end
  return items, next_cursor, first + #rows / 2 >= count
end

if op == 'spend_exchange' then return exchange_spend() end

if op == 'routing_local' then
  local totals = {}
  for _, identity in ipairs(redis.call('HKEYS', KEYS[5])) do
    if identity ~= '@cursor' then
      local v = read_total(identity)
      totals[identity] = {i=string.format('%.0f', v.i+v.o+v.pi+v.po), c=string.format('%.17g', v.c+v.pc),
                          u=string.format('%.0f', v.u+v.p-v.pk), r=string.format('%.0f', v.r)}
    end
  end
  if next(totals) == nil then return result({ok=true}) end
  return result({routing=totals})
end

if op == 'routing_replace' then
  local previous = tonumber(redis.call('HGET', KEYS[6], '@at') or '0')
  if args.as_of <= previous then return result({ok=true}) end
  -- A correction raced the previous ACK. Until its replacement is stored
  -- the SQL row and the unconfirmed local version describe the same attempt.
  if redis.call('SCARD', KEYS[7]) > 0 then return result({ok=true}) end
  redis.call('DEL', KEYS[6])
  redis.call('HSET', KEYS[6], '@at', args.as_of)
  for identity, value in pairs(args.totals) do
    redis.call('HSET', KEYS[6], identity, cjson.encode(value))
  end
  redis.call('EXPIRE', KEYS[6], 86400)
  return result({ok=true})
end

if op == 'query' or op == 'archive_read' then
  if op == 'archive_read' then
    -- A signed baseline is also proof that the primary accepts fresh events.
    -- Pause fresh pages when overdue to let the outbox drain for a new one.
    local recent = satellite and (tonumber(redis.call('HGET', KEYS[6], '@at') or '0') > now - 120000
                                  or redis.call('SCARD', KEYS[7]) > 0)
    local cutoff = recent and now+1 or window_start
    local raws, next_cursor, done = event_page(0, cutoff - 1, args.cursor, args.limit)
    if not raws then return result({error='invalid_retained_event'}) end
    local items = {}
    for _, raw in ipairs(raws) do
      local event = cjson.decode(raw)
      local lease = redis.call('ZSCORE', KEYS[4], event.id)
      if (event.status == 'finished' or event.status == 'released') and
         event.started_at < cutoff and
         (recent or not redis.call('ZSCORE', KEYS[3], event.id)) and
         (not lease or tonumber(lease) <= now) then
        table.insert(items, raw)
      end
    end
    local reply = {next=next_cursor, done=done, cutoff=cutoff}
    if #items > 0 then reply.items = items end
    return result(reply)
  end
  local first = args.start == 0
  local from = first and (now - args.hours * 3600000) or args.start
  local ending = first and now or args['end']
  local items, next_cursor, done = event_page(from, ending, args.cursor, 512)
  if not items then return result({error='invalid_retained_event'}) end
  local reply = {window_start=from, window_end=ending, next=next_cursor, done=done}
  local first_event = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
  if #first_event > 0 then reply.observed_since = tonumber(first_event[2]) end
  if #items > 0 then reply.items = items end
  return result(reply)
end

if op == 'archive_ack' then
  local acknowledgements = {}
  for _, snapshot in ipairs(args.snapshots) do
    local id = snapshot.event.id
    local raw = redis.call('HGET', KEYS[2], id)
    local status = 'missing'
    if raw then
      status = 'changed'
      if raw == snapshot.raw then
        local event = cjson.decode(raw)
        local lease = redis.call('ZSCORE', KEYS[4], id)
        status = 'ineligible'
        local live = redis.call('ZSCORE', KEYS[3], id)
        if (satellite or (event.started_at < window_start and not live)) and
           (event.status == 'finished' or event.status == 'released') and
           (not lease or tonumber(lease) <= now) then
          if live then
            -- Fold this ACK into the last baseline until the next complete
            -- snapshot. Shift the contribution exactly once, never on replay.
            if not change_total(nil, event, KEYS[6]) then return result({error='limit'}) end
            if redis.call('TTL', KEYS[6]) < 0 then redis.call('EXPIRE', KEYS[6], 86400) end
            change_total(event, nil)
            redis.call('ZREM', KEYS[3], id)
          end
          redis.call('ZREM', KEYS[4], id)
          redis.call('HDEL', KEYS[2], id)
          redis.call('ZREM', KEYS[1], id)
          status = 'deleted'
        end
      end
    end
    if satellite then
      if status == 'changed' and snapshot.event.started_at >= window_start then redis.call('SADD', KEYS[7], id)
      elseif status == 'missing' or status == 'deleted' then redis.call('SREM', KEYS[7], id) end
    end
    table.insert(acknowledgements, {id=id, status=status})
  end
  return result({acknowledgements=acknowledgements})
end

local function choose_by_usage(cursor)
  local totals, token_sum, cost_sum, weight_sum = {}, 0, 0, 0
  local comparable_cost = true
  for index, candidate in ipairs(args.candidates) do
    local total = read_total(candidate.identity)
    local base = read_total(candidate.identity, KEYS[6])
    local tokens = total.i + total.o + total.pi + total.po + base.i + base.o
    local cost = total.c + total.pc + base.c
    totals[index] = {tokens=tokens, cost=cost}
    token_sum, cost_sum, weight_sum = token_sum + tokens, cost_sum + cost, weight_sum + candidate.weight
    if type(candidate.cost_usd) ~= 'number' or total.u > 0 or base.u > 0 or total.pk < total.p then comparable_cost = false end
  end
  local token_square, cost_square = 0, 0
  for index, candidate in ipairs(args.candidates) do
    local share = candidate.weight / weight_sum
    token_square = token_square + totals[index].tokens * totals[index].tokens / share
    cost_square = cost_square + totals[index].cost * totals[index].cost / share
  end
  local best, best_score
  for offset = 1, #args.candidates do
    local index = (cursor + offset - 1) % #args.candidates + 1
    local candidate, total = args.candidates[index], totals[index]
    if args.preferred == '' or args.preferred == candidate.identity then
      local share = candidate.weight / weight_sum
      local tokens = candidate.input_tokens + candidate.output_tokens
      local score = 0
      if token_sum + tokens > 0 then
        score = (token_square + (2 * total.tokens * tokens + tokens * tokens) / share) / ((token_sum + tokens) * (token_sum + tokens)) - 1
      end
      if comparable_cost and cost_sum + candidate.cost_usd > 0 then
        local cost_score = (cost_square + (2 * total.cost * candidate.cost_usd + candidate.cost_usd * candidate.cost_usd) / share) / ((cost_sum + candidate.cost_usd) * (cost_sum + candidate.cost_usd)) - 1
        score = (score + cost_score) / 2
      end
      if best == nil or score < best_score then best, best_score = index, score end
    end
  end
  return best
end

if op == 'reserve' then
  local existing = read_event(args.id)
  if existing then
    for _, candidate in ipairs(args.candidates) do
      if candidate.identity == existing.key_identity and (args.preferred == '' or args.preferred == existing.key_identity) then
        return result({event=existing})
      end
    end
    return result({error='conflict'})
  end
  if redis.call('ZCARD', KEYS[1]) >= 5000000 or redis.call('ZCARD', KEYS[4]) >= 100000 then
    return result({error='limit'})
  end
  -- Preserve room for configuration fences, accounting, and completion of
  -- existing reservations if the archive link is down for an extended period.
  -- This is an advisory routing limit, never a customer quota decision.
  local mem = redis.pcall('INFO', 'memory')
  if type(mem) == 'string' then
    local used = tonumber(string.match(mem, 'used_memory:(%d+)'))
    local cap = tonumber(string.match(mem, 'maxmemory:(%d+)'))
    if used and cap and cap > 0 and used >= cap * 0.8 then return result({error='limit'}) end
  end
  local cursor = tonumber(redis.call('HGET', KEYS[5], '@cursor') or '0')
  local best
  if type(args.spend) == 'table' then
    best = choose_by_spend(args.spend, cursor)
  else
    best = choose_by_usage(cursor)
  end
  if best == nil then return result({error='conflict'}) end
  local candidate = args.candidates[best]
  local event = {id=args.id, key_identity=candidate.identity, started_at=now,
    input_tokens=candidate.input_tokens, output_tokens=candidate.output_tokens,
    cost_usd=candidate.cost_usd, cost_actual=false, tokens_estimated=true, status='pending', revision=1}
  if not change_total(nil, event) then return result({error='limit'}) end
  if type(args.spend) == 'table' then
    event.spend = args.spend
    change_spend(event, args.spend.estimate, 0)
  end
  save_event(event)
  redis.call('ZADD', KEYS[1], now, event.id)
  redis.call('ZADD', KEYS[3], now, event.id)
  redis.call('ZADD', KEYS[4], now + lease_duration, event.id)
  redis.call('HSET', KEYS[5], '@cursor', best % #args.candidates)
  touch()
  return result({event=event})
end

local before = read_event(args.id)
if not before then return result({error='not_found'}) end
if op ~= 'correct' and (args.identity ~= before.key_identity or args.started_at ~= math.floor(before.started_at / 1000)) then
  return result({error='conflict'})
end
if op == 'renew' then
  if before.status ~= 'pending' then return result({error='conflict'}) end
  redis.call('ZADD', KEYS[4], now + lease_duration, before.id)
  touch()
  return result({ok=true})
end
local after = cjson.decode(cjson.encode(before))
if op == 'correct' then
  after.cost_usd, after.cost_actual = args.cost_usd, true
elseif op == 'finish' then
  if before.status == 'finished' then return result({ok=true}) end
  if type(args.observation) == 'table' then
    local usage = args.observation
    after.status, after.input_tokens, after.output_tokens = 'finished', usage.input_tokens, usage.output_tokens
    after.tokens_estimated = usage.tokens_estimated
    if not before.cost_actual then after.cost_usd, after.cost_actual = usage.cost_usd, usage.cost_actual end
  else
    release(after)
  end
else
  return result({error='invalid_operation'})
end
if before.status ~= after.status or before.input_tokens ~= after.input_tokens or
   before.output_tokens ~= after.output_tokens or before.cost_usd ~= after.cost_usd or
   before.cost_actual ~= after.cost_actual or before.tokens_estimated ~= after.tokens_estimated then
  after.revision = (before.revision or 0) + 1
end
if redis.call('ZSCORE', KEYS[3], before.id) and not change_total(before, after) then return result({error='limit'}) end
if op == 'finish' then
  if before.spend then
    local paid = type(args.observation) == 'table' and args.observation.official_cny or 0
    change_spend(before, -before.spend.estimate, paid)
    if after.status == 'finished' then after.spend = nil
    else after.spend.estimate = 0 end
  end
  redis.call('ZREM', KEYS[4], before.id)
end
save_event(after)
touch()
return result({ok=true})
`
