package keyusage

// These counters belong to a weight period, not to the archive outbox. All
// writes run in the same script as the related reservation or transition.
const spendLua = `
local minute = math.floor(now / 60000)

local function local_spend(identity)
  local raw = redis.call('HGET', KEYS[8], identity)
  local row = raw and cjson.decode(raw) or {paid=0, pending=0, minutes={}}
  local recent = 0
  for at, amount in pairs(row.minutes) do
    if tonumber(at) <= minute - 15 then row.minutes[at] = nil
    else recent = recent + amount end
  end
  return row, math.min(recent, row.paid)
end

local function change_spend(event, pending, paid)
  local plan = event.spend
  if not plan or redis.call('HGET', KEYS[8], '@period') ~= plan.period then return end
  local row = local_spend(event.key_identity)
  row.pending = math.max(0, row.pending + pending)
  if paid > 0 then
    local at = tostring(minute)
    row.paid = row.paid + paid
    row.minutes[at] = (row.minutes[at] or 0) + paid
  end
  redis.call('HSET', KEYS[8], event.key_identity, cjson.encode(row))
  redis.call('EXPIRE', KEYS[8], 172800)
end

local function merge_spend(totals, identity, paid, recent, pending)
  local t = totals[identity] or {paid=0, recent=0, pending=0}
  t.paid, t.recent, t.pending = t.paid + paid, t.recent + recent, t.pending + pending
  totals[identity] = t
end

local function peer_spend(period, exclude)
  local totals = {}
  local peers = redis.call('HGETALL', KEYS[9])
  for i = 1, #peers, 2 do
    local peer = peers[i]
    local snapshot = cjson.decode(peers[i+1])
    if snapshot.as_of <= now - 120000 then
      redis.call('HDEL', KEYS[9], peer)
    elseif peer ~= exclude and snapshot.period == period then
      for identity, value in pairs(snapshot.totals or {}) do
        merge_spend(totals, identity, value.paid, value.recent, value.pending)
      end
    end
  end
  return totals
end

local function exchange_spend()
  local totals = {}
  if args.peer ~= '' then
    local incoming = args.incoming
    local prev = redis.call('HGET', KEYS[9], args.peer)
    if incoming.as_of > now - 120000 and incoming.as_of <= now + 90000 and
       (not prev or cjson.decode(prev).as_of < incoming.as_of) then
      redis.call('HSET', KEYS[9], args.peer, cjson.encode(incoming))
      redis.call('EXPIRE', KEYS[9], 120)
    end
    totals = peer_spend(args.period, args.peer)
  end
  if redis.call('HGET', KEYS[8], '@period') == args.period then
    for _, identity in ipairs(redis.call('HKEYS', KEYS[8])) do
      if identity ~= '@period' then
        local row, recent = local_spend(identity)
        merge_spend(totals, identity, row.paid, recent, row.pending)
      end
    end
  end
  local snapshot = {period=args.period, as_of=now}
  if next(totals) then snapshot.totals = totals end
  return result({spend=snapshot})
end

local function choose_by_spend(plan, cursor)
  local active = redis.call('HGET', KEYS[8], '@period')
  if not active or active < plan.period then
    -- A stale worker or late completion must not rewind a newer allocation.
    redis.call('DEL', KEYS[8])
    redis.call('HSET', KEYS[8], '@period', plan.period)
  end
  local totals = peer_spend(plan.period)
  local old_sum, recent_sum, weights = 0, 0, 0
  for _, candidate in ipairs(args.candidates) do
    local id = candidate.identity
    local row, recent = local_spend(id)
    merge_spend(totals, id, row.paid, recent, row.pending)
    local t = totals[id]
    old_sum = old_sum + t.paid - t.recent
    recent_sum = recent_sum + t.recent + t.pending
    weights = weights + candidate.weight
  end
  -- Weighted monetary deficit. Older spend can steer at most a quarter
  -- of the recent per-weight budget, so a burst cannot freeze a key for hours.
  local limit = 0.25 * recent_sum / weights
  local best, best_score
  for offset = 1, #args.candidates do
    local index = (cursor + offset - 1) % #args.candidates + 1
    local candidate = args.candidates[index]
    if args.preferred == '' or args.preferred == candidate.identity then
      local t = totals[candidate.identity]
      local debt = (t.paid - t.recent) / candidate.weight - old_sum / weights
      local score = (t.recent + t.pending + plan.estimate / 2) / candidate.weight
                    + math.max(-limit, math.min(limit, debt))
      if best == nil or score < best_score then best, best_score = index, score end
    end
  end
  return best
end
`
