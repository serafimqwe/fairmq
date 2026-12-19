--- @include "common"

-- Bounds one marker's work; more due items stay in `later:`, still under the marker at the head.
local PROMOTE_MAX = 100

-- Unordered, on popping the marker: moves what is due to the head, in ready order, pops the next
-- entry and puts the marker back on top while `later:` is non-empty. nil = nothing left to serve.
local function passMarker(g, s, sk, now)
  local lk = laterKey(g, s)
  local due = redis.call('ZRANGEBYSCORE', lk, '-inf', now, 'LIMIT', 0, PROMOTE_MAX)
  if #due > 0 then
    redis.call('ZREM', lk, unpack(due))
    for i = #due, 1, -1 do
      redis.call('LPUSH', sk, due[i])
    end
  end
  local id = redis.call('LPOP', sk)
  -- A second marker, pushed by a repair during a deploy, ends where it meets this one.
  while id == LATER_MARK do
    id = redis.call('LPOP', sk)
  end
  local first = redis.call('ZRANGE', lk, 0, 0, 'WITHSCORES')
  if #first > 0 then redis.call('LPUSH', sk, LATER_MARK) end
  trackLater(g, s, first)
  return id
end

-- After a turn that served nothing: with only the marker left, the subgroup waits for its first item.
local function rescoreHeld(g, s, sk, subsKey)
  local len = redis.call('LLEN', sk)
  if len == 0 then
    redis.call('ZREM', subsKey, s)
  elseif len == 1 and redis.call('LINDEX', sk, 0) == LATER_MARK then
    local first = redis.call('ZRANGE', laterKey(g, s), 0, 0, 'WITHSCORES')
    if #first == 0 then
      trackLater(g, s, first)
      redis.call('DEL', sk)
      redis.call('ZREM', subsKey, s)
    else
      redis.call('ZADD', subsKey, first[2], s)
    end
  end
  return redis.call('ZRANGE', subsKey, 0, 0, 'WITHSCORES')[2]
end

-- `waiter`: a worker id arms the wait, '' waits without arming, nil = busy caller (no wait math).
-- `fine`: the caller's `fineNowMs()`, so a script that already read `TIME` doesn't read it again.
local function claim(want, lease, ordered, rate, burst, waiter, fine)
  local now = math.floor(fine)
  -- One O(1) read per claim: a paused queue hands out nothing and says when to look again.
  local pausedAllUntil = redis.call('GET', P .. 'paused-all')
  if pausedAllUntil then
    if pausedAllUntil == 'inf' then return { -1, now } end
    return { math.max(0, tonumber(pausedAllUntil) - now), now }
  end
  -- Groups served in this claim go to the back but stay eligible until its last step.
  local eligibleUntil = string.format('%.3f', fine + (want + 1) / 1000)
  local out = {}
  local got = 0
  local step = 0
  local guard = want * 4 + 8
  while got < want and guard > 0 do
    guard = guard - 1
    local nextGroup =
      redis.call('ZRANGEBYSCORE', P .. 'ready', '-inf', eligibleUntil, 'LIMIT', 0, 1)
    if #nextGroup == 0 then break end
    local g = nextGroup[1]
    local tokens = nil
    local bucketKey = P .. 'bucket:' .. g
    local ownRate, ownBurst = unpack(redis.call('HMGET', P .. 'rate:' .. g, 'r', 'b'))
    local groupRate = tonumber(ownRate) or rate
    local groupBurst = tonumber(ownBurst) or burst
    if groupRate > 0 then
      local saved, savedAt = unpack(redis.call('HMGET', bucketKey, 't', 'at'))
      local elapsed = now - (tonumber(savedAt) or now)
      tokens = math.min(groupBurst, (tonumber(saved) or groupBurst) + elapsed * groupRate / 1000)
    end
    if tokens ~= nil and tokens < 1 then
      redis.call('HSET', bucketKey, 't', tokens, 'at', now)
      redis.call('ZADD', P .. 'ready', now + math.ceil((1 - tokens) * 1000 / groupRate), g)
    else
      local subsKey = P .. 'subs:' .. g
      -- The first two: the subgroup to serve and, if it leaves, the group's next head.
      local head = redis.call('ZRANGE', subsKey, 0, 1, 'WITHSCORES')
      if #head == 0 or tonumber(head[2]) > now then
        placeGroup(g, head[2], nil)
      else
        local s = head[1]
        local sk = subKey(g, s)
        local left = false
        local held = false
        local id
        if ordered == '1' then
          id = redis.call('LINDEX', sk, 0)
        else
          id = redis.call('LPOP', sk)
          if id == LATER_MARK then
            id = passMarker(g, s, sk, now)
            held = not id
          end
        end
        if not id then
          left = not held
        else
          local key = P .. 'item:' .. id
          local payload, attempts, enqueuedAt, notBefore, cost, scheduleKey, trace =
            unpack(redis.call('HMGET', key, 'p', 'att', 'enq', 'nb', 'c', 'sk', 'tr'))
          if not payload then
            if ordered == '1' then redis.call('LPOP', sk) end
            redis.call('ZREM', P .. 'enq', id)
            left = redis.call('LLEN', sk) == 0
          elseif ordered ~= '1' and tonumber(notBefore) > now then
            -- Pushed alone and then joined, or queued by an older version: hold it until due.
            holdLater(g, s, id, tonumber(notBefore))
            held = true
          else
            left = ordered == '1' or redis.call('LLEN', sk) == 0
            local tk = nextToken(key)
            redis.call('ZADD', P .. 'inflight', now + lease, id)
            redis.call('ZREM', P .. 'enq', id)
            if tokens ~= nil then
              redis.call('HSET', bucketKey, 't', tokens - tonumber(cost), 'at', now)
            end
            out[#out + 1] = id
            out[#out + 1] = payload
            out[#out + 1] = g
            out[#out + 1] = s
            out[#out + 1] = attempts
            out[#out + 1] = enqueuedAt
            out[#out + 1] = notBefore
            out[#out + 1] = tk
            out[#out + 1] = scheduleKey or ''
            out[#out + 1] = trace or ''
            got = got + 1
          end
        end
        step = step + 1
        if held then
          placeGroup(g, rescoreHeld(g, s, sk, subsKey), fine + step / 1000)
        elseif left then
          redis.call('ZREM', subsKey, s)
          placeGroup(g, head[4], fine + step / 1000)
        else
          placeGroup(g, head[2], fine + step / 1000)
        end
      end
    end
  end
  local waitMs = -1
  if waiter ~= nil then
    local head = redis.call('ZRANGE', P .. 'ready', 0, 0, 'WITHSCORES')
    local armed = redis.call('GET', P .. 'armed')
    if armed and armedBy(armed) == waiter then redis.call('DEL', P .. 'armed') end
    if #head > 0 then
      waitMs = math.max(0, math.ceil(tonumber(head[2]) - now))
      if got >= want then
        -- This caller won't wait: hand what comes due next to an idle worker.
        wake(now + waitMs, now)
      elseif waitMs > 0 and waiter ~= '' then
        redis.call('SET', P .. 'armed', (now + waitMs) .. '|' .. waiter, 'PX', waitMs + 1000)
      end
    end
  end
  table.insert(out, 1, now)
  table.insert(out, 1, waitMs)
  return out
end
