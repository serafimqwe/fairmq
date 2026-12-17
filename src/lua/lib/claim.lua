--- @include "common"

-- The `claim` of `want` items. Returns the flat list with how long to wait in
-- front (ms until the next group is ready; -1 = nothing in the queue) and, per
-- item: id, payload, group, subgroup, attempts, enqueued at, ready at, token.
-- `waiter` is the worker that will wait if fewer than `want` come ('' = someone
-- without an id, who does not arm); `nil` = the caller is busy and does not
-- wait, and the wait math (and the notice to another idle worker) is skipped.
local function claim(want, lease, ordered, rate, burst, waiter)
  local fine = fineNowMs()
  local now = math.floor(fine)
  -- A group served in this claim goes behind those not yet served, but stays
  -- eligible within it: the window covers this claim's steps.
  local window = string.format('%.3f', fine + (want + 1) / 1000)
  local out = {}
  local got = 0
  local step = 0
  local guard = want * 4 + 8
  while got < want and guard > 0 do
    guard = guard - 1
    local first = redis.call('ZRANGEBYSCORE', P .. 'ready', '-inf', window, 'LIMIT', 0, 1)
    if #first == 0 then break end
    local g = first[1]
    local tokens = nil
    local bkey = P .. 'bucket:' .. g
    local own = redis.call('HMGET', P .. 'rate:' .. g, 'r', 'b')
    local grate = tonumber(own[1]) or rate
    local gburst = tonumber(own[2]) or burst
    if grate > 0 then
      local b = redis.call('HMGET', bkey, 't', 'at')
      tokens = tonumber(b[1]) or gburst
      local at = tonumber(b[2]) or now
      tokens = math.min(gburst, tokens + (now - at) * grate / 1000)
    end
    if tokens ~= nil and tokens < 1 then
      redis.call('HSET', bkey, 't', tokens, 'at', now)
      redis.call('ZADD', P .. 'ready', now + math.ceil((1 - tokens) * 1000 / grate), g)
    else
      local subs = redis.call('ZRANGEBYSCORE', P .. 'subs:' .. g, '-inf', now, 'LIMIT', 0, 1)
      if #subs == 0 then
        rescoreGroup(g, nil)
      else
        local s = subs[1]
        local sk = subKey(g, s)
        local id
        if ordered == '1' then
          id = redis.call('LINDEX', sk, 0)
        else
          id = redis.call('LPOP', sk)
        end
        if not id then
          redis.call('ZREM', P .. 'subs:' .. g, s)
        else
          local key = P .. 'item:' .. id
          local f = redis.call('HMGET', key, 'p', 'att', 'enq', 'nb', 'c')
          if not f[1] then
            if ordered == '1' then redis.call('LPOP', sk) end
            redis.call('ZREM', P .. 'enq', id)
            if redis.call('LLEN', sk) == 0 then redis.call('ZREM', P .. 'subs:' .. g, s) end
          else
            if ordered == '1' or redis.call('LLEN', sk) == 0 then
              redis.call('ZREM', P .. 'subs:' .. g, s)
            end
            local tk = tostring(redis.call('HINCRBY', key, 'tk', 1))
            redis.call('ZADD', P .. 'inflight', now + lease, id)
            redis.call('ZREM', P .. 'enq', id)
            if tokens ~= nil then
              redis.call('HSET', bkey, 't', tokens - tonumber(f[5]), 'at', now)
            end
            out[#out + 1] = id
            out[#out + 1] = f[1]
            out[#out + 1] = g
            out[#out + 1] = s
            out[#out + 1] = f[2]
            out[#out + 1] = f[3]
            out[#out + 1] = f[4]
            out[#out + 1] = tk
            got = got + 1
          end
        end
        step = step + 1
        rescoreGroup(g, fine + step / 1000)
      end
    end
  end
  local waitMs = -1
  if waiter ~= nil then
    local head = redis.call('ZRANGE', P .. 'ready', 0, 0, 'WITHSCORES')
    local armed = redis.call('GET', P .. 'armed')
    if armed and string.match(armed, '|(.*)$') == waiter then redis.call('DEL', P .. 'armed') end
    if #head > 0 then
      waitMs = math.max(0, math.ceil(tonumber(head[2]) - now))
      if got >= want then
        -- Full, will not wait: whatever is ready or about to come due is
        -- flagged for another idle worker.
        wake(now + waitMs, now)
      elseif waitMs > 0 and waiter ~= '' then
        redis.call('SET', P .. 'armed', (now + waitMs) .. '|' .. waiter, 'PX', waitMs + 1000)
      end
    end
  end
  table.insert(out, 1, waitMs)
  return out
end
