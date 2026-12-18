--- @include "common"

-- Bounds one `reap`'s repair work; checked entries go to the back, so every one gets its turn.
local REPAIR_MAX = 100

-- A version before `later:` pops the marker as a vanished item: give its subgroup back marker and score.
local function repairLater(now)
  local index = P .. 'later'
  local due = redis.call('ZRANGEBYSCORE', index, '-inf', now, 'LIMIT', 0, REPAIR_MAX)
  for _, member in ipairs(due) do
    local cut = string.find(member, '\0', 1, true)
    local g, s = string.sub(member, 1, cut - 1), string.sub(member, cut + 1)
    local first = redis.call('ZRANGE', laterKey(g, s), 0, 0, 'WITHSCORES')
    if #first == 0 then
      redis.call('ZREM', index, member)
    else
      local at = tonumber(first[2])
      local lost = not redis.call('LPOS', subKey(g, s), LATER_MARK)
      if lost then redis.call('RPUSH', subKey(g, s), LATER_MARK) end
      local score = redis.call('ZSCORE', P .. 'subs:' .. g, s)
      if lost or not score or tonumber(score) > at then
        local readyAt = scheduleUnordered(g, s, at)
        if readyAt then wake(readyAt, now) end
      end
      redis.call('ZADD', index, math.max(now, at), member)
    end
  end
end
