--- @include "common"

-- Bounds one `reap`'s repair work; checked entries go to the back, so every one gets its turn.
local REPAIR_MAX = 100
-- Only retries of an older version push items above the marker; past this many, a second marker is harmless.
local MARK_SCAN = 100
-- A healthy subgroup that just has no turn yet (a busy or paused group) is checked again after this.
local RECHECK_MS = 5000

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
      local sk = subKey(g, s)
      local lost = redis.call('LINDEX', sk, 0) ~= LATER_MARK
        and not redis.call('LPOS', sk, LATER_MARK, 'MAXLEN', MARK_SCAN)
      if lost then redis.call('LPUSH', sk, LATER_MARK) end
      local score = redis.call('ZSCORE', P .. 'subs:' .. g, s)
      if lost or not score or tonumber(score) > at then
        local readyAt = scheduleUnordered(g, s, at)
        if readyAt then wake(readyAt, now) end
      end
      redis.call('ZADD', index, math.max(now + RECHECK_MS, at), member)
    end
  end
end
