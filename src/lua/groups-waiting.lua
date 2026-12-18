--- @include "common"
--- @arg n

-- Returns {group, waitingMs, state} triples, longest wait first; state is 'ready', 'rate-limited' or
-- 'paused' (waitingMs -1 = paused with no end).
local now = fineNowMs()
local want = tonumber(ARG.n)
-- Groups with only deferred work score in the future too and are skipped, so read past n, bounded like claim.
local scan = redis.call('ZRANGE', P .. 'ready', 0, want * 4 + 7, 'WITHSCORES')
local out = {}

local function hasDueWork(g)
  local head = redis.call('ZRANGE', P .. 'subs:' .. g, 0, 0, 'WITHSCORES')
  return #head > 0 and tonumber(head[2]) <= now
end

for i = 1, #scan, 2 do
  if #out >= want * 3 then break end
  local g = scan[i]
  local score = tonumber(scan[i + 1])
  if score <= now then
    out[#out + 1] = g
    out[#out + 1] = math.floor(now - score)
    out[#out + 1] = 'ready'
  elseif hasDueWork(g) then
    -- A due subgroup under a future score: the group waits for its pause to end or for a token.
    local pausedUntil = tonumber(redis.call('ZSCORE', P .. 'paused', g))
    out[#out + 1] = g
    out[#out + 1] = math.ceil(score - now)
    out[#out + 1] = (pausedUntil and pausedUntil > now) and 'paused' or 'rate-limited'
  end
end
-- Groups paused with no end are out of `ready`: they come last, read from `paused`.
if #out < want * 3 then
  local held = redis.call('ZRANGEBYSCORE', P .. 'paused', '+inf', '+inf', 'LIMIT', 0, want * 4 + 8)
  for _, g in ipairs(held) do
    if #out >= want * 3 then break end
    if hasDueWork(g) then
      out[#out + 1] = g
      out[#out + 1] = -1
      out[#out + 1] = 'paused'
    end
  end
end
return out
