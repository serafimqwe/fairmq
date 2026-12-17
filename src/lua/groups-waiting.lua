--- @include "common"
--- @arg n

-- Returns {group, waitingMs, state} triples, longest wait first; state is 'ready' or 'rate-limited'.
local now = fineNowMs()
local want = tonumber(ARG.n)
-- Groups with only deferred work score in the future too and are skipped, so read past n, bounded like claim.
local scan = redis.call('ZRANGE', P .. 'ready', 0, want * 4 + 7, 'WITHSCORES')
local out = {}
for i = 1, #scan, 2 do
  if #out >= want * 3 then break end
  local g = scan[i]
  local score = tonumber(scan[i + 1])
  if score <= now then
    out[#out + 1] = g
    out[#out + 1] = math.floor(now - score)
    out[#out + 1] = 'ready'
  else
    -- A due subgroup under a future score means the group waits for a token, not for its items.
    local head = redis.call('ZRANGE', P .. 'subs:' .. g, 0, 0, 'WITHSCORES')
    if #head > 0 and tonumber(head[2]) <= now then
      out[#out + 1] = g
      out[#out + 1] = math.ceil(score - now)
      out[#out + 1] = 'rate-limited'
    end
  end
end
return out
