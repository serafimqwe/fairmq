--- @include "common"
--- @arg olderThanMs
--- @arg before
--- @arg max

-- Deletes up to `max` dead letters dropped at or before the cutoff: `before` when given, else
-- now - olderThanMs. Returns {deleted, cutoff}; the caller repeats with the same cutoff.
local cutoff = tonumber(ARG.before)
if cutoff == nil then cutoff = nowMs() - tonumber(ARG.olderThanMs) end
local ids = redis.call('ZRANGEBYSCORE', P .. 'dead', '-inf', cutoff, 'LIMIT', 0, tonumber(ARG.max))
for _, id in ipairs(ids) do
  redis.call('DEL', P .. 'dead:' .. id)
end
if #ids > 0 then redis.call('ZREM', P .. 'dead', unpack(ids)) end
return { #ids, cutoff }
