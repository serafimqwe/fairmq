--- @include "common"
--- @arg afterScore
--- @arg afterId
--- @arg limit

-- Read-only, oldest drop first. Returns {next score, next id ('' '' = done), then per dead letter:
-- id, payload, group, sub, attempts, enq, dropped at, reason, error, trace, schedule}.
local key = P .. 'dead'
local first, last = 0, redis.call('ZCARD', key) - 1
if ARG.afterScore ~= '' then
  local rank = redis.call('ZRANK', key, ARG.afterId)
  if rank and redis.call('ZSCORE', key, ARG.afterId) == ARG.afterScore then
    first = rank + 1
  else
    -- The cursor's entry was retried or purged: resume at its score, which may repeat ties.
    first = redis.call('ZCOUNT', key, '-inf', '(' .. ARG.afterScore)
  end
end
local stop = math.min(first + tonumber(ARG.limit) - 1, last)
local out = { '', '' }
if stop < first then return out end
local page = redis.call('ZRANGE', key, first, stop, 'WITHSCORES')
for i = 1, #page, 2 do
  local id = page[i]
  local deadKey = P .. 'dead:' .. id
  local fields =
    redis.call('HMGET', deadKey, 'p', 'g', 's', 'att', 'enq', 'at', 'why', 'err', 'tr', 'sk')
  out[#out + 1] = id
  for f = 1, 10 do
    out[#out + 1] = fields[f] or ''
  end
end
if stop < last then
  out[1] = page[#page]
  out[2] = page[#page - 1]
end
return out
