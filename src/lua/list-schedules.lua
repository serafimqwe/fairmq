--- @include "common"
--- @arg afterScore
--- @arg afterKey
--- @arg limit

-- Read-only, next run first. Returns {next score, next key ('' '' = done), then per schedule:
-- key, rule, next run, last run}.
local zkey = P .. 'sched'
local first, last = 0, redis.call('ZCARD', zkey) - 1
if ARG.afterScore ~= '' then
  local rank = redis.call('ZRANK', zkey, ARG.afterKey)
  if rank and redis.call('ZSCORE', zkey, ARG.afterKey) == ARG.afterScore then
    first = rank + 1
  else
    first = redis.call('ZCOUNT', zkey, '-inf', '(' .. ARG.afterScore)
  end
end
local stop = math.min(first + tonumber(ARG.limit) - 1, last)
local out = { '', '' }
if stop < first then return out end
local page = redis.call('ZRANGE', zkey, first, stop, 'WITHSCORES')
for i = 1, #page, 2 do
  local fields = redis.call('HMGET', P .. 'sched:' .. page[i], 'every', 'next', 'last')
  out[#out + 1] = page[i]
  for f = 1, 3 do
    out[#out + 1] = fields[f] or ''
  end
end
if stop < last then
  out[1] = page[#page]
  out[2] = page[#page - 1]
end
return out
