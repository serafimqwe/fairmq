--- @include "inspect"
--- @arg state
--- @arg afterScore
--- @arg afterId
--- @arg limit

-- Read-only. Returns {next score, next id ('' '' = done), then per item the fields of `itemView`}.
local now = nowMs()
local key = P .. 'enq'
local first, last
if ARG.state == 'inflight' then
  key = P .. 'inflight'
  first, last = 0, redis.call('ZCARD', key) - 1
else
  local due = redis.call('ZCOUNT', key, '-inf', now)
  if ARG.state == 'awaiting' then
    first, last = 0, due - 1
  else
    first, last = due, redis.call('ZCARD', key) - 1
  end
end
if ARG.afterScore ~= '' then
  local from
  local rank = redis.call('ZRANK', key, ARG.afterId)
  if rank and redis.call('ZSCORE', key, ARG.afterId) == ARG.afterScore then
    from = rank + 1
  else
    -- The cursor's item moved: resume at its score, which may repeat items that share it.
    from = redis.call('ZCOUNT', key, '-inf', '(' .. ARG.afterScore)
  end
  if from > first then first = from end
end
local stop = math.min(first + tonumber(ARG.limit) - 1, last)
local out = { '', '' }
if stop < first then return out end
local page = redis.call('ZRANGE', key, first, stop, 'WITHSCORES')
for i = 1, #page, 2 do
  itemView(page[i], now, out)
end
if stop < last then
  out[1] = page[#page]
  out[2] = page[#page - 1]
end
return out
