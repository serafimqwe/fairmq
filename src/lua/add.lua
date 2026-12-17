--- @include "common"
--- @arg id
--- @arg group
--- @arg sub
--- @arg payload
--- @arg delayMs
--- @arg cost
--- @arg ordered

-- Puts the item in the queue. Idempotent by id: 0 = already existed, 1 = added.
local id, g, s = ARG.id, ARG.group, ARG.sub
local key = P .. 'item:' .. id
if redis.call('EXISTS', key) == 1 then return 0 end
local now = nowMs()
local at = now + tonumber(ARG.delayMs)
redis.call(
  'HSET',
  key,
  'p',
  ARG.payload,
  'g',
  g,
  's',
  s,
  'att',
  0,
  'c',
  ARG.cost,
  'nb',
  at,
  'enq',
  now
)
redis.call('ZADD', P .. 'enq', at, id)
local len = redis.call('RPUSH', subKey(g, s), id)
if len == 1 then
  schedule(g, s, at)
elseif ARG.ordered ~= '1' then
  redis.call('ZADD', P .. 'subs:' .. g, 'NX', at, s)
  redis.call('ZADD', P .. 'ready', 'LT', at, g)
end
wake(at, now)
return 1
