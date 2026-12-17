--- @include "common"

-- Returns {awaiting, deferred, inflight, oldestMs, groups, done, dropped, retried, deferred, reaped, stale, dead letters}.
local now = nowMs()
local awaiting = redis.call('ZCOUNT', P .. 'enq', '-inf', now)
local deferred = redis.call('ZCOUNT', P .. 'enq', '(' .. now, '+inf')
local inflight = redis.call('ZCARD', P .. 'inflight')
local oldest = 0
local head = redis.call('ZRANGE', P .. 'enq', 0, 0, 'WITHSCORES')
if #head > 0 and tonumber(head[2]) <= now then oldest = now - tonumber(head[2]) end
local c =
  redis.call('HMGET', P .. 'count', 'done', 'dropped', 'retried', 'deferred', 'reaped', 'stale')
local out = { awaiting, deferred, inflight, oldest, redis.call('ZCARD', P .. 'ready') }
for i = 1, 6 do
  out[#out + 1] = tonumber(c[i]) or 0
end
out[#out + 1] = redis.call('ZCARD', P .. 'dead')
return out
