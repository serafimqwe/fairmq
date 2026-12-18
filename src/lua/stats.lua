--- @include "common"

-- Returns {awaiting, deferred, inflight, oldestMs, groups, done, dropped, retried, deferred, reaped,
-- stale, dead letters, paused groups, queue paused (1/0), live workers, schedules}.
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
-- Ended pauses linger in `paused` until the next pause or resume, so count by end time.
out[#out + 1] = redis.call('ZCOUNT', P .. 'paused', '(' .. now, '+inf')
out[#out + 1] = redis.call('EXISTS', P .. 'paused-all')
-- A dead worker lingers in `workers` until a trim, so count by deadline.
out[#out + 1] = redis.call('ZCOUNT', P .. 'workers', '(' .. now, '+inf')
out[#out + 1] = redis.call('ZCARD', P .. 'sched')
return out
