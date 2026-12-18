--- @include "common"

-- A dead worker's entry scores at its own deadline, so trimming is one range removal.
local function trimWorkers(now)
  redis.call('ZREMRANGEBYSCORE', P .. 'workers', '-inf', now)
end

-- `workers` scores each worker at the time it counts as gone; `worker:<id>` expires then too.
local function heartbeat(id, ttl, host, pid, concurrency, busy, now)
  local deadline = now + tonumber(ttl)
  local key = P .. 'worker:' .. id
  redis.call('ZADD', P .. 'workers', deadline, id)
  redis.call('HSET', key, 'host', host, 'pid', pid, 'conc', concurrency, 'busy', busy, 'seen', now)
  redis.call('HSETNX', key, 'start', now)
  redis.call('PEXPIREAT', key, deadline)
  trimWorkers(now)
  -- The set expires with its last live worker, so a retired queue leaves nothing behind.
  local last = redis.call('ZRANGE', P .. 'workers', -1, -1, 'WITHSCORES')
  redis.call('PEXPIREAT', P .. 'workers', last[2])
end
