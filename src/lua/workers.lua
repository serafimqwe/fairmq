--- @include "liveness"
--- @arg limit

-- Returns id, host, pid, concurrency, busy, started at, ms since the last heartbeat, per live worker.
local now = nowMs()
trimWorkers(now)
local ids = redis.call('ZRANGE', P .. 'workers', 0, tonumber(ARG.limit) - 1)
local out = {}
for _, id in ipairs(ids) do
  local host, pid, concurrency, busy, start, seen = unpack(
    redis.call('HMGET', P .. 'worker:' .. id, 'host', 'pid', 'conc', 'busy', 'start', 'seen')
  )
  if host then
    local fields = { id, host, pid, concurrency, busy, start, now - tonumber(seen) }
    for i = 1, 7 do
      out[#out + 1] = fields[i]
    end
  end
end
return out
