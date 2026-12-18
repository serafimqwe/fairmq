--- @include "liveness"
--- @arg lease
--- @arg worker
--- @arg ttl
--- @arg host
--- @arg pid
--- @arg concurrency
--- @arg busy
--- @rest leases

-- `leases` are id, token pairs. Returns the ids whose lease was lost. `worker` '' = no heartbeat.
local now = nowMs()
local until_ = now + tonumber(ARG.lease)
local lost = {}
for i = REST, #ARGV, 2 do
  local id = ARGV[i]
  if owns(P .. 'item:' .. id, ARGV[i + 1]) then
    redis.call('ZADD', P .. 'inflight', 'XX', until_, id)
  else
    lost[#lost + 1] = id
  end
end
if ARG.worker ~= '' then
  heartbeat(ARG.worker, ARG.ttl, ARG.host, ARG.pid, ARG.concurrency, ARG.busy, now)
end
return lost
