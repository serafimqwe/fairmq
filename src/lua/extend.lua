--- @include "common"
--- @arg lease
--- @rest leases

-- `leases` are id, token pairs. Returns the ids whose lease was lost.
local until_ = nowMs() + tonumber(ARG.lease)
local lost = {}
for i = REST, #ARGV, 2 do
  local id = ARGV[i]
  if owns(P .. 'item:' .. id, ARGV[i + 1]) then
    redis.call('ZADD', P .. 'inflight', 'XX', until_, id)
  else
    lost[#lost + 1] = id
  end
end
return lost
