--- @include "common"
--- @arg lease
--- @rest leases

-- Renews the lease of several items in one round trip; `leases` are id and
-- token pairs. Returns the ids whose token is no longer valid (lease lost).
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
