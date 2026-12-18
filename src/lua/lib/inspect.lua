--- @include "common"

-- Appends id, payload, group, sub, attempts, enq, nb, state, lease end ('' unless in flight), trace.
local function itemView(id, now, out)
  local payload, g, s, attempts, enqueuedAt, notBefore, trace =
    unpack(redis.call('HMGET', P .. 'item:' .. id, 'p', 'g', 's', 'att', 'enq', 'nb', 'tr'))
  if not payload then return end
  local leaseEnd = redis.call('ZSCORE', P .. 'inflight', id)
  local state = 'inflight'
  if not leaseEnd then
    leaseEnd = ''
    -- `nb` is the item's score in `enq`: the same split as `stats`.
    if tonumber(notBefore) <= now then
      state = 'awaiting'
    else
      state = 'deferred'
    end
  end
  local fields = { id, payload, g, s, attempts, enqueuedAt, notBefore, state, leaseEnd, trace }
  for i = 1, 10 do
    out[#out + 1] = fields[i] or ''
  end
end
