--- @include "ack"
--- @include "claim"
--- @arg id
--- @arg token
--- @arg ordered
--- @arg outcome
--- @arg want
--- @arg lease
--- @arg rate
--- @arg burst

-- The `ack` and the next `claim` in a single round trip: the worker gives back
-- the slot and fills it right away. Returns the `ack` result ahead of what
-- `claim` returns; this `claim` arms no wait, because the caller is busy.
local acked = ack(ARG.id, ARG.token, ARG.ordered, ARG.outcome, nowMs())
local out = claim(
  tonumber(ARG.want),
  tonumber(ARG.lease),
  ARG.ordered,
  tonumber(ARG.rate),
  tonumber(ARG.burst),
  nil
)
table.insert(out, 1, acked)
return out
