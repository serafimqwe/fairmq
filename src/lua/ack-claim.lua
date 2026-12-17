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

-- Returns the `ack` result, then what `claim` returns.
-- One `TIME` for both halves: each `redis.call` costs more than the work it does here.
local fine = fineNowMs()
local acked = ack(ARG.id, ARG.token, ARG.ordered, ARG.outcome, math.floor(fine))
local out = claim(
  tonumber(ARG.want),
  tonumber(ARG.lease),
  ARG.ordered,
  tonumber(ARG.rate),
  tonumber(ARG.burst),
  nil,
  fine
)
table.insert(out, 1, acked)
return out
