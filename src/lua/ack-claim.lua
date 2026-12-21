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
--- @arg dropReason
--- @arg dropError
--- @arg deadMax
--- @arg deadMaxAgeMs
--- @arg historyMinutes

-- Returns the `ack` result, then what `claim` returns.
-- One `TIME` for both halves: they run at the same instant, and each call costs CPU per item.
historyMinutes = tonumber(ARG.historyMinutes)
local fine = fineNowMs()
local dead = deadArgs(ARG.dropReason, ARG.dropError, ARG.deadMax, ARG.deadMaxAgeMs)
local acked = ack(ARG.id, ARG.token, ARG.ordered, ARG.outcome, math.floor(fine), dead)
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
