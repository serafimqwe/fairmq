--- @include "claim"
--- @arg want
--- @arg lease
--- @arg ordered
--- @arg rate
--- @arg burst
--- @arg waiter

-- Returns {waitMs (-1 = queue empty), now, then per item: id, payload, group, sub, attempts, enq, nb, tk, schedule key, trace}.
return claim(
  tonumber(ARG.want),
  tonumber(ARG.lease),
  ARG.ordered,
  tonumber(ARG.rate),
  tonumber(ARG.burst),
  ARG.waiter,
  fineNowMs()
)
