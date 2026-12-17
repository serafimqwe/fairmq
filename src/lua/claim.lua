--- @include "claim"
--- @arg want
--- @arg lease
--- @arg ordered
--- @arg rate
--- @arg burst
--- @arg waiter

-- The `claim` for a caller that can wait. `rate` 0 = no bucket; `waiter` '' =
-- nobody arms the wait. Returns what the `claim` function returns.
return claim(
  tonumber(ARG.want),
  tonumber(ARG.lease),
  ARG.ordered,
  tonumber(ARG.rate),
  tonumber(ARG.burst),
  ARG.waiter
)
