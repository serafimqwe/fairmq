--- @include "ack"
--- @arg id
--- @arg token
--- @arg ordered
--- @arg outcome

-- 1 = applied, 0 = stale token. `outcome` is done or dropped.
return ack(ARG.id, ARG.token, ARG.ordered, ARG.outcome, nowMs())
