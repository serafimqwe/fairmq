--- @include "ack"
--- @arg id
--- @arg token
--- @arg ordered
--- @arg outcome
--- @arg dropReason
--- @arg dropError
--- @arg deadMax
--- @arg deadMaxAgeMs
--- @arg historyMinutes

-- 1 = applied, 0 = stale token.
historyMinutes = tonumber(ARG.historyMinutes)
local dead = deadArgs(ARG.dropReason, ARG.dropError, ARG.deadMax, ARG.deadMaxAgeMs)
return ack(ARG.id, ARG.token, ARG.ordered, ARG.outcome, nowMs(), dead)
