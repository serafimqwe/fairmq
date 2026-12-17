--- @include "inspect"
--- @arg id

-- Read-only. Returns the fields of `itemView`, or an empty list for an unknown id.
local out = {}
itemView(ARG.id, nowMs(), out)
return out
