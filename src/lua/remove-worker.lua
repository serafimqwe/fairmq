--- @include "common"
--- @arg worker

-- Returns 1 when the worker was listed.
redis.call('DEL', P .. 'worker:' .. ARG.worker)
return redis.call('ZREM', P .. 'workers', ARG.worker)
