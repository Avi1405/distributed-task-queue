local operation = ARGV[1]
local testTime = ARGV[2]
local tasks, processing, deadLetter, sequence = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
local function nowMillis()
    if testTime ~= '' then return tonumber(testTime) end
    local time = redis.call('TIME')
    return tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
end

local function ready(priority)
    return KEYS[5 + priority]
end

local function readTask(id)
    local raw = redis.call('HGET', tasks, id)
    if raw then return cjson.decode(raw) end
end

local function newMember(id)
    redis.call('INCR', sequence)
    local value = redis.call('GET', sequence)
    return string.rep('0', 19 - #value) .. value .. ':' .. id
end

local function checkType(key, expected)
    local actual = redis.call('TYPE', key).ok
    if actual ~= 'none' and actual ~= expected then
        error('Unexpected Redis key type for ' .. key)
    end
end

local function checkIndexes()
    checkType(tasks, 'hash')
    checkType(processing, 'zset')
    checkType(deadLetter, 'zset')
    checkType(sequence, 'string')
    for priority = 0, 9 do checkType(ready(priority), 'zset') end
end

local function save(task, previousStatus, previousMember)
    if task.status == 'QUEUED' or task.status == 'DEAD_LETTER' then
        task.member = newMember(task.id)
    else
        task.member = nil
    end
    local raw = cjson.encode(task)
    if previousStatus == 'QUEUED' then
        redis.call('ZREM', ready(task.priority), previousMember)
    elseif previousStatus == 'PROCESSING' then
        redis.call('ZREM', processing, task.id)
    elseif previousStatus == 'DEAD_LETTER' then
        redis.call('ZREM', deadLetter, previousMember)
    end
    if task.status == 'QUEUED' then
        redis.call('ZADD', ready(task.priority), task.availableAt, task.member)
    elseif task.status == 'PROCESSING' then
        redis.call('ZADD', processing, task.leaseExpiresAt, task.id)
    elseif task.status == 'DEAD_LETTER' then
        redis.call('ZADD', deadLetter, 0, task.member)
    end
    redis.call('HSET', tasks, task.id, raw)
    return raw
end

local function finishAttempt(task, reason, now, maxAttempts, baseDelay, maxDelay, jitter, sample)
    task.claimToken = nil
    task.claimedAt = nil
    task.leaseExpiresAt = nil
    task.workerId = nil
    task.lastError = reason
    task.updatedAt = now
    if task.attempts >= maxAttempts then
        task.status = 'DEAD_LETTER'
        local history = task.deadLetterHistory or {}
        history[#history + 1] = { at = now, attempts = task.attempts, reason = reason }
        if #history > 20 then table.remove(history, 1) end
        task.deadLetterHistory = history
    else
        local delay = baseDelay
        local exponent = task.attempts - 1
        while exponent > 0 and delay < maxDelay do
            delay = math.min(maxDelay, delay * 2)
            exponent = exponent - 1
        end
        delay = math.max(1, math.floor(delay * (1 - jitter * sample)))
        task.status = 'QUEUED'
        task.availableAt = now + delay
    end
    return save(task, 'PROCESSING')
end

if operation == 'stats' then
    local queued = 0
    for priority = 0, 9 do queued = queued + redis.call('ZCARD', ready(priority)) end
    return {tostring(queued), tostring(redis.call('ZCARD', processing)), tostring(redis.call('ZCARD', deadLetter))}
end

if operation == 'expired' then
    return redis.call('ZRANGEBYSCORE', processing, '-inf', nowMillis(), 'LIMIT', 0, tonumber(ARGV[3]))
end

if operation == 'listDeadLetter' then
    local limit = tonumber(ARGV[3])
    local start = ARGV[4] == '' and '-' or '(' .. ARGV[4]
    local members = redis.call('ZRANGEBYLEX', deadLetter, start, '+', 'LIMIT', 0, limit + 1)
    local result = {#members > limit and members[limit] or ''}
    for index = 1, math.min(#members, limit) do
        local raw = redis.call('HGET', tasks, string.sub(members[index], 21))
        if raw then result[#result + 1] = raw end
    end
    return result
end

checkIndexes()
local now = nowMillis()

if operation == 'enqueue' or operation == 'import' then
    local task = cjson.decode(ARGV[3])
    local submissionKey = KEYS[15]
    local submission
    if submissionKey then
        checkType(submissionKey, 'string')
        local existing = redis.call('GET', submissionKey)
        if existing then
            local entry = cjson.decode(existing)
            if entry.fingerprint ~= ARGV[4] then return {'KEY_CONFLICT'} end
            local original = redis.call('HGET', tasks, entry.id)
            if not original then error('Submission points to a missing task') end
            return {'EXISTING', original}
        end
        submission = cjson.encode({id = task.id, fingerprint = ARGV[4]})
    end
    if redis.call('HEXISTS', tasks, task.id) == 1 then return {'EXISTS'} end
    if operation == 'enqueue' then
        task.createdAt = now
        task.updatedAt = now
        if not task.availableAt then task.availableAt = now end
    elseif task.status == 'PROCESSING' then
        task.leaseExpiresAt = now
    elseif task.status == 'DEAD_LETTER' and task.lastError then
        task.deadLetterHistory = {{at = task.updatedAt, attempts = task.attempts, reason = task.lastError}}
    end
    local raw = save(task)
    if submission then redis.call('SET', submissionKey, submission, 'PX', ARGV[5]) end
    return {'OK', raw}
end

if operation == 'claim' then
    local discarded = 0
    for priority = 9, 0, -1 do
        while true do
            local members = redis.call('ZRANGEBYSCORE', ready(priority), '-inf', now, 'LIMIT', 0, 1)
            if #members == 0 then break end
            local member = members[1]
            local task = readTask(string.sub(member, 21))
            if task and task.status == 'QUEUED' and task.member == member and task.priority == priority then
                task.status = 'PROCESSING'
                task.attempts = task.attempts + 1
                task.updatedAt = now
                task.workerId = ARGV[3]
                task.claimToken = ARGV[4]
                task.claimedAt = now
                task.leaseExpiresAt = now + tonumber(ARGV[5])
                return {'OK', save(task, 'QUEUED', member)}
            end
            redis.call('ZREM', ready(priority), member)
            discarded = discarded + 1
            if discarded >= 32 then return {'MORE'} end
        end
    end
    return {'EMPTY'}
end

local task = readTask(ARGV[3])
if operation == 'recover' then
    if not task or task.status ~= 'PROCESSING' then
        redis.call('ZREM', processing, ARGV[3])
        return {'SKIPPED'}
    end
    if task.leaseExpiresAt > now then return {'SKIPPED'} end
    return {'OK', finishAttempt(task, 'Worker lease expired', now, tonumber(ARGV[4]), tonumber(ARGV[5]),
        tonumber(ARGV[6]), tonumber(ARGV[7]), tonumber(ARGV[8]))}
end

if not task then return {'NOT_FOUND'} end
if operation == 'replay' then
    if task.status ~= 'DEAD_LETTER' then return {'CONFLICT'} end
    local member = task.member
    task.status = 'QUEUED'
    task.attempts = 0
    task.availableAt = now
    task.updatedAt = now
    return {'OK', save(task, 'DEAD_LETTER', member)}
end

if task.status ~= 'PROCESSING' or task.claimToken ~= ARGV[4] or task.leaseExpiresAt <= now then
    return {'CONFLICT'}
end

if operation == 'complete' then
    task.status = 'COMPLETED'
    task.updatedAt = now
    task.claimToken = nil
    task.claimedAt = nil
    task.leaseExpiresAt = nil
    task.workerId = nil
    task.lastError = nil
    return {'OK', save(task, 'PROCESSING')}
elseif operation == 'fail' then
    return {'OK', finishAttempt(task, ARGV[5], now, tonumber(ARGV[6]), tonumber(ARGV[7]), tonumber(ARGV[8]),
        tonumber(ARGV[9]), tonumber(ARGV[10]))}
elseif operation == 'renew' then
    task.leaseExpiresAt = math.max(task.leaseExpiresAt,
        math.min(now + tonumber(ARGV[5]), task.claimedAt + tonumber(ARGV[6])))
    task.updatedAt = now
    return {'OK', save(task, 'PROCESSING')}
end

error('Unknown queue operation')
