const { registerCommands, execLua, appendLua } = require("../redis/LuaScripts");
const JobStateManager = require("./JobStateManager");

const ENQUEUE_SPEC = {
  numberOfKeys: 3,
  lua: `
    local destTypeTable = redis.call('TYPE', KEYS[1])
    local destinationType = type(destTypeTable) == 'table' and destTypeTable.ok or destTypeTable
    if destinationType ~= 'none' and destinationType ~= 'list' then
      return redis.error_reply('Main queue key must be a Redis list')
    end

    if #ARGV >= 2 then
      redis.call('HSET', KEYS[2], unpack(ARGV, 2))
    end

    redis.call('RPUSH', KEYS[1], ARGV[1])
    if KEYS[3] and KEYS[3] ~= '' and redis.call('LLEN', KEYS[3]) == 0 then
      redis.call('RPUSH', KEYS[3], '1')
    end
    return ARGV[1]
  `
};

const ENQUEUE_DELAYED_SPEC = {
  numberOfKeys: 2,
  lua: `
    local destTypeTable = redis.call('TYPE', KEYS[1])
    local destinationType = type(destTypeTable) == 'table' and destTypeTable.ok or destTypeTable
    if destinationType ~= 'none' and destinationType ~= 'zset' then
      return redis.error_reply('Delayed queue key must be a Redis zset')
    end

    if #ARGV >= 3 then
      redis.call('HSET', KEYS[2], unpack(ARGV, 3))
    end

    local score = tonumber(ARGV[2])
    redis.call('ZADD', KEYS[1], score, ARGV[1])
    return ARGV[1]
  `
};

const REGISTER_AND_ENQUEUE_SPEC = {
  numberOfKeys: 4,
  lua: `
    local existingJobId = redis.call('GET', KEYS[1])
    if existingJobId then
      return existingJobId
    end

    local destTypeTable = redis.call('TYPE', KEYS[2])
    local destinationType = type(destTypeTable) == 'table' and destTypeTable.ok or destTypeTable
    if destinationType ~= 'none' and destinationType ~= 'list' then
      return redis.error_reply('Main queue key must be a Redis list')
    end

    local ttl = tonumber(ARGV[2])
    if ttl and ttl > 0 then
      redis.call('SET', KEYS[1], ARGV[1], 'EX', ttl)
    else
      redis.call('SET', KEYS[1], ARGV[1])
    end

    if #ARGV >= 3 then
      redis.call('HSET', KEYS[3], unpack(ARGV, 3))
    end

    redis.call('RPUSH', KEYS[2], ARGV[1])
    if KEYS[4] and KEYS[4] ~= '' and redis.call('LLEN', KEYS[4]) == 0 then
      redis.call('RPUSH', KEYS[4], '1')
    end
    return ARGV[1]
  `
};

const REGISTER_AND_ENQUEUE_DELAYED_SPEC = {
  numberOfKeys: 3,
  lua: `
    local existingJobId = redis.call('GET', KEYS[1])
    if existingJobId then
      return existingJobId
    end

    local destTypeTable = redis.call('TYPE', KEYS[2])
    local destinationType = type(destTypeTable) == 'table' and destTypeTable.ok or destTypeTable
    if destinationType ~= 'none' and destinationType ~= 'zset' then
      return redis.error_reply('Delayed queue key must be a Redis zset')
    end

    local ttl = tonumber(ARGV[2])
    if ttl and ttl > 0 then
      redis.call('SET', KEYS[1], ARGV[1], 'EX', ttl)
    else
      redis.call('SET', KEYS[1], ARGV[1])
    end

    if #ARGV >= 4 then
      redis.call('HSET', KEYS[3], unpack(ARGV, 4))
    end

    local score = tonumber(ARGV[3])
    redis.call('ZADD', KEYS[2], score, ARGV[1])
    return ARGV[1]
  `
};

const ENQUEUE_PRIORITY_SPEC = {
  numberOfKeys: 4,
  lua: `
    local priorityKey = KEYS[1]
    local seqKey = KEYS[2]
    local jobKey = KEYS[3]
    local notifyKey = KEYS[4]

    local seq = redis.call('INCR', seqKey)
    local priority = tonumber(ARGV[2]) or 5
    local pScale = 10000000000
    local score = (10000 - priority) * pScale + (seq % pScale)

    if #ARGV >= 3 then
      redis.call('HSET', jobKey, unpack(ARGV, 3))
    end

    redis.call('ZADD', priorityKey, score, ARGV[1])
    if notifyKey and notifyKey ~= '' and redis.call('LLEN', notifyKey) == 0 then
      redis.call('RPUSH', notifyKey, '1')
    end
    return ARGV[1]
  `
};

const REGISTER_AND_ENQUEUE_PRIORITY_SPEC = {
  numberOfKeys: 5,
  lua: `
    local existingJobId = redis.call('GET', KEYS[1])
    if existingJobId then
      return existingJobId
    end

    local priorityKey = KEYS[2]
    local seqKey = KEYS[3]
    local jobKey = KEYS[4]
    local notifyKey = KEYS[5]

    local ttl = tonumber(ARGV[2])
    if ttl and ttl > 0 then
      redis.call('SET', KEYS[1], ARGV[1], 'EX', ttl)
    else
      redis.call('SET', KEYS[1], ARGV[1])
    end

    local seq = redis.call('INCR', seqKey)
    local priority = tonumber(ARGV[3]) or 5
    local pScale = 10000000000
    local score = (10000 - priority) * pScale + (seq % pScale)

    if #ARGV >= 4 then
      redis.call('HSET', jobKey, unpack(ARGV, 4))
    end

    redis.call('ZADD', priorityKey, score, ARGV[1])
    if notifyKey and notifyKey ~= '' and redis.call('LLEN', notifyKey) == 0 then
      redis.call('RPUSH', notifyKey, '1')
    end
    return ARGV[1]
  `
};

const ENQUEUE_GROUP_SPEC = {
  numberOfKeys: 7,
  lua: `
    local groupQueueKey = KEYS[1]
    local groupsListKey = KEYS[2]
    local groupsSetKey = KEYS[3]
    local groupsWaitingKey = KEYS[4]
    local seqKey = KEYS[5]
    local jobKey = KEYS[6]
    local notifyKey = KEYS[7]

    local seq = redis.call('INCR', seqKey)
    local priority = tonumber(ARGV[3]) or 5
    local pScale = 10000000000
    local score = (10000 - priority) * pScale + (seq % pScale)

    if #ARGV >= 4 then
      redis.call('HSET', jobKey, unpack(ARGV, 4))
    end

    redis.call('ZADD', groupQueueKey, score, ARGV[1])
    redis.call('INCR', groupsWaitingKey)
    if redis.call('SADD', groupsSetKey, ARGV[2]) == 1 then
      redis.call('RPUSH', groupsListKey, ARGV[2])
    end
    if notifyKey and notifyKey ~= '' and redis.call('LLEN', notifyKey) == 0 then
      redis.call('RPUSH', notifyKey, '1')
    end
    return ARGV[1]
  `
};

const REGISTER_AND_ENQUEUE_GROUP_SPEC = {
  numberOfKeys: 8,
  lua: `
    local existingJobId = redis.call('GET', KEYS[1])
    if existingJobId then
      return existingJobId
    end

    local groupQueueKey = KEYS[2]
    local groupsListKey = KEYS[3]
    local groupsSetKey = KEYS[4]
    local groupsWaitingKey = KEYS[5]
    local seqKey = KEYS[6]
    local jobKey = KEYS[7]
    local notifyKey = KEYS[8]

    local ttl = tonumber(ARGV[2])
    if ttl and ttl > 0 then
      redis.call('SET', KEYS[1], ARGV[1], 'EX', ttl)
    else
      redis.call('SET', KEYS[1], ARGV[1])
    end

    local seq = redis.call('INCR', seqKey)
    local priority = tonumber(ARGV[4]) or 5
    local pScale = 10000000000
    local score = (10000 - priority) * pScale + (seq % pScale)

    if #ARGV >= 5 then
      redis.call('HSET', jobKey, unpack(ARGV, 5))
    end

    redis.call('ZADD', groupQueueKey, score, ARGV[1])
    redis.call('INCR', groupsWaitingKey)
    if redis.call('SADD', groupsSetKey, ARGV[3]) == 1 then
      redis.call('RPUSH', groupsListKey, ARGV[3])
    end
    if notifyKey and notifyKey ~= '' and redis.call('LLEN', notifyKey) == 0 then
      redis.call('RPUSH', notifyKey, '1')
    end
    return ARGV[1]
  `
};

const DEBOUNCE_ENQUEUE_SPEC = {
  numberOfKeys: 9,
  lua: `
    local idemKey = KEYS[1]
    local delayedKey = KEYS[2]
    local candidateJobKey = KEYS[3]
    local existingJobKey = KEYS[4]
    local mainKey = KEYS[5]
    local priorityKey = KEYS[6]
    local existingGroupKey = KEYS[7]
    local groupsSetKey = KEYS[8]
    local groupsWaitingKey = KEYS[9]

    local candidateJobId = ARGV[1]
    local ttl = tonumber(ARGV[2])
    local executeAt = tonumber(ARGV[3])
    local expectedExistingId = ARGV[4]
    local serializedData = ARGV[5]
    local delayMs = ARGV[6]

    local curExisting = redis.call('GET', idemKey)

    if not curExisting then
      if ttl and ttl > 0 then
        redis.call('SET', idemKey, candidateJobId, 'EX', ttl)
      else
        redis.call('SET', idemKey, candidateJobId)
      end
      if #ARGV >= 7 then
        redis.call('HSET', candidateJobKey, unpack(ARGV, 7))
      end
      redis.call('ZADD', delayedKey, executeAt, candidateJobId)
      return { 'created', candidateJobId }
    end

    if curExisting ~= expectedExistingId then
      return { 'retry', curExisting }
    end

    local isDelayed = redis.call('ZSCORE', delayedKey, curExisting)
    local st = redis.call('HGET', existingJobKey, 'state')

    if isDelayed ~= false then
      redis.call('ZADD', delayedKey, executeAt, curExisting)
      redis.call('HSET', existingJobKey, 'executeAt', tostring(executeAt), 'delay', tostring(delayMs))
      if serializedData and serializedData ~= '' then
        redis.call('HSET', existingJobKey, 'data', serializedData)
      end
      if ttl and ttl > 0 then
        redis.call('EXPIRE', idemKey, ttl)
      end
      return { 'debounced', curExisting }
    elseif st == 'waiting' then
      redis.call('LREM', mainKey, 1, curExisting)
      redis.call('ZREM', priorityKey, curExisting)
      if existingGroupKey and existingGroupKey ~= '' and existingGroupKey ~= idemKey then
        if redis.call('ZREM', existingGroupKey, curExisting) > 0 then
          local curW = tonumber(redis.call('GET', groupsWaitingKey)) or 0
          if curW > 0 then
            redis.call('DECR', groupsWaitingKey)
          end
        end
      end
      redis.call('ZADD', delayedKey, executeAt, curExisting)
      redis.call('HSET', existingJobKey, 'state', 'delayed', 'executeAt', tostring(executeAt), 'delay', tostring(delayMs))
      if serializedData and serializedData ~= '' then
        redis.call('HSET', existingJobKey, 'data', serializedData)
      end
      if ttl and ttl > 0 then
        redis.call('EXPIRE', idemKey, ttl)
      end
      return { 'debounced', curExisting }
    else
      if ttl and ttl > 0 then
        redis.call('SET', idemKey, candidateJobId, 'EX', ttl)
      else
        redis.call('SET', idemKey, candidateJobId)
      end
      if #ARGV >= 7 then
        redis.call('HSET', candidateJobKey, unpack(ARGV, 7))
      end
      redis.call('ZADD', delayedKey, executeAt, candidateJobId)
      return { 'created', candidateJobId }
    end
  `
};

const REPLACE_ENQUEUE_SPEC = {
  numberOfKeys: 13,
  lua: `
    local idemKey = KEYS[1]
    local candidateJobKey = KEYS[2]
    local existingJobKey = KEYS[3]
    local mainKey = KEYS[4]
    local delayedKey = KEYS[5]
    local priorityKey = KEYS[6]
    local seqKey = KEYS[7]
    local existingGroupKey = KEYS[8]
    local newGroupKey = KEYS[9]
    local groupsListKey = KEYS[10]
    local groupsSetKey = KEYS[11]
    local groupsWaitingKey = KEYS[12]
    local notifyKey = KEYS[13]

    local candidateJobId = ARGV[1]
    local ttl = tonumber(ARGV[2])
    local expectedExistingId = ARGV[3]
    local mode = ARGV[4]
    local scoreOrPriority = tonumber(ARGV[5]) or 5
    local newGroupId = ARGV[6]

    local curExisting = redis.call('GET', idemKey)
    if curExisting and curExisting ~= expectedExistingId then
      return { 'retry', curExisting }
    end

    local replaced = false
    if curExisting then
      local st = redis.call('HGET', existingJobKey, 'state')
      if st == 'waiting' or st == 'delayed' then
        redis.call('LREM', mainKey, 0, curExisting)
        redis.call('ZREM', delayedKey, curExisting)
        redis.call('ZREM', priorityKey, curExisting)
        if existingGroupKey and existingGroupKey ~= '' and existingGroupKey ~= idemKey then
          if redis.call('ZREM', existingGroupKey, curExisting) > 0 then
            local curW = tonumber(redis.call('GET', groupsWaitingKey)) or 0
            if curW > 0 then
              redis.call('DECR', groupsWaitingKey)
            end
          end
        end
        redis.call('DEL', existingJobKey)
        replaced = true
      end
    end

    if ttl and ttl > 0 then
      redis.call('SET', idemKey, candidateJobId, 'EX', ttl)
    else
      redis.call('SET', idemKey, candidateJobId)
    end

    if #ARGV >= 7 then
      redis.call('HSET', candidateJobKey, unpack(ARGV, 7))
    end

    if mode == 'delayed' then
      redis.call('ZADD', delayedKey, scoreOrPriority, candidateJobId)
    elseif mode == 'group' then
      local seq = redis.call('INCR', seqKey)
      local pScale = 10000000000
      local score = (10000 - scoreOrPriority) * pScale + (seq % pScale)
      redis.call('ZADD', newGroupKey, score, candidateJobId)
      redis.call('INCR', groupsWaitingKey)
      if redis.call('SADD', groupsSetKey, newGroupId) == 1 then
        redis.call('RPUSH', groupsListKey, newGroupId)
      end
      if redis.call('LLEN', notifyKey) == 0 then
        redis.call('RPUSH', notifyKey, '1')
      end
    elseif mode == 'priority' then
      local seq = redis.call('INCR', seqKey)
      local pScale = 10000000000
      local score = (10000 - scoreOrPriority) * pScale + (seq % pScale)
      redis.call('ZADD', priorityKey, score, candidateJobId)
      if redis.call('LLEN', notifyKey) == 0 then
        redis.call('RPUSH', notifyKey, '1')
      end
    else
      redis.call('RPUSH', mainKey, candidateJobId)
      if redis.call('LLEN', notifyKey) == 0 then
        redis.call('RPUSH', notifyKey, '1')
      end
    end

    return { replaced and 'replaced' or 'created', candidateJobId }
  `
};

const RELEASE_IDEMPOTENCY_SPEC = {
  numberOfKeys: 1,
  lua: `
    if redis.call('GET', KEYS[1]) == ARGV[1] then
      return redis.call('DEL', KEYS[1])
    end
    return 0
  `
};

const ENQUEUE_WITH_DEPS_SPEC = {
  lua: `
    local depsSetKey = KEYS[1]
    local waitingChildrenKey = KEYS[2]
    local jobKey = KEYS[3]
    local mainKey = KEYS[4]
    local priorityKey = KEYS[5]
    local seqKey = KEYS[6]
    local groupKey = KEYS[7]
    local groupsListKey = KEYS[8]
    local groupsSetKey = KEYS[9]
    local groupsWaitingKey = KEYS[10]
    local delayedKey = KEYS[11]
    local notifyKey = KEYS[12]

    local jobId = ARGV[1]
    local mode = ARGV[2]
    local scoreOrPriority = tonumber(ARGV[3]) or 5
    local groupId = ARGV[4]
    local depCount = tonumber(ARGV[5]) or 0

    local flatStart = 6 + depCount
    if #ARGV >= flatStart then
      redis.call('HSET', jobKey, unpack(ARGV, flatStart))
    end

    for i = 1, depCount do
      local depId = ARGV[5 + i]
      local depJobKey = KEYS[12 + (i - 1) * 2 + 1]
      local depDependentsKey = KEYS[12 + (i - 1) * 2 + 2]
      local depState = redis.call('HGET', depJobKey, 'state')
      if depState ~= 'completed' then
        redis.call('SADD', depsSetKey, depId)
        redis.call('SADD', depDependentsKey, jobId)
      end
    end

    if redis.call('SCARD', depsSetKey) > 0 then
      redis.call('HSET', jobKey, 'state', 'waiting-children')
      redis.call('SADD', waitingChildrenKey, jobId)
      return 'waiting-children'
    end

    if mode == 'delayed' then
      redis.call('HSET', jobKey, 'state', 'delayed')
      redis.call('ZADD', delayedKey, scoreOrPriority, jobId)
      return 'delayed'
    elseif mode == 'group' then
      redis.call('HSET', jobKey, 'state', 'waiting')
      local seq = redis.call('INCR', seqKey)
      local pScale = 10000000000
      local score = (10000 - scoreOrPriority) * pScale + (seq % pScale)
      redis.call('ZADD', groupKey, score, jobId)
      redis.call('INCR', groupsWaitingKey)
      if redis.call('SADD', groupsSetKey, groupId) == 1 then
        redis.call('RPUSH', groupsListKey, groupId)
      end
      if redis.call('LLEN', notifyKey) == 0 then
        redis.call('RPUSH', notifyKey, '1')
      end
      return 'group'
    elseif mode == 'priority' then
      redis.call('HSET', jobKey, 'state', 'waiting')
      local seq = redis.call('INCR', seqKey)
      local pScale = 10000000000
      local score = (10000 - scoreOrPriority) * pScale + (seq % pScale)
      redis.call('ZADD', priorityKey, score, jobId)
      if redis.call('LLEN', notifyKey) == 0 then
        redis.call('RPUSH', notifyKey, '1')
      end
      return 'priority'
    else
      redis.call('HSET', jobKey, 'state', 'waiting')
      redis.call('RPUSH', mainKey, jobId)
      if redis.call('LLEN', notifyKey) == 0 then
        redis.call('RPUSH', notifyKey, '1')
      end
      return 'main'
    end
  `
};

const COMPLETE_DEPENDENCY_SPEC = {
  numberOfKeys: 14,
  lua: `
    local depsSetKey = KEYS[1]
    local dependentsSetKey = KEYS[2]
    local parentJobKey = KEYS[3]
    local parentChildrenResultsKey = KEYS[4]
    local waitingChildrenKey = KEYS[5]
    local mainKey = KEYS[6]
    local priorityKey = KEYS[7]
    local seqKey = KEYS[8]
    local groupKey = KEYS[9]
    local groupsListKey = KEYS[10]
    local groupsSetKey = KEYS[11]
    local groupsWaitingKey = KEYS[12]
    local delayedKey = KEYS[13]
    local notifyKey = KEYS[14]

    local childId = ARGV[1]
    local parentId = ARGV[2]
    local serializedResult = ARGV[3]
    local now = tonumber(ARGV[4])
    local groupId = ARGV[5]

    redis.call('SREM', depsSetKey, childId)
    redis.call('SREM', dependentsSetKey, parentId)
    if serializedResult and serializedResult ~= '' then
      redis.call('HSET', parentChildrenResultsKey, childId, serializedResult)
    end

    if redis.call('SCARD', depsSetKey) > 0 then
      return { 0, 0 }
    end

    if redis.call('HGET', parentJobKey, 'state') ~= 'waiting-children' then
      return { 0, 0 }
    end

    redis.call('SREM', waitingChildrenKey, parentId)

    local meta = redis.call('HMGET', parentJobKey, 'delay', 'runAt', 'priority', 'group')
    local delayVal = tonumber(meta[1])
    local runAtVal = tonumber(meta[2])
    local priorityVal = tonumber(meta[3])
    local storedGroup = meta[4]

    local executeAt = nil
    if runAtVal and runAtVal > now then
      executeAt = runAtVal
    elseif delayVal and delayVal > 0 then
      executeAt = now + delayVal
    end

    if executeAt then
      redis.call('HSET', parentJobKey, 'state', 'delayed', 'executeAt', tostring(executeAt))
      redis.call('ZADD', delayedKey, executeAt, parentId)
      return { 2, executeAt }
    end

    redis.call('HSET', parentJobKey, 'state', 'waiting')

    if storedGroup and storedGroup ~= '' and groupId and groupId ~= '' then
      local seq = redis.call('INCR', seqKey)
      local p = priorityVal or 5
      local pScale = 10000000000
      local score = (10000 - p) * pScale + (seq % pScale)
      redis.call('ZADD', groupKey, score, parentId)
      redis.call('INCR', groupsWaitingKey)
      if redis.call('SADD', groupsSetKey, groupId) == 1 then
        redis.call('RPUSH', groupsListKey, groupId)
      end
      if redis.call('LLEN', notifyKey) == 0 then
        redis.call('RPUSH', notifyKey, '1')
      end
      return { 1, 0 }
    elseif priorityVal then
      local seq = redis.call('INCR', seqKey)
      local pScale = 10000000000
      local score = (10000 - priorityVal) * pScale + (seq % pScale)
      redis.call('ZADD', priorityKey, score, parentId)
      if redis.call('LLEN', notifyKey) == 0 then
        redis.call('RPUSH', notifyKey, '1')
      end
      return { 1, 0 }
    else
      redis.call('RPUSH', mainKey, parentId)
      if redis.call('LLEN', notifyKey) == 0 then
        redis.call('RPUSH', notifyKey, '1')
      end
      return { 1, 0 }
    end
  `
};

const SHOULD_PROCESS_SPEC = {
  numberOfKeys: 1,
  lua: `
    local current = redis.call('GET', KEYS[1])
    if not current then
      local candidate = ARGV[1]
      if not candidate or candidate == '' then
        candidate = '1'
      end
      local ttl = tonumber(ARGV[2])
      if ttl and ttl > 0 then
        redis.call('SET', KEYS[1], candidate, 'EX', ttl)
      else
        redis.call('SET', KEYS[1], candidate)
      end
      return 1
    end

    if ARGV[1] and ARGV[1] ~= '' and current == ARGV[1] then
      return 1
    end

    return 0
  `
};

const LUA_COMMANDS = {
  rqEnqueue: ENQUEUE_SPEC,
  rqEnqueueDelayed: ENQUEUE_DELAYED_SPEC,
  rqRegisterAndEnqueue: REGISTER_AND_ENQUEUE_SPEC,
  rqRegisterAndEnqueueDelayed: REGISTER_AND_ENQUEUE_DELAYED_SPEC,
  rqEnqueuePriority: ENQUEUE_PRIORITY_SPEC,
  rqRegisterAndEnqueuePriority: REGISTER_AND_ENQUEUE_PRIORITY_SPEC,
  rqEnqueueGroup: ENQUEUE_GROUP_SPEC,
  rqRegisterAndEnqueueGroup: REGISTER_AND_ENQUEUE_GROUP_SPEC,
  rqDebounceEnqueue: DEBOUNCE_ENQUEUE_SPEC,
  rqReplaceEnqueue: REPLACE_ENQUEUE_SPEC,
  rqReleaseIdempotency: RELEASE_IDEMPOTENCY_SPEC,
  rqEnqueueWithDeps: ENQUEUE_WITH_DEPS_SPEC,
  rqCompleteDependency: COMPLETE_DEPENDENCY_SPEC,
  rqShouldProcess: SHOULD_PROCESS_SPEC
};

/**
 * Handles atomic single-round-trip job enqueuing and idempotency checks using Redis.
 */
class IdempotencyManager {
  constructor(redisClient, keyPrefix = "rq", options = {}) {
    if (!redisClient) {
      throw new Error("Redis client is required for IdempotencyManager");
    }

    this.redis = redisClient;
    this.keyPrefix = keyPrefix;
    this.jobStateManager =
      options.jobStateManager || new JobStateManager(redisClient, keyPrefix);

    this.mainQueueKey = `${this.keyPrefix}:main`;
    this.delayedQueueKey = `${this.keyPrefix}:delayed`;
    this.priorityQueueKey = `${this.keyPrefix}:priority`;
    this.seqKey = `${this.keyPrefix}:seq`;
    this.groupsKey = `${this.keyPrefix}:groups`;
    this.groupsSetKey = `${this.keyPrefix}:groups_set`;
    this.groupsWaitingKey = `${this.keyPrefix}:groups_waiting`;
    this.notifyKey = `${this.keyPrefix}:notify`;
    this.waitingChildrenKey = `${this.keyPrefix}:waiting_children`;

    registerCommands(this.redis, LUA_COMMANDS);
  }

  groupQueueKey(groupId) {
    return `${this.keyPrefix}:group:${groupId}`;
  }

  depsKey(parentId) {
    return `${this.keyPrefix}:deps:${parentId}`;
  }

  dependentsKey(childId) {
    return `${this.keyPrefix}:dependents:${childId}`;
  }

  idempotencyRedisKey(key) {
    return `${this.keyPrefix}:idempotency:${key}`;
  }

  _buildFlatArgs(jobInput, state, options) {
    const jobObj = typeof jobInput === "string" ? JSON.parse(jobInput) : jobInput;
    const candidateJobId = String(jobObj.id);
    const flatFields = this.jobStateManager.buildFlatJobArgs(jobObj, state, options);
    return { candidateJobId, flatFields };
  }

  _validateTtl(ttlSeconds) {
    if (ttlSeconds !== undefined && ttlSeconds !== null) {
      if (typeof ttlSeconds !== "number" || !Number.isInteger(ttlSeconds)) {
        throw new Error("ttlSeconds must be an integer");
      }
    }
    return typeof ttlSeconds === "number" && Number.isFinite(ttlSeconds) && ttlSeconds > 0
      ? ttlSeconds
      : 0;
  }

  /**
   * Atomically saves the job hash and pushes the job ID to the main queue in a single round-trip.
   */
  async enqueue(mainQueueKey, job, options = {}) {
    if (!job) {
      throw new Error("job is required for enqueue");
    }
    const queueKey = mainQueueKey || this.mainQueueKey;
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "waiting", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);

    return await execLua(
      this.redis,
      "rqEnqueue",
      ENQUEUE_SPEC,
      [queueKey, jobKey, this.notifyKey],
      [candidateJobId, ...flatFields]
    );
  }

  /**
   * Atomically saves the job hash and adds the job ID to the delayed sorted set in a single round-trip.
   */
  async enqueueDelayed(delayedQueueKey, job, executeAt, options = {}) {
    if (!job) {
      throw new Error("job is required for enqueueDelayed");
    }
    const queueKey = delayedQueueKey || `${this.keyPrefix}:delayed`;
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "delayed", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);

    return await execLua(
      this.redis,
      "rqEnqueueDelayed",
      ENQUEUE_DELAYED_SPEC,
      [queueKey, jobKey],
      [candidateJobId, executeAt, ...flatFields]
    );
  }

  /**
   * Appends an atomic non-idempotent enqueue command to an ioredis pipeline.
   */
  appendEnqueue(pipeline, mainQueueKey, job, options = {}) {
    if (!job) {
      throw new Error("job is required for appendEnqueue");
    }
    const queueKey = mainQueueKey || this.mainQueueKey;
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "waiting", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);

    appendLua(
      pipeline,
      this.redis,
      "rqEnqueue",
      ENQUEUE_SPEC,
      [queueKey, jobKey, this.notifyKey],
      [candidateJobId, ...flatFields]
    );
  }

  /**
   * Appends an atomic non-idempotent delayed enqueue command to an ioredis pipeline.
   */
  appendEnqueueDelayed(pipeline, delayedQueueKey, job, executeAt, options = {}) {
    if (!job) {
      throw new Error("job is required for appendEnqueueDelayed");
    }
    const queueKey = delayedQueueKey || `${this.keyPrefix}:delayed`;
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "delayed", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);

    appendLua(
      pipeline,
      this.redis,
      "rqEnqueueDelayed",
      ENQUEUE_DELAYED_SPEC,
      [queueKey, jobKey],
      [candidateJobId, executeAt, ...flatFields]
    );
  }

  /**
   * Atomically checks idempotency, saves job hash, and pushes job ID to the main queue.
   * If the idempotency key already exists, returns the existing job ID without creating a hash or pushing.
   */
  async registerAndEnqueue(mainQueueKey, idempotencyKey, job, ttlSeconds = null, options = {}) {
    if (!idempotencyKey) {
      throw new Error("idempotencyKey is required for registerAndEnqueue");
    }
    if (!job) {
      throw new Error("job is required for registerAndEnqueue");
    }

    const ttlArg = this._validateTtl(ttlSeconds);
    const redisKey = this.idempotencyRedisKey(idempotencyKey);
    const queueKey = mainQueueKey || this.mainQueueKey;
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "waiting", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);

    return await execLua(
      this.redis,
      "rqRegisterAndEnqueue",
      REGISTER_AND_ENQUEUE_SPEC,
      [redisKey, queueKey, jobKey, this.notifyKey],
      [candidateJobId, ttlArg, ...flatFields]
    );
  }

  /**
   * Atomically checks idempotency, saves job hash, and adds job ID to the delayed sorted set.
   */
  async registerAndEnqueueDelayed(
    delayedQueueKey,
    idempotencyKey,
    job,
    executeAt,
    ttlSeconds = null,
    options = {}
  ) {
    if (!idempotencyKey) {
      throw new Error("idempotencyKey is required for registerAndEnqueueDelayed");
    }
    if (!job) {
      throw new Error("job is required for registerAndEnqueueDelayed");
    }

    const ttlArg = this._validateTtl(ttlSeconds);
    const redisKey = `${this.keyPrefix}:idempotency:${idempotencyKey}`;
    const queueKey = delayedQueueKey || `${this.keyPrefix}:delayed`;
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "delayed", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);

    return await execLua(
      this.redis,
      "rqRegisterAndEnqueueDelayed",
      REGISTER_AND_ENQUEUE_DELAYED_SPEC,
      [redisKey, queueKey, jobKey],
      [candidateJobId, ttlArg, executeAt, ...flatFields]
    );
  }

  /**
   * Appends an atomic registerAndEnqueue command to an ioredis pipeline.
   */
  appendRegisterAndEnqueue(pipeline, mainQueueKey, idempotencyKey, job, ttlSeconds = null, options = {}) {
    if (!idempotencyKey) {
      throw new Error("idempotencyKey is required for appendRegisterAndEnqueue");
    }
    if (!job) {
      throw new Error("job is required for appendRegisterAndEnqueue");
    }

    const ttlArg = this._validateTtl(ttlSeconds);
    const redisKey = this.idempotencyRedisKey(idempotencyKey);
    const queueKey = mainQueueKey || this.mainQueueKey;
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "waiting", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);

    appendLua(
      pipeline,
      this.redis,
      "rqRegisterAndEnqueue",
      REGISTER_AND_ENQUEUE_SPEC,
      [redisKey, queueKey, jobKey, this.notifyKey],
      [candidateJobId, ttlArg, ...flatFields]
    );
  }

  /**
   * Appends an atomic registerAndEnqueueDelayed command to an ioredis pipeline.
   */
  appendRegisterAndEnqueueDelayed(
    pipeline,
    delayedQueueKey,
    idempotencyKey,
    job,
    executeAt,
    ttlSeconds = null,
    options = {}
  ) {
    if (!idempotencyKey) {
      throw new Error("idempotencyKey is required for appendRegisterAndEnqueueDelayed");
    }
    if (!job) {
      throw new Error("job is required for appendRegisterAndEnqueueDelayed");
    }

    const ttlArg = this._validateTtl(ttlSeconds);
    const redisKey = `${this.keyPrefix}:idempotency:${idempotencyKey}`;
    const queueKey = delayedQueueKey || `${this.keyPrefix}:delayed`;
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "delayed", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);

    appendLua(
      pipeline,
      this.redis,
      "rqRegisterAndEnqueueDelayed",
      REGISTER_AND_ENQUEUE_DELAYED_SPEC,
      [redisKey, queueKey, jobKey],
      [candidateJobId, ttlArg, executeAt, ...flatFields]
    );
  }

  /**
   * Returns true if job should proceed.
   * Returns false if duplicate.
   *
   * Supports both legacy signature (idempotencyKey, ttlSeconds)
   * and job-aware verification (idempotencyKey, ttlSeconds, jobId).
   */
  async shouldProcess(idempotencyKey, ttlSeconds = null, jobId = null) {
    if (typeof idempotencyKey === "object" && idempotencyKey !== null) {
      jobId = idempotencyKey.id;
      ttlSeconds = idempotencyKey.ttlSeconds ?? null;
      idempotencyKey = idempotencyKey.idempotencyKey;
    }

    if (!idempotencyKey) {
      return true;
    }

    const ttlArg = this._validateTtl(ttlSeconds);
    const redisKey = `${this.keyPrefix}:idempotency:${idempotencyKey}`;

    const result = await execLua(
      this.redis,
      "rqShouldProcess",
      SHOULD_PROCESS_SPEC,
      [redisKey],
      [jobId || "", ttlArg]
    );

    return result === 1;
  }

  /**
   * Atomically enqueues a prioritized job into the priority ZSET.
   */
  async enqueuePriority(job, priority, options = {}) {
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "waiting", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);
    return await execLua(
      this.redis,
      "rqEnqueuePriority",
      ENQUEUE_PRIORITY_SPEC,
      [this.priorityQueueKey, this.seqKey, jobKey, this.notifyKey],
      [candidateJobId, priority, ...flatFields]
    );
  }

  /**
   * Atomically registers idempotency key and enqueues a prioritized job.
   */
  async registerAndEnqueuePriority(idempotencyKey, job, priority, ttlSeconds = null, options = {}) {
    const ttlArg = this._validateTtl(ttlSeconds);
    const redisKey = this.idempotencyRedisKey(idempotencyKey);
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "waiting", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);

    return await execLua(
      this.redis,
      "rqRegisterAndEnqueuePriority",
      REGISTER_AND_ENQUEUE_PRIORITY_SPEC,
      [redisKey, this.priorityQueueKey, this.seqKey, jobKey, this.notifyKey],
      [candidateJobId, ttlArg, priority, ...flatFields]
    );
  }

  appendEnqueuePriority(pipeline, job, priority, options = {}) {
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "waiting", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);
    appendLua(
      pipeline,
      this.redis,
      "rqEnqueuePriority",
      ENQUEUE_PRIORITY_SPEC,
      [this.priorityQueueKey, this.seqKey, jobKey, this.notifyKey],
      [candidateJobId, priority, ...flatFields]
    );
  }

  appendRegisterAndEnqueuePriority(pipeline, idempotencyKey, job, priority, ttlSeconds = null, options = {}) {
    const ttlArg = this._validateTtl(ttlSeconds);
    const redisKey = this.idempotencyRedisKey(idempotencyKey);
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "waiting", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);
    appendLua(
      pipeline,
      this.redis,
      "rqRegisterAndEnqueuePriority",
      REGISTER_AND_ENQUEUE_PRIORITY_SPEC,
      [redisKey, this.priorityQueueKey, this.seqKey, jobKey, this.notifyKey],
      [candidateJobId, ttlArg, priority, ...flatFields]
    );
  }

  /**
   * Atomically enqueues a grouped job into its fair-queuing group queue.
   */
  async enqueueGroup(job, groupId, priority = 5, options = {}) {
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "waiting", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);
    return await execLua(
      this.redis,
      "rqEnqueueGroup",
      ENQUEUE_GROUP_SPEC,
      [
        this.groupQueueKey(groupId),
        this.groupsKey,
        this.groupsSetKey,
        this.groupsWaitingKey,
        this.seqKey,
        jobKey,
        this.notifyKey
      ],
      [candidateJobId, groupId, priority, ...flatFields]
    );
  }

  /**
   * Atomically registers idempotency key and enqueues a grouped job.
   */
  async registerAndEnqueueGroup(idempotencyKey, job, groupId, priority = 5, ttlSeconds = null, options = {}) {
    const ttlArg = this._validateTtl(ttlSeconds);
    const redisKey = this.idempotencyRedisKey(idempotencyKey);
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "waiting", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);

    return await execLua(
      this.redis,
      "rqRegisterAndEnqueueGroup",
      REGISTER_AND_ENQUEUE_GROUP_SPEC,
      [
        redisKey,
        this.groupQueueKey(groupId),
        this.groupsKey,
        this.groupsSetKey,
        this.groupsWaitingKey,
        this.seqKey,
        jobKey,
        this.notifyKey
      ],
      [candidateJobId, ttlArg, groupId, priority, ...flatFields]
    );
  }

  appendEnqueueGroup(pipeline, job, groupId, priority = 5, options = {}) {
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "waiting", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);
    appendLua(
      pipeline,
      this.redis,
      "rqEnqueueGroup",
      ENQUEUE_GROUP_SPEC,
      [
        this.groupQueueKey(groupId),
        this.groupsKey,
        this.groupsSetKey,
        this.groupsWaitingKey,
        this.seqKey,
        jobKey,
        this.notifyKey
      ],
      [candidateJobId, groupId, priority, ...flatFields]
    );
  }

  appendRegisterAndEnqueueGroup(pipeline, idempotencyKey, job, groupId, priority = 5, ttlSeconds = null, options = {}) {
    const ttlArg = this._validateTtl(ttlSeconds);
    const redisKey = this.idempotencyRedisKey(idempotencyKey);
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "waiting", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);
    appendLua(
      pipeline,
      this.redis,
      "rqRegisterAndEnqueueGroup",
      REGISTER_AND_ENQUEUE_GROUP_SPEC,
      [
        redisKey,
        this.groupQueueKey(groupId),
        this.groupsKey,
        this.groupsSetKey,
        this.groupsWaitingKey,
        this.seqKey,
        jobKey,
        this.notifyKey
      ],
      [candidateJobId, ttlArg, groupId, priority, ...flatFields]
    );
  }

  /**
   * Debounced enqueue: pushes delayed execution window forward if pending, or creates new.
   */
  async debounceEnqueue(idempotencyKey, job, executeAt, delayMs, ttlSeconds = null, options = {}) {
    const ttlArg = this._validateTtl(ttlSeconds);
    const idemKey = this.idempotencyRedisKey(idempotencyKey);
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "delayed", options);
    const candidateJobKey = this.jobStateManager.jobKey(candidateJobId);
    const serializedData =
      job.data !== undefined ? JobStateManager.safeStringify(job.data) : "";

    for (let attempt = 0; attempt < 5; attempt++) {
      const existingId = await this.redis.get(idemKey);
      let existingJobKey = candidateJobKey;
      let existingGroupKey = idemKey;
      if (existingId) {
        existingJobKey = this.jobStateManager.jobKey(existingId);
        const existingGroup = await this.redis.hget(existingJobKey, "group");
        if (existingGroup) {
          existingGroupKey = this.groupQueueKey(existingGroup);
        }
      }

      const res = await execLua(
        this.redis,
        "rqDebounceEnqueue",
        DEBOUNCE_ENQUEUE_SPEC,
        [
          idemKey,
          this.delayedQueueKey,
          candidateJobKey,
          existingJobKey,
          this.mainQueueKey,
          this.priorityQueueKey,
          existingGroupKey,
          this.groupsSetKey,
          this.groupsWaitingKey
        ],
        [
          candidateJobId,
          ttlArg,
          executeAt,
          existingId || "",
          serializedData || "",
          delayMs,
          ...flatFields
        ]
      );

      if (Array.isArray(res) && res[0] === "retry") {
        continue;
      }

      return {
        action: Array.isArray(res) ? res[0] : "created",
        jobId: Array.isArray(res) ? res[1] : candidateJobId
      };
    }

    throw new Error("Failed to debounce job due to concurrent contention");
  }

  /**
   * Replace enqueue: removes any existing waiting/delayed job for key and enqueues new job.
   */
  async replaceEnqueue(idempotencyKey, job, mode, scoreOrPriority, groupId, ttlSeconds = null, options = {}) {
    const ttlArg = this._validateTtl(ttlSeconds);
    const idemKey = this.idempotencyRedisKey(idempotencyKey);
    const initialState = mode === "delayed" ? "delayed" : "waiting";
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, initialState, options);
    const candidateJobKey = this.jobStateManager.jobKey(candidateJobId);
    const newGroupKey = groupId ? this.groupQueueKey(groupId) : this.mainQueueKey;

    for (let attempt = 0; attempt < 5; attempt++) {
      const existingId = await this.redis.get(idemKey);
      let existingJobKey = candidateJobKey;
      let existingGroupKey = idemKey;
      if (existingId) {
        existingJobKey = this.jobStateManager.jobKey(existingId);
        const existingGroup = await this.redis.hget(existingJobKey, "group");
        if (existingGroup) {
          existingGroupKey = this.groupQueueKey(existingGroup);
        }
      }

      const res = await execLua(
        this.redis,
        "rqReplaceEnqueue",
        REPLACE_ENQUEUE_SPEC,
        [
          idemKey,
          candidateJobKey,
          existingJobKey,
          this.mainQueueKey,
          this.delayedQueueKey,
          this.priorityQueueKey,
          this.seqKey,
          existingGroupKey,
          newGroupKey,
          this.groupsKey,
          this.groupsSetKey,
          this.groupsWaitingKey,
          this.notifyKey
        ],
        [
          candidateJobId,
          ttlArg,
          existingId || "",
          mode,
          scoreOrPriority,
          groupId || "",
          ...flatFields
        ]
      );

      if (Array.isArray(res) && res[0] === "retry") {
        continue;
      }

      return {
        action: Array.isArray(res) ? res[0] : "created",
        jobId: Array.isArray(res) ? res[1] : candidateJobId
      };
    }

    throw new Error("Failed to replace job due to concurrent contention");
  }

  /**
   * Releases an idempotency key only if its stored value matches jobId.
   */
  async releaseIdempotencyKey(idempotencyKey, jobId) {
    if (!idempotencyKey || !jobId) return 0;
    return await execLua(
      this.redis,
      "rqReleaseIdempotency",
      RELEASE_IDEMPOTENCY_SPEC,
      [this.idempotencyRedisKey(idempotencyKey)],
      [String(jobId)]
    );
  }

  /**
   * Atomically enqueues a job with parent-child dependencies (dependsOn).
   */
  async enqueueWithDependencies(job, depIds, mode, scoreOrPriority, groupId, options = {}) {
    const uniqueDeps = Array.from(new Set(depIds.map(String)));
    const initialState = mode === "delayed" ? "delayed" : "waiting";
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, initialState, options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);
    const depsSetKey = this.depsKey(candidateJobId);
    const groupKey = groupId ? this.groupQueueKey(groupId) : this.mainQueueKey;

    const depKeys = [];
    for (const depId of uniqueDeps) {
      depKeys.push(this.jobStateManager.jobKey(depId), this.dependentsKey(depId));
    }

    const keys = [
      depsSetKey,
      this.waitingChildrenKey,
      jobKey,
      this.mainQueueKey,
      this.priorityQueueKey,
      this.seqKey,
      groupKey,
      this.groupsKey,
      this.groupsSetKey,
      this.groupsWaitingKey,
      this.delayedQueueKey,
      this.notifyKey,
      ...depKeys
    ];

    const args = [
      candidateJobId,
      mode,
      scoreOrPriority,
      groupId || "",
      uniqueDeps.length,
      ...uniqueDeps,
      ...flatFields
    ];

    const finalMode = await execLua(
      this.redis,
      "rqEnqueueWithDeps",
      ENQUEUE_WITH_DEPS_SPEC,
      keys,
      args
    );

    return { jobId: candidateJobId, mode: finalMode };
  }

  /**
   * Appends dependency-backed enqueue to an ioredis pipeline (used by enqueueFlow).
   */
  appendEnqueueWithDependencies(pipeline, job, depIds, mode, scoreOrPriority, groupId, options = {}) {
    const uniqueDeps = Array.from(new Set(depIds.map(String)));
    const initialState = mode === "delayed" ? "delayed" : "waiting";
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, initialState, options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);
    const depsSetKey = this.depsKey(candidateJobId);
    const groupKey = groupId ? this.groupQueueKey(groupId) : this.mainQueueKey;

    const depKeys = [];
    for (const depId of uniqueDeps) {
      depKeys.push(this.jobStateManager.jobKey(depId), this.dependentsKey(depId));
    }

    const keys = [
      depsSetKey,
      this.waitingChildrenKey,
      jobKey,
      this.mainQueueKey,
      this.priorityQueueKey,
      this.seqKey,
      groupKey,
      this.groupsKey,
      this.groupsSetKey,
      this.groupsWaitingKey,
      this.delayedQueueKey,
      this.notifyKey,
      ...depKeys
    ];

    const args = [
      candidateJobId,
      mode,
      scoreOrPriority,
      groupId || "",
      uniqueDeps.length,
      ...uniqueDeps,
      ...flatFields
    ];

    appendLua(
      pipeline,
      this.redis,
      "rqEnqueueWithDeps",
      ENQUEUE_WITH_DEPS_SPEC,
      keys,
      args
    );
  }

  /**
   * Atomically resolves a completed child dependency for all its dependent parents.
   * Returns list of { parentId, delayedExecuteAt } for parents that transitioned.
   */
  async completeChildDependencies(childId, result) {
    if (!childId) return [];
    const dependentsKey = this.dependentsKey(childId);
    const parentIds = await this.redis.smembers(dependentsKey);
    if (!Array.isArray(parentIds) || parentIds.length === 0) {
      return [];
    }

    const serializedResult =
      result !== undefined ? JobStateManager.safeStringify(result) : "";
    const now = Date.now();
    const unblocked = [];

    for (const parentId of parentIds) {
      const parentJobKey = this.jobStateManager.jobKey(parentId);
      const parentGroup = await this.redis.hget(parentJobKey, "group");
      const groupKey = parentGroup ? this.groupQueueKey(parentGroup) : this.mainQueueKey;

      const res = await execLua(
        this.redis,
        "rqCompleteDependency",
        COMPLETE_DEPENDENCY_SPEC,
        [
          this.depsKey(parentId),
          dependentsKey,
          parentJobKey,
          this.jobStateManager.jobChildrenResultsKey(parentId),
          this.waitingChildrenKey,
          this.mainQueueKey,
          this.priorityQueueKey,
          this.seqKey,
          groupKey,
          this.groupsKey,
          this.groupsSetKey,
          this.groupsWaitingKey,
          this.delayedQueueKey,
          this.notifyKey
        ],
        [String(childId), String(parentId), serializedResult || "", now, parentGroup || ""]
      );

      if (Array.isArray(res) && Number(res[0]) > 0) {
        unblocked.push({
          parentId,
          status: Number(res[0]),
          executeAt: Number(res[0]) === 2 ? Number(res[1]) : null
        });
      }
    }

    return unblocked;
  }
}

module.exports = IdempotencyManager;
