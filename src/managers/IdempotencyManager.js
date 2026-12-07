const { registerCommands, execLua, appendLua } = require("../redis/LuaScripts");
const JobStateManager = require("./JobStateManager");

const ENQUEUE_SPEC = {
  numberOfKeys: 2,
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
  numberOfKeys: 3,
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

    registerCommands(this.redis, LUA_COMMANDS);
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
    const queueKey = mainQueueKey || `${this.keyPrefix}:main`;
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "waiting", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);

    return await execLua(
      this.redis,
      "rqEnqueue",
      ENQUEUE_SPEC,
      [queueKey, jobKey],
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
    const queueKey = mainQueueKey || `${this.keyPrefix}:main`;
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "waiting", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);

    appendLua(
      pipeline,
      this.redis,
      "rqEnqueue",
      ENQUEUE_SPEC,
      [queueKey, jobKey],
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
    const redisKey = `${this.keyPrefix}:idempotency:${idempotencyKey}`;
    const queueKey = mainQueueKey || `${this.keyPrefix}:main`;
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "waiting", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);

    return await execLua(
      this.redis,
      "rqRegisterAndEnqueue",
      REGISTER_AND_ENQUEUE_SPEC,
      [redisKey, queueKey, jobKey],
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
    const redisKey = `${this.keyPrefix}:idempotency:${idempotencyKey}`;
    const queueKey = mainQueueKey || `${this.keyPrefix}:main`;
    const { candidateJobId, flatFields } = this._buildFlatArgs(job, "waiting", options);
    const jobKey = this.jobStateManager.jobKey(candidateJobId);

    appendLua(
      pipeline,
      this.redis,
      "rqRegisterAndEnqueue",
      REGISTER_AND_ENQUEUE_SPEC,
      [redisKey, queueKey, jobKey],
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
}

module.exports = IdempotencyManager;
