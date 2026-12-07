const { RetryableError } = require("../errors/Errors");
const { registerCommands, execLua } = require("../redis/LuaScripts");
const JobStateManager = require("./JobStateManager");

const PROMOTE_BATCH_SIZE = 100;

const SCHEDULE_RETRY_SPEC = {
  numberOfKeys: 2,
  lua: `
    local delayedKey = KEYS[1]
    local jobKey = KEYS[2]
    local jobId = ARGV[1]
    local executeAt = tonumber(ARGV[2])
    local attempt = ARGV[3]
    local now = ARGV[4]
    local errorMsg = ARGV[5]
    local serializedData = ARGV[6]
    local createdAt = ARGV[7]

    redis.call('ZADD', delayedKey, executeAt, jobId)

    if redis.call('EXISTS', jobKey) == 0 then
      if serializedData and serializedData ~= '' then
        redis.call('HSET', jobKey, 'id', jobId, 'data', serializedData, 'createdAt', createdAt)
      else
        redis.call('HSET', jobKey, 'id', jobId, 'createdAt', createdAt)
      end
    end

    redis.call(
      'HSET',
      jobKey,
      'state', 'delayed',
      'attempt', attempt,
      'retriedAt', now,
      'failedAt', now,
      'lastError', errorMsg,
      'failureReason', errorMsg,
      'executeAt', tostring(executeAt)
    )
    return 1
  `
};

const PROMOTE_DUE_RETRIES_SPEC = {
  numberOfKeys: 3,
  lua: `
    local destTypeTable = redis.call('TYPE', KEYS[2])
    local destinationType = type(destTypeTable) == 'table' and destTypeTable.ok or destTypeTable
    if destinationType ~= 'none' and destinationType ~= 'list' then
      return redis.error_reply('Main queue key must be a Redis list')
    end

    local dueIds = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
    local promotedIds = {}

    for _, id in ipairs(dueIds) do
      if redis.call('ZREM', KEYS[1], id) == 1 then
        redis.call('RPUSH', KEYS[2], id)
        table.insert(promotedIds, id)
      end
    end

    if #promotedIds > 0 and KEYS[3] and KEYS[3] ~= '' and redis.call('LLEN', KEYS[3]) == 0 then
      redis.call('RPUSH', KEYS[3], '1')
    end

    local nextScore = false
    if #dueIds >= tonumber(ARGV[2]) then
      nextScore = ARGV[1]
    else
      local nextEntry = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
      if nextEntry and #nextEntry >= 2 then
        nextScore = nextEntry[2]
      end
    end

    return { promotedIds, nextScore }
  `
};

const MARK_WAITING_BATCH_SPEC = {
  lua: `
    local mainKey = KEYS[1]
    local priorityKey = KEYS[2]
    local seqKey = KEYS[3]
    local grouped = {}

    for i = 1, #ARGV do
      local id = ARGV[i]
      local jobKey = KEYS[3 + i]
      if redis.call('HGET', jobKey, 'state') == 'delayed' then
        redis.call('HSET', jobKey, 'state', 'waiting')
      end
      local meta = redis.call('HMGET', jobKey, 'priority', 'group')
      local priorityVal = tonumber(meta[1])
      local groupVal = meta[2]
      if groupVal and groupVal ~= '' then
        table.insert(grouped, { id, groupVal, priorityVal or 5 })
      elseif priorityVal then
        if redis.call('LREM', mainKey, 1, id) > 0 then
          local seq = redis.call('INCR', seqKey)
          local pScale = 10000000000
          local score = (10000 - priorityVal) * pScale + (seq % pScale)
          redis.call('ZADD', priorityKey, score, id)
        end
      end
    end
    return grouped
  `
};

const ROUTE_PROMOTED_GROUP_SPEC = {
  numberOfKeys: 7,
  lua: `
    local mainKey = KEYS[1]
    local groupKey = KEYS[2]
    local groupsListKey = KEYS[3]
    local groupsSetKey = KEYS[4]
    local groupsWaitingKey = KEYS[5]
    local seqKey = KEYS[6]
    local notifyKey = KEYS[7]

    local id = ARGV[1]
    local groupId = ARGV[2]
    local priority = tonumber(ARGV[3]) or 5

    if redis.call('LREM', mainKey, 1, id) > 0 then
      local seq = redis.call('INCR', seqKey)
      local pScale = 10000000000
      local score = (10000 - priority) * pScale + (seq % pScale)
      redis.call('ZADD', groupKey, score, id)
      redis.call('INCR', groupsWaitingKey)
      if redis.call('SADD', groupsSetKey, groupId) == 1 then
        redis.call('RPUSH', groupsListKey, groupId)
      end
      if notifyKey and notifyKey ~= '' and redis.call('LLEN', notifyKey) == 0 then
        redis.call('RPUSH', notifyKey, '1')
      end
      return 1
    end
    return 0
  `
};

const LUA_COMMANDS = {
  rqScheduleRetry: SCHEDULE_RETRY_SPEC,
  rqPromoteDueRetries: PROMOTE_DUE_RETRIES_SPEC,
  rqMarkWaitingBatch: MARK_WAITING_BATCH_SPEC,
  rqRoutePromotedGroup: ROUTE_PROMOTED_GROUP_SPEC
};

function validateDelaysArray(delays) {
  if (delays === undefined || delays === null) {
    return;
  }
  if (!Array.isArray(delays) || delays.length === 0) {
    throw new Error("delays must be a non-empty array of non-negative numbers");
  }
  for (const d of delays) {
    if (typeof d !== "number" || !Number.isFinite(d) || d < 0) {
      throw new Error("delays must be a non-empty array of non-negative numbers");
    }
  }
}

/**
 * Validates retry and backoff options.
 * Throws a descriptive Error if any option is invalid.
 */
function validateBackoffOptions(options = {}) {
  if (!options || typeof options !== "object") {
    return;
  }

  const { maxRetries, baseDelay, maxDelay, jitter, strategy, backoff, fn, delays } = options;

  if (maxRetries !== undefined && maxRetries !== null) {
    if (typeof maxRetries !== "number" || !Number.isInteger(maxRetries) || maxRetries < 0) {
      throw new Error("maxRetries must be a non-negative integer");
    }
  }

  if (baseDelay !== undefined && baseDelay !== null) {
    if (typeof baseDelay !== "number" || !Number.isFinite(baseDelay) || baseDelay < 0) {
      throw new Error("baseDelay must be a non-negative number");
    }
  }

  if (maxDelay !== undefined && maxDelay !== null) {
    if (typeof maxDelay !== "number" || !Number.isFinite(maxDelay) || maxDelay < 0) {
      throw new Error("maxDelay must be a non-negative number");
    }
  }

  if (jitter !== undefined && jitter !== null) {
    if (typeof jitter !== "boolean") {
      throw new Error("jitter must be a boolean");
    }
  }

  validateDelaysArray(delays);

  if (strategy !== undefined && strategy !== null) {
    if (!["exponential", "fixed", "custom"].includes(strategy)) {
      throw new Error(`Invalid backoff strategy: "${strategy}". Must be "exponential", "fixed", or "custom"`);
    }
    if (strategy === "custom") {
      const customFn =
        fn ||
        (backoff && typeof backoff === "object" ? backoff.fn : null) ||
        (typeof backoff === "function" ? backoff : null);
      if (typeof customFn !== "function") {
        throw new Error("Custom backoff strategy requires a fn callback function");
      }
    }
  }

  if (fn !== undefined && fn !== null) {
    if (typeof fn !== "function") {
      throw new Error("backoff fn must be a function");
    }
  }

  if (backoff !== undefined && backoff !== null) {
    if (typeof backoff === "function") {
      // valid custom function shorthand
    } else if (typeof backoff === "string") {
      if (!["exponential", "fixed", "custom"].includes(backoff)) {
        throw new Error(`Invalid backoff strategy: "${backoff}". Must be "exponential", "fixed", or "custom"`);
      }
      if (backoff === "custom" && typeof fn !== "function") {
        throw new Error("Custom backoff strategy requires a fn callback function");
      }
    } else if (typeof backoff === "object" && !Array.isArray(backoff)) {
      if (backoff.maxRetries !== undefined && backoff.maxRetries !== null) {
        if (typeof backoff.maxRetries !== "number" || !Number.isInteger(backoff.maxRetries) || backoff.maxRetries < 0) {
          throw new Error("maxRetries must be a non-negative integer");
        }
      }
      if (backoff.baseDelay !== undefined && backoff.baseDelay !== null) {
        if (typeof backoff.baseDelay !== "number" || !Number.isFinite(backoff.baseDelay) || backoff.baseDelay < 0) {
          throw new Error("baseDelay must be a non-negative number");
        }
      }
      if (backoff.maxDelay !== undefined && backoff.maxDelay !== null) {
        if (typeof backoff.maxDelay !== "number" || !Number.isFinite(backoff.maxDelay) || backoff.maxDelay < 0) {
          throw new Error("maxDelay must be a non-negative number");
        }
      }
      if (backoff.jitter !== undefined && backoff.jitter !== null) {
        if (typeof backoff.jitter !== "boolean") {
          throw new Error("jitter must be a boolean");
        }
      }
      validateDelaysArray(backoff.delays);
      if (backoff.strategy !== undefined && backoff.strategy !== null) {
        if (!["exponential", "fixed", "custom"].includes(backoff.strategy)) {
          throw new Error(`Invalid backoff strategy: "${backoff.strategy}". Must be "exponential", "fixed", or "custom"`);
        }
        if (backoff.strategy === "custom" && typeof backoff.fn !== "function" && typeof fn !== "function") {
          throw new Error("Custom backoff strategy requires a fn callback function");
        }
      }
      if (backoff.fn !== undefined && backoff.fn !== null) {
        if (typeof backoff.fn !== "function") {
          throw new Error("backoff fn must be a function");
        }
      }
    } else {
      throw new Error("backoff must be an object, string, or function");
    }
  }
}

/**
 * Extracts normalized backoff properties from string, function, or object backoff definitions.
 */
function extractBackoffOptions(input) {
  if (!input) return {};
  if (typeof input === "function") {
    return { strategy: "custom", fn: input };
  }
  if (typeof input === "string") {
    return { strategy: input };
  }
  if (typeof input === "object" && !Array.isArray(input)) {
    const res = {};
    if (input.strategy !== undefined) res.strategy = input.strategy;
    if (input.baseDelay !== undefined) res.baseDelay = input.baseDelay;
    if (input.maxDelay !== undefined) res.maxDelay = input.maxDelay;
    if (input.jitter !== undefined) res.jitter = input.jitter;
    if (input.fn !== undefined) res.fn = input.fn;
    if (input.maxRetries !== undefined) res.maxRetries = input.maxRetries;
    if (input.delays !== undefined) res.delays = input.delays;
    return res;
  }
  return {};
}

/**
 * Handles retry logic with configurable backoff strategies (exponential, fixed, custom, and declarative delays).
 */
class RetryManager {
  constructor(redisClient, dlqManager, options = {}) {
    if (!redisClient) {
      throw new Error("Redis client is required for RetryManager");
    }

    if (!dlqManager) {
      throw new Error("DLQManager is required for RetryManager");
    }

    validateBackoffOptions(options);

    this.redis = redisClient;
    this.dlqManager = dlqManager;

    const extractedBackoff = extractBackoffOptions(options.backoff);

    this.maxRetries = options.maxRetries ?? extractedBackoff.maxRetries ?? 3;
    this.baseDelay = options.baseDelay ?? extractedBackoff.baseDelay ?? 500;
    this.maxDelay = options.maxDelay ?? extractedBackoff.maxDelay ?? 60000;
    this.strategy = options.strategy ?? extractedBackoff.strategy ?? "exponential";
    this.jitter = options.jitter ?? extractedBackoff.jitter ?? false;
    this.delays = options.delays ?? extractedBackoff.delays ?? null;
    this.fn = options.fn ?? extractedBackoff.fn ?? null;
    this.backoff = options.backoff;

    this.keyPrefix = options.keyPrefix ?? "rq";
    this.onRetrying = options.onRetrying ?? null;
    this.onDelayedScheduled = options.onDelayedScheduled ?? null;
    this.jobStateManager = options.jobStateManager ?? null;

    registerCommands(this.redis, LUA_COMMANDS);
  }

  /**
   * Resolves effective backoff and retry settings using three-level configuration precedence:
   * per-job > worker-level > queue-level defaults.
   */
  resolveBackoffConfig(job, workerOptions = {}) {
    const jobBackoff = extractBackoffOptions(job?.backoff);
    const workerBackoff = extractBackoffOptions(workerOptions?.backoff);
    const queueBackoff = extractBackoffOptions(this.backoff);

    const jobOpts = {
      strategy: jobBackoff.strategy ?? job?.strategy,
      baseDelay: jobBackoff.baseDelay ?? job?.baseDelay,
      maxDelay: jobBackoff.maxDelay ?? job?.maxDelay,
      jitter: jobBackoff.jitter ?? job?.jitter,
      delays: jobBackoff.delays ?? job?.delays,
      fn: jobBackoff.fn ?? job?._customBackoffFn ?? job?.fn,
      maxRetries: jobBackoff.maxRetries ?? job?.maxRetries
    };

    const workerOpts = {
      strategy: workerBackoff.strategy ?? workerOptions?.strategy,
      baseDelay: workerBackoff.baseDelay ?? workerOptions?.baseDelay,
      maxDelay: workerBackoff.maxDelay ?? workerOptions?.maxDelay,
      jitter: workerBackoff.jitter ?? workerOptions?.jitter,
      delays: workerBackoff.delays ?? workerOptions?.delays,
      fn: workerBackoff.fn ?? workerOptions?.fn,
      maxRetries: workerBackoff.maxRetries ?? workerOptions?.maxRetries
    };

    const queueOpts = {
      strategy: queueBackoff.strategy ?? this.strategy ?? "exponential",
      baseDelay: queueBackoff.baseDelay ?? this.baseDelay ?? 500,
      maxDelay: queueBackoff.maxDelay ?? this.maxDelay ?? 60000,
      jitter: queueBackoff.jitter ?? this.jitter ?? false,
      delays: queueBackoff.delays ?? this.delays ?? null,
      fn: queueBackoff.fn ?? this.fn ?? null,
      maxRetries: queueBackoff.maxRetries ?? this.maxRetries ?? 3
    };

    const strategy = jobOpts.strategy ?? workerOpts.strategy ?? queueOpts.strategy ?? "exponential";
    const baseDelay = jobOpts.baseDelay ?? workerOpts.baseDelay ?? queueOpts.baseDelay ?? 500;
    const maxDelay = jobOpts.maxDelay ?? workerOpts.maxDelay ?? queueOpts.maxDelay ?? 60000;
    const jitter = jobOpts.jitter ?? workerOpts.jitter ?? queueOpts.jitter ?? false;
    const delays = jobOpts.delays ?? workerOpts.delays ?? queueOpts.delays ?? null;
    const fn = jobOpts.fn ?? workerOpts.fn ?? queueOpts.fn ?? null;
    const maxRetries = jobOpts.maxRetries ?? workerOpts.maxRetries ?? queueOpts.maxRetries ?? 3;

    return {
      strategy,
      baseDelay,
      maxDelay,
      jitter,
      delays,
      fn,
      maxRetries
    };
  }

  /**
   * Computes the retry delay in milliseconds based on attempt, error, job, and backoff configuration.
   */
  async calculateDelay(attempt, error, job, workerOptions = {}) {
    const config = this.resolveBackoffConfig(job, workerOptions);
    const { strategy, baseDelay, maxDelay, jitter, delays, fn } = config;

    let delay;

    if (strategy === "custom") {
      if (typeof fn !== "function") {
        throw new Error("Custom backoff strategy requires a fn callback function");
      }
      delay = await fn(attempt, error, job);
    } else if (Array.isArray(delays) && delays.length > 0) {
      const idx = Math.min(Math.max(0, attempt - 1), delays.length - 1);
      const capped = Math.min(maxDelay, delays[idx]);
      if (jitter) {
        if (strategy === "fixed") {
          delay = Math.round(capped * (0.8 + Math.random() * 0.4));
        } else {
          const half = capped / 2;
          delay = Math.round(half + Math.random() * half);
        }
      } else {
        delay = capped;
      }
    } else if (strategy === "exponential") {
      const uncapped = baseDelay === 0 ? 0 : baseDelay * Math.pow(2, attempt);
      const capped = Math.min(maxDelay, uncapped);
      if (jitter) {
        const half = capped / 2;
        delay = Math.round(half + Math.random() * half);
      } else {
        delay = capped;
      }
    } else if (strategy === "fixed") {
      if (jitter) {
        delay = Math.round(baseDelay * (0.8 + Math.random() * 0.4));
      } else {
        delay = baseDelay;
      }
    } else {
      throw new Error(`Invalid backoff strategy: "${strategy}". Must be "exponential", "fixed", or "custom"`);
    }

    if (typeof delay !== "number" || !Number.isFinite(delay) || delay < 0) {
      throw new Error(`Invalid retry delay: ${delay}. Delay must be a finite non-negative number`);
    }

    return Math.round(delay) || 0;
  }

  /**
   * Handle job failure and decide whether to retry or send to DLQ.
   */
  async handleFailure(job, error, workerOptions = {}) {
    if (!(error instanceof RetryableError)) {
      await this.dlqManager.moveToDLQ(job, error);
      return;
    }

    const nextAttempt = (job.attempt || 0) + 1;
    const config = this.resolveBackoffConfig(job, workerOptions);

    if (nextAttempt > config.maxRetries) {
      await this.dlqManager.moveToDLQ(
        { ...job, attempt: nextAttempt },
        error
      );
      return;
    }

    let delay;
    try {
      delay = await this.calculateDelay(nextAttempt, error, job, workerOptions);
    } catch (delayError) {
      await this.dlqManager.moveToDLQ(
        { ...job, attempt: nextAttempt },
        delayError
      );
      return;
    }

    const now = Date.now();
    const retryJob = {
      ...job,
      attempt: nextAttempt,
      lastError: error.message,
      retriedAt: now
    };

    const delayedQueueKey = `${this.keyPrefix}:delayed`;
    const executeAt = now + delay;

    try {
      if (this.jobStateManager) {
        const jobKey = this.jobStateManager.jobKey(retryJob.id);
        const errorMsg = error?.message || (typeof error === "string" ? error : "Unknown error");
        const serializedData =
          retryJob.data !== undefined ? JobStateManager.safeStringify(retryJob.data) : "";
        const createdAt = String(retryJob.createdAt || now);

        await execLua(
          this.redis,
          "rqScheduleRetry",
          SCHEDULE_RETRY_SPEC,
          [delayedQueueKey, jobKey],
          [
            String(retryJob.id),
            executeAt,
            String(nextAttempt),
            String(now),
            errorMsg,
            serializedData,
            createdAt
          ]
        );
      } else {
        await this.redis.zadd(delayedQueueKey, executeAt, String(retryJob.id));
      }

      if (typeof this.onDelayedScheduled === "function") {
        this.onDelayedScheduled(executeAt);
      }

      if (typeof this.onRetrying === "function") {
        this.onRetrying(retryJob, error, nextAttempt, delay);
      }
    } catch (storageError) {
      try {
        await this.dlqManager.moveToDLQ(retryJob, storageError);
      } catch (dlqError) {
        const err = new Error(
          "Failed to persist retry and failed to move job to DLQ"
        );
        err.storageError = storageError;
        err.dlqError = dlqError;
        throw err;
      }
    }
  }

  /**
   * Moves due retries from the delayed ZSET to the main queue and returns both
   * the promoted count and the timestamp of the next remaining scheduled job (if any).
   */
  async promoteDueRetriesWithMeta() {
    const delayedQueueKey = `${this.keyPrefix}:delayed`;
    const mainQueueKey = `${this.keyPrefix}:main`;
    const priorityQueueKey = `${this.keyPrefix}:priority`;
    const seqKey = `${this.keyPrefix}:seq`;
    const groupsKey = `${this.keyPrefix}:groups`;
    const groupsSetKey = `${this.keyPrefix}:groups_set`;
    const groupsWaitingKey = `${this.keyPrefix}:groups_waiting`;
    const notifyKey = `${this.keyPrefix}:notify`;

    const result = await execLua(
      this.redis,
      "rqPromoteDueRetries",
      PROMOTE_DUE_RETRIES_SPEC,
      [delayedQueueKey, mainQueueKey, notifyKey],
      [Date.now(), PROMOTE_BATCH_SIZE]
    );

    let promotedIds = [];
    let nextExecuteAt = null;

    if (Array.isArray(result)) {
      promotedIds = Array.isArray(result[0]) ? result[0] : [];
      if (result[1] !== null && result[1] !== undefined && result[1] !== false) {
        const parsedScore = Number(result[1]);
        if (Number.isFinite(parsedScore)) {
          nextExecuteAt = parsedScore;
        }
      }
    }

    if (promotedIds.length > 0 && this.jobStateManager) {
      const jobKeys = promotedIds.map((id) => this.jobStateManager.jobKey(id));
      const grouped = await execLua(
        this.redis,
        "rqMarkWaitingBatch",
        MARK_WAITING_BATCH_SPEC,
        [mainQueueKey, priorityQueueKey, seqKey, ...jobKeys],
        promotedIds
      );

      if (Array.isArray(grouped) && grouped.length > 0) {
        for (const entry of grouped) {
          if (!Array.isArray(entry) || entry.length < 3) continue;
          const [id, groupId, priority] = entry;
          await execLua(
            this.redis,
            "rqRoutePromotedGroup",
            ROUTE_PROMOTED_GROUP_SPEC,
            [
              mainQueueKey,
              `${this.keyPrefix}:group:${groupId}`,
              groupsKey,
              groupsSetKey,
              groupsWaitingKey,
              seqKey,
              notifyKey
            ],
            [id, groupId, priority]
          );
        }
      }
    }

    return {
      promotedCount: promotedIds.length,
      nextExecuteAt
    };
  }

  /**
   * Move due retries from the delayed ZSET to the main queue.
   * Returns the number of promoted jobs.
   */
  async promoteDueRetries() {
    const { promotedCount } = await this.promoteDueRetriesWithMeta();
    return promotedCount;
  }
}

RetryManager.validateBackoffOptions = validateBackoffOptions;
RetryManager.extractBackoffOptions = extractBackoffOptions;

module.exports = RetryManager;
