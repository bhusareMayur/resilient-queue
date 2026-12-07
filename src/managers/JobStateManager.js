const { registerCommands, execLua } = require("../redis/LuaScripts");

/**
 * Validates and normalizes retention policy configuration.
 */
function normalizeRetentionPolicy(policy) {
  if (policy === undefined || policy === null) {
    return null;
  }
  if (typeof policy === "boolean") {
    return policy ? { count: 0 } : false;
  }
  if (typeof policy === "number") {
    if (!Number.isFinite(policy) || policy < 0) {
      throw new Error("Retention count must be a non-negative number");
    }
    return { count: Math.floor(policy) };
  }
  if (typeof policy === "object" && !Array.isArray(policy)) {
    const result = {};
    if (policy.age !== undefined && policy.age !== null) {
      if (typeof policy.age !== "number" || !Number.isFinite(policy.age) || policy.age < 0) {
        throw new Error("Retention age must be a non-negative number of seconds");
      }
      result.age = policy.age;
    }
    if (policy.count !== undefined && policy.count !== null) {
      if (typeof policy.count !== "number" || !Number.isFinite(policy.count) || policy.count < 0) {
        throw new Error("Retention count must be a non-negative number");
      }
      result.count = Math.floor(policy.count);
    }
    if (result.age === undefined && result.count === undefined) {
      throw new Error("Retention policy object must specify 'age' and/or 'count'");
    }
    return result;
  }
  throw new Error("Retention policy must be a boolean, number, or object with age and/or count");
}

function safeStringify(val) {
  if (val === undefined) return undefined;
  try {
    return JSON.stringify(val);
  } catch {
    return String(val);
  }
}

function safeParse(val) {
  if (val === undefined || val === null || val === "") return undefined;
  try {
    return JSON.parse(val);
  } catch {
    return val;
  }
}

function serializeHashFields(fields) {
  const result = {};
  for (const [k, v] of Object.entries(fields)) {
    if (v === undefined || v === null) continue;
    if (typeof v === "object") {
      result[k] = JSON.stringify(v);
    } else {
      result[k] = String(v);
    }
  }
  return result;
}

function sanitizeSerializableBackoff(backoff) {
  if (!backoff || typeof backoff !== "object" || Array.isArray(backoff)) {
    return undefined;
  }
  const { fn: _fn, ...rest } = backoff;
  return Object.keys(rest).length > 0 ? rest : undefined;
}

const UPDATE_PROGRESS_SPEC = {
  numberOfKeys: 1,
  lua: `
    if redis.call('EXISTS', KEYS[1]) == 1 then
      redis.call('HSET', KEYS[1], 'progress', ARGV[1])
      return 1
    else
      return 0
    end
  `
};

const ADD_JOB_LOG_SPEC = {
  numberOfKeys: 1,
  lua: `
    local maxEntries = tonumber(ARGV[2]) or 100
    if maxEntries < 1 then
      maxEntries = 100
    end
    redis.call('RPUSH', KEYS[1], ARGV[1])
    redis.call('LTRIM', KEYS[1], -maxEntries, -1)
    return redis.call('LLEN', KEYS[1])
  `
};

// Records job in retention ZSET and returns candidate IDs eligible for pruning.
// Actual pruning runs via PRUNE_JOBS_SPEC with every candidate jobKey declared in KEYS.
const APPLY_RETENTION_SPEC = {
  numberOfKeys: 4,
  lua: `
    local zsetKey = KEYS[1]
    local jobKey = KEYS[2]
    local logsKey = KEYS[3]
    local childrenResultsKey = KEYS[4]
    local jobId = ARGV[1]
    local now = tonumber(ARGV[2])
    local removeImmediately = ARGV[3] == '1'
    local maxAgeMs = tonumber(ARGV[4]) or 0
    local maxCount = tonumber(ARGV[5]) or -1

    if removeImmediately then
      redis.call('DEL', jobKey, logsKey, childrenResultsKey)
      redis.call('ZREM', zsetKey, jobId)
      return {}
    end

    redis.call('ZADD', zsetKey, now, jobId)

    local candidates = {}
    local seen = {}

    if maxAgeMs > 0 then
      local ttlSec = math.ceil(maxAgeMs / 1000)
      if ttlSec > 0 then
        redis.call('EXPIRE', jobKey, ttlSec)
        redis.call('EXPIRE', logsKey, ttlSec)
        redis.call('EXPIRE', childrenResultsKey, ttlSec)
      end
      local cutoff = now - maxAgeMs
      local expired = redis.call('ZRANGEBYSCORE', zsetKey, '-inf', cutoff)
      for _, id in ipairs(expired) do
        if not seen[id] then
          seen[id] = true
          table.insert(candidates, id)
        end
      end
    end

    if maxCount >= 0 then
      local total = redis.call('ZCARD', zsetKey)
      if total > maxCount then
        local excess = total - maxCount
        local oldIds = redis.call('ZRANGE', zsetKey, 0, excess - 1)
        for _, id in ipairs(oldIds) do
          if not seen[id] then
            seen[id] = true
            table.insert(candidates, id)
          end
        end
      end
    end

    return candidates
  `
};

const PRUNE_JOBS_SPEC = {
  lua: `
    local zsetKey = KEYS[1]
    local pruned = 0
    for i = 1, #ARGV do
      local id = ARGV[i]
      local baseIdx = 1 + ((i - 1) * 3)
      local oldJobKey = KEYS[baseIdx + 1]
      local oldLogsKey = KEYS[baseIdx + 2]
      local oldChildrenResultsKey = KEYS[baseIdx + 3]
      local st = redis.call('HGET', oldJobKey, 'state')
      if not st or st == 'completed' or st == 'failed' or st == 'cancelled' then
        redis.call('DEL', oldJobKey, oldLogsKey, oldChildrenResultsKey)
        pruned = pruned + 1
      end
      redis.call('ZREM', zsetKey, id)
    end
    return pruned
  `
};

const LUA_COMMANDS = {
  rqUpdateProgress: UPDATE_PROGRESS_SPEC,
  rqAddJobLog: ADD_JOB_LOG_SPEC,
  rqApplyRetention: APPLY_RETENTION_SPEC,
  rqPruneJobs: PRUNE_JOBS_SPEC
};

const PRUNE_BATCH_SIZE = 500;

/**
 * Manages persistent job state hashes and retention policies in Redis.
 */
class JobStateManager {
  constructor(redisClient, keyPrefix = "rq", options = {}) {
    if (!redisClient) {
      throw new Error("Redis client is required for JobStateManager");
    }

    this.redis = redisClient;
    this.keyPrefix = keyPrefix || "rq";
    this.completedKey = `${this.keyPrefix}:completed`;
    this.failedKey = `${this.keyPrefix}:failed`;

    this.defaultRemoveOnComplete = normalizeRetentionPolicy(options.removeOnComplete);
    this.defaultRemoveOnFail = normalizeRetentionPolicy(options.removeOnFail);
    this.maxLogEntries =
      typeof options.maxLogEntries === "number" &&
      Number.isInteger(options.maxLogEntries) &&
      options.maxLogEntries > 0
        ? options.maxLogEntries
        : 100;

    registerCommands(this.redis, LUA_COMMANDS);
  }

  jobKey(jobId) {
    return `${this.keyPrefix}:job:${jobId}`;
  }

  jobLogsKey(jobId) {
    return `${this.keyPrefix}:job:${jobId}:logs`;
  }

  jobChildrenResultsKey(jobId) {
    return `${this.keyPrefix}:job:${jobId}:children_results`;
  }

  resolveRetentionPolicy(state, itemPolicy) {
    if (itemPolicy !== undefined && itemPolicy !== null) {
      return normalizeRetentionPolicy(itemPolicy);
    }
    if (state === "completed") {
      return this.defaultRemoveOnComplete;
    }
    if (state === "failed") {
      return this.defaultRemoveOnFail;
    }
    return null;
  }

  /**
   * Builds a flat serialized Redis hash object for a job descriptor.
   */
  buildJobHash(job, state = "waiting", options = {}) {
    const opts = options || {};
    const fields = {
      id: job.id,
      state,
      data: job.data !== undefined ? safeStringify(job.data) : undefined,
      progress: job.progress ?? 0,
      attempt: job.attempt ?? 0,
      stalledCount: job.stalledCount ?? 0,
      createdAt: job.createdAt || Date.now(),
      delay: job.delay,
      runAt: job.runAt,
      idempotencyKey: job.idempotencyKey,
      ttlSeconds: job.ttlSeconds,
      jobTimeout: job.jobTimeout,
      maxRetries: job.maxRetries,
      baseDelay: job.baseDelay,
      maxDelay: job.maxDelay,
      strategy: job.strategy,
      jitter: job.jitter,
      backoff: sanitizeSerializableBackoff(job.backoff),
      priority: job.priority,
      group: job.group,
      dependsOn: Array.isArray(job.dependsOn) && job.dependsOn.length > 0 ? job.dependsOn : undefined,
      parentId: job.parentId,
      unlockOnComplete: job.unlockOnComplete ? "1" : undefined,
      failParentOnFailure: job.failParentOnFailure ? "1" : undefined,
      repeatKey: job.repeatKey,
      repeatEpoch: job.repeatEpoch
    };

    const removeOnComplete =
      job.removeOnComplete !== undefined
        ? job.removeOnComplete
        : opts.removeOnComplete !== undefined
        ? normalizeRetentionPolicy(opts.removeOnComplete)
        : this.defaultRemoveOnComplete;

    if (removeOnComplete !== null && removeOnComplete !== undefined) {
      fields.removeOnComplete = removeOnComplete;
    }

    const removeOnFail =
      job.removeOnFail !== undefined
        ? job.removeOnFail
        : opts.removeOnFail !== undefined
        ? normalizeRetentionPolicy(opts.removeOnFail)
        : this.defaultRemoveOnFail;

    if (removeOnFail !== null && removeOnFail !== undefined) {
      fields.removeOnFail = removeOnFail;
    }

    return serializeHashFields(fields);
  }

  /**
   * Returns alternating [field, value, ...] array for atomic HSET inside Lua.
   */
  buildFlatJobArgs(job, state = "waiting", options = {}) {
    const serialized = this.buildJobHash(job, state, options);
    const args = [];
    for (const [k, v] of Object.entries(serialized)) {
      args.push(k, v);
    }
    return args;
  }

  /**
   * Deserializes a raw Redis HGETALL response into a job object.
   */
  deserializeJobHash(raw, context = {}) {
    if (!raw || Object.keys(raw).length === 0 || !raw.id) {
      return null;
    }

    const parsedData = raw.data !== undefined ? safeParse(raw.data) : undefined;
    const parsedResult = raw.result !== undefined && raw.result !== "" ? safeParse(raw.result) : undefined;
    const isCompleted = raw.state === "completed";

    const job = {
      id: raw.id,
      data: parsedData,
      state: raw.state || "waiting",
      progress:
        raw.progress !== undefined && Number.isFinite(Number(raw.progress))
          ? Number(raw.progress)
          : 0,
      attempt:
        raw.attempt !== undefined && Number.isFinite(Number(raw.attempt))
          ? Number(raw.attempt)
          : 0,
      stalledCount:
        raw.stalledCount !== undefined && Number.isFinite(Number(raw.stalledCount))
          ? Number(raw.stalledCount)
          : 0,
      createdAt: raw.createdAt ? Number(raw.createdAt) : undefined,
      startedAt: raw.startedAt ? Number(raw.startedAt) : undefined,
      completedAt: raw.completedAt ? Number(raw.completedAt) : undefined,
      failedAt: !isCompleted && raw.failedAt ? Number(raw.failedAt) : undefined,
      retriedAt: raw.retriedAt ? Number(raw.retriedAt) : undefined,
      lastStalledAt: raw.lastStalledAt ? Number(raw.lastStalledAt) : undefined,
      executeAt: raw.executeAt ? Number(raw.executeAt) : undefined,
      result: parsedResult,
      returnValue: parsedResult,
      failureReason: !isCompleted ? (raw.failureReason || undefined) : undefined,
      lastError: !isCompleted ? (raw.lastError || raw.failureReason || undefined) : undefined,
      delay: raw.delay !== undefined && raw.delay !== "" ? Number(raw.delay) : undefined,
      runAt: raw.runAt ? Number(raw.runAt) : undefined,
      jobTimeout: raw.jobTimeout ? Number(raw.jobTimeout) : undefined,
      idempotencyKey: raw.idempotencyKey || null,
      ttlSeconds:
        raw.ttlSeconds !== undefined && raw.ttlSeconds !== "" ? Number(raw.ttlSeconds) : null
    };

    if (raw.maxRetries !== undefined && raw.maxRetries !== "") {
      job.maxRetries = Number(raw.maxRetries);
    }
    if (raw.baseDelay !== undefined && raw.baseDelay !== "") {
      job.baseDelay = Number(raw.baseDelay);
    }
    if (raw.maxDelay !== undefined && raw.maxDelay !== "") {
      job.maxDelay = Number(raw.maxDelay);
    }
    if (raw.strategy) {
      job.strategy = raw.strategy;
    }
    if (raw.jitter !== undefined && raw.jitter !== "") {
      job.jitter = raw.jitter === "true";
    }
    if (raw.backoff) {
      const parsedBackoff = safeParse(raw.backoff);
      if (parsedBackoff && typeof parsedBackoff === "object") {
        job.backoff = parsedBackoff;
      }
    }
    if (raw.removeOnComplete) {
      job.removeOnComplete = safeParse(raw.removeOnComplete);
    }
    if (raw.removeOnFail) {
      job.removeOnFail = safeParse(raw.removeOnFail);
    }
    if (raw.priority !== undefined && raw.priority !== "") {
      job.priority = Number(raw.priority);
    }
    if (raw.group) {
      job.group = raw.group;
    }
    if (raw.dependsOn) {
      const parsedDeps = safeParse(raw.dependsOn);
      if (Array.isArray(parsedDeps)) {
        job.dependsOn = parsedDeps;
      }
    }
    if (raw.parentId) {
      job.parentId = raw.parentId;
    }
    if (raw.unlockOnComplete === "1" || raw.unlockOnComplete === "true") {
      job.unlockOnComplete = true;
    }
    if (raw.failParentOnFailure === "1" || raw.failParentOnFailure === "true") {
      job.failParentOnFailure = true;
    }
    if (raw.repeatKey) {
      job.repeatKey = raw.repeatKey;
    }
    if (raw.repeatEpoch !== undefined && raw.repeatEpoch !== "") {
      job.repeatEpoch = Number(raw.repeatEpoch);
    }
    if (raw.cancelledAt) {
      job.cancelledAt = Number(raw.cancelledAt);
    }
    if (raw.cancellationReason) {
      job.cancellationReason = raw.cancellationReason;
    }
    if (raw.cancelRequested === "1" || raw.state === "cancelled") {
      job.isCancelled = true;
    }
    if (Array.isArray(context.logs)) {
      job.logs = context.logs;
    }

    job.updateProgress = async (progress) => {
      try {
        await this.updateProgress(job.id, progress);
        job.progress = progress;
        if (typeof context.onUpdateProgress === "function") {
          context.onUpdateProgress(job, progress);
        }
      } catch (err) {
        if (typeof context.onError === "function") {
          context.onError(err);
        }
        throw err;
      }
    };

    job.log = async (message) => {
      try {
        const msgStr =
          typeof message === "string" ? message : safeStringify(message) || String(message);
        await this.addJobLog(job.id, msgStr);
        if (!Array.isArray(job.logs)) {
          job.logs = [];
        }
        job.logs.push(msgStr);
        if (job.logs.length > this.maxLogEntries) {
          job.logs = job.logs.slice(-this.maxLogEntries);
        }
        if (typeof context.onLog === "function") {
          context.onLog(job, msgStr);
        }
      } catch (err) {
        if (typeof context.onError === "function") {
          context.onError(err);
        }
        throw err;
      }
    };

    job.getChildrenValues = async () => {
      return await this.getChildrenValues(job.id);
    };

    return job;
  }

  /**
   * Persists initial job metadata into Redis hash.
   */
  async saveJob(job, state = "waiting", options = {}) {
    if (!job || !job.id) return;
    const serialized = this.buildJobHash(job, state, options);
    await this.redis.hset(this.jobKey(job.id), serialized);
  }

  /**
   * Appends initial job metadata persistence to an ioredis pipeline.
   */
  appendSaveJob(pipeline, job, state = "waiting", options = {}) {
    if (!job || !job.id) return;
    const serialized = this.buildJobHash(job, state, options);
    pipeline.hset(this.jobKey(job.id), serialized);
  }

  /**
   * Transitions job state to 'active' and records startedAt timestamp.
   */
  async transitionToActive(jobId, attempt = 0) {
    if (!jobId) return;
    const jobKey = this.jobKey(jobId);
    const now = Date.now();
    const pipeline = this.redis.pipeline();
    pipeline.hset(jobKey, {
      state: "active",
      startedAt: String(now),
      attempt: String(attempt)
    });
    pipeline.persist(jobKey);
    await pipeline.exec();
  }

  /**
   * Transitions job state to 'completed', records result and timestamps, and applies retention policy.
   */
  async transitionToCompleted(jobId, result, retentionOptions) {
    if (!jobId) return;
    const jobKey = this.jobKey(jobId);
    const now = Date.now();
    const serializedResult = result !== undefined ? safeStringify(result) : "";

    const pipeline = this.redis.pipeline();
    pipeline.hset(jobKey, {
      state: "completed",
      completedAt: String(now),
      result: serializedResult,
      returnValue: serializedResult
    });
    pipeline.hdel(jobKey, "failedAt", "failureReason", "lastError");
    await pipeline.exec();

    await this.applyRetention(jobId, "completed", retentionOptions, now);
  }

  /**
   * Transitions job state to 'delayed' (during retry scheduling), records error and attempt.
   */
  async transitionToDelayed(jobId, attempt, error, executeAt) {
    if (!jobId) return;
    const jobKey = this.jobKey(jobId);
    const now = Date.now();
    const errorMsg = error?.message || (typeof error === "string" ? error : "Unknown error");
    const fields = {
      state: "delayed",
      attempt: String(attempt),
      retriedAt: String(now),
      failedAt: String(now),
      lastError: errorMsg,
      failureReason: errorMsg
    };
    if (executeAt) {
      fields.executeAt = String(executeAt);
    }
    await this.redis.hset(jobKey, fields);
  }

  /**
   * Transitions job state to 'failed', records failure reason and timestamps, and applies retention policy.
   */
  async transitionToFailed(jobId, reason, retentionOptions) {
    if (!jobId) return;
    const jobKey = this.jobKey(jobId);
    const now = Date.now();
    const reasonMsg = reason?.message || (typeof reason === "string" ? reason : "Unknown error");

    await this.redis.hset(jobKey, {
      state: "failed",
      failedAt: String(now),
      failureReason: reasonMsg,
      lastError: reasonMsg
    });

    await this.applyRetention(jobId, "failed", retentionOptions, now);
  }

  /**
   * Transitions job state back to 'waiting' (e.g. on retry promotion, DLQ retry, or stalled recovery).
   */
  async transitionToWaiting(jobId, resetMeta = {}) {
    if (!jobId) return;
    const jobKey = this.jobKey(jobId);
    const { clearError, ...otherFields } = resetMeta;
    const fields = {
      state: "waiting",
      ...otherFields
    };
    const pipeline = this.redis.pipeline();
    pipeline.hset(jobKey, serializeHashFields(fields));
    if (clearError) {
      pipeline.hdel(jobKey, "failureReason", "lastError", "failedAt");
    }
    await pipeline.exec();
  }

  /**
   * Transitions job state to 'cancelled' and records cancelledAt timestamp.
   */
  async transitionToCancelled(jobId, reason) {
    if (!jobId) return;
    const jobKey = this.jobKey(jobId);
    const now = Date.now();
    const fields = {
      state: "cancelled",
      cancelledAt: String(now)
    };
    if (reason !== undefined && reason !== null && String(reason).length > 0) {
      fields.cancellationReason = String(reason);
    }
    await this.redis.hset(jobKey, fields);
  }

  /**
   * Appends a log entry to the bounded job logs Redis list (RPUSH + LTRIM).
   */
  async addJobLog(jobId, message, maxEntries = this.maxLogEntries) {
    if (!jobId || (typeof jobId !== "string" && typeof jobId !== "number")) {
      throw new Error("jobId is required for addJobLog");
    }
    const msgStr =
      typeof message === "string" ? message : safeStringify(message) || String(message);
    const logsKey = this.jobLogsKey(String(jobId));
    return await execLua(
      this.redis,
      "rqAddJobLog",
      ADD_JOB_LOG_SPEC,
      [logsKey],
      [msgStr, String(maxEntries)]
    );
  }

  /**
   * Retrieves bounded log entries for a job from Redis.
   */
  async getJobLogs(jobId, options = {}) {
    if (!jobId || (typeof jobId !== "string" && typeof jobId !== "number")) {
      return [];
    }
    const { start = 0, end = -1 } = options || {};
    const logs = await this.redis.lrange(this.jobLogsKey(String(jobId)), start, end);
    return Array.isArray(logs) ? logs : [];
  }

  /**
   * Retrieves completed child results map for a parent flow job.
   */
  async getChildrenValues(jobId) {
    if (!jobId || (typeof jobId !== "string" && typeof jobId !== "number")) {
      return {};
    }
    const raw = await this.redis.hgetall(this.jobChildrenResultsKey(String(jobId)));
    const values = {};
    if (raw && typeof raw === "object") {
      for (const [childId, serialized] of Object.entries(raw)) {
        values[childId] = safeParse(serialized);
      }
    }
    return values;
  }

  /**
   * Updates progress (0–100) for a job in Redis.
   */
  async updateProgress(jobId, progress) {
    if (!jobId || (typeof jobId !== "string" && typeof jobId !== "number")) {
      throw new Error("jobId is required for updateProgress");
    }

    if (
      progress === undefined ||
      progress === null ||
      typeof progress !== "number" ||
      !Number.isFinite(progress) ||
      progress < 0 ||
      progress > 100
    ) {
      throw new Error("Progress must be a number between 0 and 100");
    }

    const jobKey = this.jobKey(String(jobId));
    const result = await execLua(
      this.redis,
      "rqUpdateProgress",
      UPDATE_PROGRESS_SPEC,
      [jobKey],
      [String(progress)]
    );

    if (result === 0) {
      throw new Error(`Job ${jobId} not found`);
    }
  }

  /**
   * Evaluates and applies retention policy (immediate deletion, age-based expiration, count trimming).
   */
  async applyRetention(jobId, state, retentionOptions, now = Date.now()) {
    let effectivePolicy = null;
    if (retentionOptions !== undefined && retentionOptions !== null) {
      effectivePolicy = normalizeRetentionPolicy(retentionOptions);
    } else {
      try {
        const fieldName = state === "completed" ? "removeOnComplete" : "removeOnFail";
        const stored = await this.redis.hget(this.jobKey(jobId), fieldName);
        if (stored !== null && stored !== undefined && stored !== "") {
          effectivePolicy = normalizeRetentionPolicy(safeParse(stored));
        }
      } catch {
        // Fall back to queue defaults
      }
      if (effectivePolicy === null) {
        effectivePolicy = state === "completed" ? this.defaultRemoveOnComplete : this.defaultRemoveOnFail;
      }
    }

    if (!effectivePolicy || effectivePolicy === false) {
      return;
    }

    const isCompleted = state === "completed";
    const zsetKey = isCompleted ? this.completedKey : this.failedKey;
    const jobKey = this.jobKey(jobId);
    const logsKey = this.jobLogsKey(jobId);
    const childrenResultsKey = this.jobChildrenResultsKey(jobId);

    const removeImmediately = effectivePolicy.count === 0 ? "1" : "0";
    const maxAgeMs = effectivePolicy.age && effectivePolicy.age > 0 ? effectivePolicy.age * 1000 : 0;
    const maxCount = effectivePolicy.count !== undefined ? effectivePolicy.count : -1;

    const candidates = await execLua(
      this.redis,
      "rqApplyRetention",
      APPLY_RETENTION_SPEC,
      [zsetKey, jobKey, logsKey, childrenResultsKey],
      [jobId, now, removeImmediately, maxAgeMs, maxCount]
    );

    if (Array.isArray(candidates) && candidates.length > 0) {
      for (let i = 0; i < candidates.length; i += PRUNE_BATCH_SIZE) {
        const chunk = candidates.slice(i, i + PRUNE_BATCH_SIZE);
        const keys = [
          zsetKey,
          ...chunk.flatMap((id) => [
            this.jobKey(id),
            this.jobLogsKey(id),
            this.jobChildrenResultsKey(id)
          ])
        ];
        await execLua(this.redis, "rqPruneJobs", PRUNE_JOBS_SPEC, keys, chunk);
      }
    }
  }

  /**
   * Removes job hash, logs, children results, and removes job ID from completed/failed sorted sets.
   */
  async cleanupJob(jobId, state) {
    if (!jobId) return;
    const jobKey = this.jobKey(jobId);
    const pipeline = this.redis.pipeline();
    pipeline.del(jobKey, this.jobLogsKey(jobId), this.jobChildrenResultsKey(jobId));
    if (state === "completed" || !state) {
      pipeline.zrem(this.completedKey, jobId);
    }
    if (state === "failed" || !state) {
      pipeline.zrem(this.failedKey, jobId);
    }
    await pipeline.exec();
  }

  /**
   * Retrieves persisted job details from Redis by ID.
   * Returns null if missing or expired.
   */
  async getJob(jobId, context = {}) {
    if (!jobId || (typeof jobId !== "string" && typeof jobId !== "number")) {
      return null;
    }
    const idStr = String(jobId);
    const jobKey = this.jobKey(idStr);
    const logsKey = this.jobLogsKey(idStr);

    const pipeline = this.redis.pipeline();
    pipeline.hgetall(jobKey);
    pipeline.lrange(logsKey, 0, -1);
    const results = await pipeline.exec();
    if (!results) {
      return null;
    }

    const [hashErr, raw] = results[0] || [];
    const [logsErr, rawLogs] = results[1] || [];
    if (hashErr) {
      throw hashErr;
    }

    if (!raw || Object.keys(raw).length === 0 || !raw.id) {
      return null;
    }

    // Check expiration based on retention policy
    const now = Date.now();
    if (raw.state === "completed" && raw.completedAt) {
      const storedPolicy = raw.removeOnComplete ? safeParse(raw.removeOnComplete) : undefined;
      const policy = this.resolveRetentionPolicy("completed", storedPolicy);
      if (policy && policy.age && policy.age > 0) {
        if (now - Number(raw.completedAt) > policy.age * 1000) {
          await this.cleanupJob(idStr, "completed");
          return null;
        }
      }
    } else if (raw.state === "failed" && raw.failedAt) {
      const storedPolicy = raw.removeOnFail ? safeParse(raw.removeOnFail) : undefined;
      const policy = this.resolveRetentionPolicy("failed", storedPolicy);
      if (policy && policy.age && policy.age > 0) {
        if (now - Number(raw.failedAt) > policy.age * 1000) {
          await this.cleanupJob(idStr, "failed");
          return null;
        }
      }
    }

    const logs = !logsErr && Array.isArray(rawLogs) ? rawLogs : [];
    return this.deserializeJobHash(raw, { ...context, logs });
  }
}

JobStateManager.normalizeRetentionPolicy = normalizeRetentionPolicy;
JobStateManager.serializeHashFields = serializeHashFields;
JobStateManager.safeParse = safeParse;
JobStateManager.safeStringify = safeStringify;

module.exports = JobStateManager;
