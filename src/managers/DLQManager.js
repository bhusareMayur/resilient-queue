const { registerCommands, execLua } = require("../redis/LuaScripts");
const JobStateManager = require("./JobStateManager");

const RETRY_SINGLE_SPEC = {
  numberOfKeys: 6,
  lua: `
    local destTypeTable = redis.call('TYPE', KEYS[2])
    local destinationType = type(destTypeTable) == 'table' and destTypeTable.ok or destTypeTable
    if destinationType ~= 'none' and destinationType ~= 'list' then
      return redis.error_reply('Main queue key must be a Redis list')
    end

    local dlqKey = KEYS[1]
    local mainKey = KEYS[2]
    local metaKey = KEYS[3]
    local jobKey = KEYS[4]
    local failedKey = KEYS[5]
    local notifyKey = KEYS[6]
    local targetId = ARGV[1]

    if not targetId or targetId == '' then
      return 0
    end

    local removed = redis.call('LREM', dlqKey, 1, targetId)
    if removed > 0 then
      redis.call('RPUSH', mainKey, targetId)
      if notifyKey and notifyKey ~= '' and redis.call('LLEN', notifyKey) == 0 then
        redis.call('RPUSH', notifyKey, '1')
      end
      redis.call('HDEL', metaKey, targetId)
      redis.call('ZREM', failedKey, targetId)
      if redis.call('EXISTS', jobKey) == 1 then
        redis.call('HSET', jobKey, 'state', 'waiting', 'attempt', '0', 'stalledCount', '0', 'progress', '0')
        redis.call('HDEL', jobKey, 'failedAt', 'failureReason', 'lastError', 'retriedAt', 'lastStalledAt', 'lockToken')
        redis.call('PERSIST', jobKey)
      end
      return 1
    end

    return 0
  `
};

const RETRY_BATCH_SPEC = {
  lua: `
    local destTypeTable = redis.call('TYPE', KEYS[2])
    local destinationType = type(destTypeTable) == 'table' and destTypeTable.ok or destTypeTable
    if destinationType ~= 'none' and destinationType ~= 'list' then
      return redis.error_reply('Main queue key must be a Redis list')
    end

    local dlqKey = KEYS[1]
    local mainKey = KEYS[2]
    local metaKey = KEYS[3]
    local failedKey = KEYS[4]
    local notifyKey = KEYS[5]
    local count = 0

    for i = 1, #ARGV do
      local targetId = ARGV[i]
      local removed = redis.call('LREM', dlqKey, 1, targetId)
      if removed > 0 then
        redis.call('RPUSH', mainKey, targetId)
        redis.call('HDEL', metaKey, targetId)
        redis.call('ZREM', failedKey, targetId)
        local jobKey = KEYS[5 + i]
        if redis.call('EXISTS', jobKey) == 1 then
          redis.call('HSET', jobKey, 'state', 'waiting', 'attempt', '0', 'stalledCount', '0', 'progress', '0')
          redis.call('HDEL', jobKey, 'failedAt', 'failureReason', 'lastError', 'retriedAt', 'lastStalledAt', 'lockToken')
          redis.call('PERSIST', jobKey)
        end
        count = count + 1
      end
    end

    if count > 0 and notifyKey and notifyKey ~= '' and redis.call('LLEN', notifyKey) == 0 then
      redis.call('RPUSH', notifyKey, '1')
    end

    return count
  `
};

const REMOVE_JOB_SPEC = {
  numberOfKeys: 6,
  lua: `
    local dlqKey = KEYS[1]
    local metaKey = KEYS[2]
    local jobKey = KEYS[3]
    local failedKey = KEYS[4]
    local logsKey = KEYS[5]
    local childrenResultsKey = KEYS[6]
    local targetId = ARGV[1]

    if not targetId or targetId == '' then
      return 0
    end

    local removed = redis.call('LREM', dlqKey, 1, targetId)
    if removed > 0 then
      redis.call('HDEL', metaKey, targetId)
      redis.call('DEL', jobKey, logsKey, childrenResultsKey)
      redis.call('ZREM', failedKey, targetId)
      return 1
    end

    return 0
  `
};

const PURGE_BATCH_SPEC = {
  lua: `
    local dlqKey = KEYS[1]
    local metaKey = KEYS[2]
    local failedKey = KEYS[3]
    local validCount = tonumber(ARGV[1]) or 0
    local purged = 0

    for i = 1, validCount do
      local id = ARGV[1 + i]
      local removed = redis.call('LREM', dlqKey, 0, id)
      purged = purged + removed
      redis.call('HDEL', metaKey, id)
      redis.call('ZREM', failedKey, id)
      local baseIdx = 3 + ((i - 1) * 3)
      redis.call('DEL', KEYS[baseIdx + 1], KEYS[baseIdx + 2], KEYS[baseIdx + 3])
    end

    for j = validCount + 2, #ARGV do
      local removed = redis.call('LREM', dlqKey, 0, ARGV[j])
      purged = purged + removed
    end

    return purged
  `
};

const LUA_COMMANDS = {
  rqRetrySingleDLQ: RETRY_SINGLE_SPEC,
  rqRetryBatchDLQ: RETRY_BATCH_SPEC,
  rqRemoveDLQ: REMOVE_JOB_SPEC,
  rqPurgeBatchDLQ: PURGE_BATCH_SPEC
};

const BATCH_SIZE = 500;

function isCorruptedJsonEntry(raw) {
  if (typeof raw !== "string") return false;
  const trimmed = raw.trimStart();
  if (!trimmed.startsWith("{") && !trimmed.startsWith("[")) {
    return false;
  }
  try {
    const parsed = JSON.parse(raw);
    return !parsed || typeof parsed !== "object" || Array.isArray(parsed);
  } catch {
    return true;
  }
}

/**
 * Handles Dead Letter Queue (DLQ) operations using ID-referenced Redis lists.
 */
class DLQManager {
  constructor(redisClient, keyPrefix = "rq", options = {}) {
    if (!redisClient) {
      throw new Error("Redis client is required for DLQManager");
    }

    let prefix = keyPrefix;
    let opts = options;
    if (typeof keyPrefix === "object" && keyPrefix !== null) {
      opts = keyPrefix;
      prefix = opts.keyPrefix || "rq";
    }

    this.redis = redisClient;
    this.keyPrefix = prefix;
    this.onDLQ = opts?.onDLQ || null;
    this.jobStateManager = opts?.jobStateManager || null;
    this.dlqKey = `${this.keyPrefix}:dlq`;
    this.mainQueueKey = `${this.keyPrefix}:main`;
    this.notifyKey = `${this.keyPrefix}:notify`;
    this.stalledMetaKey = `${this.keyPrefix}:stalled_meta`;
    this.failedKey = `${this.keyPrefix}:failed`;

    registerCommands(this.redis, LUA_COMMANDS);
  }

  _jobKey(jobId) {
    return this.jobStateManager
      ? this.jobStateManager.jobKey(jobId)
      : `${this.keyPrefix}:job:${jobId}`;
  }

  _logsKey(jobId) {
    return this.jobStateManager
      ? this.jobStateManager.jobLogsKey(jobId)
      : `${this.keyPrefix}:job:${jobId}:logs`;
  }

  _childrenResultsKey(jobId) {
    return this.jobStateManager
      ? this.jobStateManager.jobChildrenResultsKey(jobId)
      : `${this.keyPrefix}:job:${jobId}:children_results`;
  }

  /**
   * Moves a failed job to DLQ (stores job ID in DLQ list and updates job hash state).
   */
  async moveToDLQ(job, reason) {
    const failureReason =
      reason?.message || (typeof reason === "string" ? reason : "Unknown error");
    const failedJob = {
      ...job,
      state: "failed",
      failedAt: Date.now(),
      failureReason
    };

    const jobId = job && job.id ? String(job.id) : null;
    if (jobId) {
      await this.redis.rpush(this.dlqKey, jobId);

      if (this.jobStateManager) {
        const key = this._jobKey(jobId);
        const exists = await this.redis.exists(key);
        if (exists === 0) {
          await this.jobStateManager.saveJob(failedJob, "failed");
        }
        const retention = job.removeOnFail ?? job._retentionOptions?.removeOnFail;
        await this.jobStateManager.transitionToFailed(jobId, reason, retention);
      }
    } else {
      await this.redis.rpush(this.dlqKey, JSON.stringify(failedJob));
    }

    if (typeof this.onDLQ === "function") {
      this.onDLQ(failedJob, reason);
    }
  }

  /**
   * Returns exact count of DLQ jobs.
   */
  async getDLQCount() {
    const count = await this.redis.llen(this.dlqKey);
    return Number(count);
  }

  /**
   * Retrieves paginated DLQ jobs, hydrating each job from its Redis hash.
   */
  async getDLQ(options = {}) {
    const { start = 0, limit = 50, order = "asc" } = options || {};

    if (typeof start !== "number" || !Number.isInteger(start) || start < 0) {
      throw new Error("start must be a non-negative integer");
    }

    if (typeof limit !== "number" || !Number.isInteger(limit) || limit < 0) {
      throw new Error("limit must be a non-negative integer");
    }

    const normalizedOrder = typeof order === "string" ? order.toLowerCase() : "asc";
    if (normalizedOrder !== "asc" && normalizedOrder !== "desc") {
      throw new Error('order must be "asc" or "desc"');
    }

    const total = await this.redis.llen(this.dlqKey);
    const totalCount = Number(total);

    if (totalCount === 0 || start >= totalCount || limit === 0) {
      return { total: totalCount, jobs: [] };
    }

    let rawEntries = [];
    if (normalizedOrder === "desc") {
      const rangeEnd = totalCount - 1 - start;
      const rangeStart = Math.max(0, totalCount - start - limit);
      rawEntries = await this.redis.lrange(this.dlqKey, rangeStart, rangeEnd);
      rawEntries.reverse();
    } else {
      const rangeStart = start;
      const rangeEnd = start + limit - 1;
      rawEntries = await this.redis.lrange(this.dlqKey, rangeStart, rangeEnd);
    }

    const parsedSlots = [];
    const idsToHydrate = [];

    for (const raw of rawEntries) {
      const trimmed = typeof raw === "string" ? raw.trimStart() : "";
      if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
        try {
          const parsed = JSON.parse(raw);
          if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
            parsedSlots.push({ kind: "json", job: parsed });
          } else {
            parsedSlots.push({
              kind: "corrupted",
              job: { id: null, raw, corrupted: true, error: "Invalid JSON payload" }
            });
          }
        } catch (err) {
          parsedSlots.push({
            kind: "corrupted",
            job: { id: null, raw, corrupted: true, error: err.message || "Invalid JSON" }
          });
        }
      } else {
        const id = String(raw);
        parsedSlots.push({ kind: "id", id });
        idsToHydrate.push(id);
      }
    }

    const hashMap = new Map();
    const metaMap = new Map();

    if (idsToHydrate.length > 0) {
      const pipeline = this.redis.pipeline();
      for (const id of idsToHydrate) {
        pipeline.hgetall(this._jobKey(id));
        pipeline.hget(this.stalledMetaKey, id);
      }
      const results = await pipeline.exec();
      const hydrator =
        this.jobStateManager || new JobStateManager(this.redis, this.keyPrefix);

      for (let i = 0; i < idsToHydrate.length; i++) {
        const id = idsToHydrate[i];
        const [hashErr, rawHash] = results[i * 2] || [];
        const [metaErr, rawMeta] = results[i * 2 + 1] || [];

        if (!hashErr && rawHash && typeof rawHash === "object" && Object.keys(rawHash).length > 0 && rawHash.id) {
          hashMap.set(id, hydrator.deserializeJobHash(rawHash));
        }

        if (!metaErr && rawMeta) {
          try {
            metaMap.set(id, JSON.parse(rawMeta));
          } catch {
            // ignore malformed metadata
          }
        }
      }
    }

    // Also fetch stalled_meta for any legacy JSON entries missing failure fields
    const legacyMetaIds = parsedSlots
      .filter(
        (s) =>
          s.kind === "json" &&
          s.job.id &&
          (s.job.failedAt === undefined || s.job.failureReason === undefined)
      )
      .map((s) => String(s.job.id));

    if (legacyMetaIds.length > 0) {
      const pipeline = this.redis.pipeline();
      for (const id of legacyMetaIds) {
        pipeline.hget(this.stalledMetaKey, id);
      }
      const metaResults = await pipeline.exec();
      legacyMetaIds.forEach((id, idx) => {
        const [err, res] = metaResults[idx] || [];
        if (!err && res) {
          try {
            metaMap.set(id, JSON.parse(res));
          } catch {
            // ignore malformed metadata
          }
        }
      });
    }

    const jobs = [];
    for (const slot of parsedSlots) {
      if (slot.kind === "corrupted") {
        jobs.push(slot.job);
        continue;
      }

      const job =
        slot.kind === "id"
          ? hashMap.get(slot.id) || { id: slot.id }
          : slot.job;

      const meta = job && job.id ? metaMap.get(String(job.id)) : null;
      if (meta) {
        if (job.failedAt === undefined && meta.failedAt !== undefined) {
          job.failedAt = meta.failedAt;
        }
        if (job.failureReason === undefined && meta.failureReason !== undefined) {
          job.failureReason = meta.failureReason;
        }
        if (meta.stalledCount !== undefined) {
          job.stalledCount = meta.stalledCount;
        }
        if (meta.lastStalledAt !== undefined) {
          job.lastStalledAt = meta.lastStalledAt;
        }
        if (meta.attempt !== undefined && job.attempt === undefined) {
          job.attempt = meta.attempt;
        }
      }

      jobs.push(job);
    }

    return { total: totalCount, jobs };
  }

  /**
   * Atomically retries a specific DLQ job by moving its ID back to the main queue
   * and resetting its hash state and failure metadata.
   */
  async retryDLQJob(jobId) {
    if (!jobId || (typeof jobId !== "string" && typeof jobId !== "number")) {
      return false;
    }

    const targetId = String(jobId);
    const result = await execLua(
      this.redis,
      "rqRetrySingleDLQ",
      RETRY_SINGLE_SPEC,
      [
        this.dlqKey,
        this.mainQueueKey,
        this.stalledMetaKey,
        this._jobKey(targetId),
        this.failedKey,
        this.notifyKey
      ],
      [targetId]
    );

    return result === 1;
  }

  /**
   * Atomically retries DLQ jobs in batches by moving their IDs back to the main queue.
   */
  async retryAllDLQ(options = {}) {
    const { limit } = options || {};

    if (limit !== undefined && limit !== null) {
      if (typeof limit !== "number" || !Number.isInteger(limit) || limit < 0) {
        throw new Error("limit must be a non-negative integer");
      }
      if (limit === 0) {
        return 0;
      }
    }

    const entries = await this.redis.lrange(this.dlqKey, 0, -1);
    if (!entries || entries.length === 0) {
      return 0;
    }

    const maxToRetry = typeof limit === "number" && limit > 0 ? limit : entries.length;
    const targetIds = [];
    for (const raw of entries) {
      if (targetIds.length >= maxToRetry) break;
      if (!isCorruptedJsonEntry(raw)) {
        const trimmed = String(raw).trimStart();
        if (trimmed.startsWith("{")) {
          try {
            const parsed = JSON.parse(raw);
            if (parsed && parsed.id) {
              targetIds.push(String(parsed.id));
            }
          } catch {
            // skip corrupted
          }
        } else if (raw) {
          targetIds.push(String(raw));
        }
      }
    }

    if (targetIds.length === 0) {
      return 0;
    }

    let totalRetried = 0;
    for (let i = 0; i < targetIds.length; i += BATCH_SIZE) {
      const chunk = targetIds.slice(i, i + BATCH_SIZE);
      const keys = [
        this.dlqKey,
        this.mainQueueKey,
        this.stalledMetaKey,
        this.failedKey,
        this.notifyKey,
        ...chunk.map((id) => this._jobKey(id))
      ];
      const count = await execLua(
        this.redis,
        "rqRetryBatchDLQ",
        RETRY_BATCH_SPEC,
        keys,
        chunk
      );
      totalRetried += Number(count) || 0;
    }

    return totalRetried;
  }

  /**
   * Removes a specific failed job from DLQ and cleans up its Redis hash and metadata.
   */
  async removeDLQJob(jobId) {
    if (!jobId || (typeof jobId !== "string" && typeof jobId !== "number")) {
      return false;
    }

    const targetId = String(jobId);
    const result = await execLua(
      this.redis,
      "rqRemoveDLQ",
      REMOVE_JOB_SPEC,
      [
        this.dlqKey,
        this.stalledMetaKey,
        this._jobKey(targetId),
        this.failedKey,
        this._logsKey(targetId),
        this._childrenResultsKey(targetId)
      ],
      [targetId]
    );

    return result === 1;
  }

  /**
   * Purges all jobs from DLQ and cleans associated metadata and job hashes.
   */
  async purgeDLQ() {
    const entries = await this.redis.lrange(this.dlqKey, 0, -1);
    if (!entries || entries.length === 0) {
      return 0;
    }

    let totalPurged = 0;
    for (let i = 0; i < entries.length; i += BATCH_SIZE) {
      const chunk = entries.slice(i, i + BATCH_SIZE);
      const validIds = [];
      const rawExtras = [];

      for (const raw of chunk) {
        const trimmed = typeof raw === "string" ? raw.trimStart() : "";
        if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
          rawExtras.push(raw);
          try {
            const parsed = JSON.parse(raw);
            if (parsed && typeof parsed === "object" && parsed.id) {
              validIds.push(String(parsed.id));
            }
          } catch {
            // corrupted entry; rawExtras still removes it from dlqKey
          }
        } else if (raw) {
          validIds.push(String(raw));
        }
      }

      const uniqueValidIds = Array.from(new Set(validIds));
      const keys = [
        this.dlqKey,
        this.stalledMetaKey,
        this.failedKey,
        ...uniqueValidIds.flatMap((id) => [
          this._jobKey(id),
          this._logsKey(id),
          this._childrenResultsKey(id)
        ])
      ];
      const args = [uniqueValidIds.length, ...uniqueValidIds, ...rawExtras];

      const purged = await execLua(
        this.redis,
        "rqPurgeBatchDLQ",
        PURGE_BATCH_SPEC,
        keys,
        args
      );
      totalPurged += Number(purged) || 0;
    }

    return totalPurged;
  }
}

module.exports = DLQManager;
