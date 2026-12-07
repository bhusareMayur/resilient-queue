const { registerCommands, execLua } = require("../redis/LuaScripts");

const RENEW_LOCK_SPEC = {
  numberOfKeys: 2,
  lua: `
    local currentToken = redis.call('HGET', KEYS[1], ARGV[1])
    if currentToken == ARGV[2] then
      redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
      return 1
    else
      return 0
    end
  `
};

const RELEASE_LOCK_SPEC = {
  numberOfKeys: 4,
  lua: `
    local currentToken = redis.call('HGET', KEYS[1], ARGV[1])
    if currentToken == ARGV[2] then
      redis.call('HDEL', KEYS[1], ARGV[1])
      redis.call('ZREM', KEYS[2], ARGV[1])
      redis.call('HDEL', KEYS[4], ARGV[1])
      if ARGV[3] and #ARGV[3] > 0 then
        redis.call('LREM', KEYS[3], 1, ARGV[3])
      end
      return 1
    else
      return 0
    end
  `
};

const SCAN_STALLED_LOCKS_SPEC = {
  numberOfKeys: 3,
  lua: `
    local now = tonumber(ARGV[1])
    local lockDuration = tonumber(ARGV[2])

    local expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now)
    local active = redis.call('LRANGE', KEYS[2], 0, -1)

    local activeSet = {}
    for _, id in ipairs(active) do
      activeSet[id] = true
    end

    -- Ensure any active job without a lock gets a provisional lock so it cannot be orphaned
    for _, id in ipairs(active) do
      if not redis.call('ZSCORE', KEYS[1], id) then
        redis.call('ZADD', KEYS[1], 'NX', now + lockDuration, id)
      end
    end

    local expiredActiveIds = {}
    local seen = {}
    for _, id in ipairs(expired) do
      if activeSet[id] then
        if not seen[id] then
          seen[id] = true
          table.insert(expiredActiveIds, id)
        end
      else
        redis.call('ZREM', KEYS[1], id)
        redis.call('HDEL', KEYS[3], id)
      end
    end

    return expiredActiveIds
  `
};

const RECOVER_STALLED_BATCH_SPEC = {
  lua: `
    local now = tonumber(ARGV[1])
    local maxStalledCount = tonumber(ARGV[2])
    local maxRetries = tonumber(ARGV[3])
    local rec = 0
    local events = {}

    for i = 4, #ARGV do
      local id = ARGV[i]
      local jobKey = KEYS[6 + (i - 3)]
      local score = redis.call('ZSCORE', KEYS[1], id)

      if score and tonumber(score) <= now then
        local removed = redis.call('LREM', KEYS[2], 1, id)
        redis.call('ZREM', KEYS[1], id)
        redis.call('HDEL', KEYS[5], id)

        if removed > 0 then
          local hashFields = redis.call('HMGET', jobKey, 'attempt', 'stalledCount')
          local hashAttempt = tonumber(hashFields[1])
          local hashStalledCount = tonumber(hashFields[2])
          local currentCount = hashStalledCount or 0
          local currentAttempt = hashAttempt or 0

          local currentMetaRaw = redis.call('HGET', KEYS[6], id)
          if currentMetaRaw then
            local okMeta, metaObj = pcall(cjson.decode, currentMetaRaw)
            if okMeta and metaObj then
              if metaObj.stalledCount and (not hashStalledCount or tonumber(metaObj.stalledCount) > currentCount) then
                currentCount = tonumber(metaObj.stalledCount)
              end
              if metaObj.attempt and (not hashAttempt or tonumber(metaObj.attempt) > currentAttempt) then
                currentAttempt = tonumber(metaObj.attempt)
              end
            end
          end

          local count = currentCount + 1
          local nextAttempt = currentAttempt + 1

          local metaData = {
            stalledCount = count,
            lastStalledAt = now,
            attempt = nextAttempt
          }

          local isDlq = (count > maxStalledCount) or (nextAttempt > maxRetries)
          if isDlq then
            metaData.failedAt = now
            if count > maxStalledCount then
              metaData.failureReason = 'Job stalled more than maxStalledCount times (' .. tostring(maxStalledCount) .. ')'
            else
              metaData.failureReason = 'Job stalled and exceeded maxRetries (' .. tostring(maxRetries) .. ')'
            end
            redis.call('RPUSH', KEYS[4], id)
            if redis.call('EXISTS', jobKey) == 1 then
              redis.call('HSET', jobKey, 'state', 'failed', 'failedAt', now, 'failureReason', metaData.failureReason, 'lastError', metaData.failureReason, 'stalledCount', count, 'attempt', nextAttempt)
            end
            table.insert(events, {'dlq', id, cjson.encode(metaData)})
          else
            redis.call('RPUSH', KEYS[3], id)
            if redis.call('EXISTS', jobKey) == 1 then
              redis.call('HSET', jobKey, 'state', 'waiting', 'stalledCount', count, 'lastStalledAt', now, 'attempt', nextAttempt)
              redis.call('PERSIST', jobKey)
            end
            table.insert(events, {'stalled', id, cjson.encode(metaData)})
          end

          redis.call('HSET', KEYS[6], id, cjson.encode(metaData))
          rec = rec + 1
        end
      end
    end

    return { rec, events }
  `
};

const LUA_COMMANDS = {
  rqRenewLock: RENEW_LOCK_SPEC,
  rqReleaseLock: RELEASE_LOCK_SPEC,
  rqScanStalledLocks: SCAN_STALLED_LOCKS_SPEC,
  rqRecoverStalledBatch: RECOVER_STALLED_BATCH_SPEC
};

const RECOVERY_BATCH_SIZE = 500;

/**
 * Handles crash durability, recovery of in-flight stalled jobs, and fencing tokens.
 */
class StalledJobManager {
  constructor(producer, options = {}) {
    if (!producer) {
      throw new Error("Redis producer client is required for StalledJobManager");
    }

    this.producer = producer;
    this.keyPrefix = options.keyPrefix || "rq";
    this.mainQueueKey = `${this.keyPrefix}:main`;
    this.activeQueueKey = `${this.keyPrefix}:active`;
    this.locksKey = `${this.keyPrefix}:locks`;
    this.tokensKey = `${this.keyPrefix}:lock_tokens`;
    this.stalledMetaKey = `${this.keyPrefix}:stalled_meta`;
    this.dlqKey = `${this.keyPrefix}:dlq`;

    this.lockDuration = options.lockDuration ?? 30000;
    this.stalledInterval = options.stalledInterval ?? 15000;
    this.maxStalledCount = options.maxStalledCount ?? 1;
    this.maxRetries = options.maxRetries ?? 3;
    this.onStalled = options.onStalled || null;
    this.onDLQ = options.onDLQ || null;
    this.jobStateManager = options.jobStateManager || null;

    // Heartbeat runs roughly at 1/3 of the lock duration.
    this.heartbeatInterval = Math.max(100, Math.floor(this.lockDuration / 3));
    this.heartbeats = new Map();
    this.useBlmove = true;

    registerCommands(this.producer, LUA_COMMANDS);
  }

  _jobKey(jobId) {
    return this.jobStateManager
      ? this.jobStateManager.jobKey(jobId)
      : `${this.keyPrefix}:job:${jobId}`;
  }

  /**
   * Atomically dequeue a job ID from main queue to active list.
   * Uses BLMOVE (Redis 6.2+) with fallback to BRPOPLPUSH for older Redis versions.
   */
  async dequeue(consumer, timeoutSec = 1) {
    if (this.useBlmove) {
      try {
        return await consumer.blmove(
          this.mainQueueKey,
          this.activeQueueKey,
          "LEFT",
          "RIGHT",
          timeoutSec
        );
      } catch (err) {
        if (err.message && err.message.includes("unknown command")) {
          this.useBlmove = false;
          return await consumer.brpoplpush(
            this.mainQueueKey,
            this.activeQueueKey,
            timeoutSec
          );
        }
        throw err;
      }
    } else {
      return await consumer.brpoplpush(
        this.mainQueueKey,
        this.activeQueueKey,
        timeoutSec
      );
    }
  }

  /**
   * Acquire a visibility lock with a per-dequeue fencing token for the in-flight job.
   */
  async acquireLock(jobId, lockToken = null) {
    if (!jobId) return;
    const expiry = Date.now() + this.lockDuration;
    const pipeline = this.producer.pipeline();
    if (lockToken) {
      pipeline.hset(this.tokensKey, jobId, lockToken);
    }
    pipeline.zadd(this.locksKey, expiry, jobId);
    await pipeline.exec();
  }

  /**
   * Renew the visibility lock using the fencing token.
   * If the token does not match (lease was lost or recovered), renewal fails.
   */
  async renewLock(jobId, lockToken) {
    if (!jobId || !lockToken) return false;

    const newExpiry = Date.now() + this.lockDuration;
    const result = await execLua(
      this.producer,
      "rqRenewLock",
      RENEW_LOCK_SPEC,
      [this.tokensKey, this.locksKey],
      [jobId, lockToken, newExpiry]
    );

    return result === 1;
  }

  /**
   * Start a recurring heartbeat to extend the visibility lock while the job is active.
   * Calls onLeaseLost callback if the lock token is no longer valid.
   */
  startHeartbeat(jobId, lockToken = null, onLeaseLost = null) {
    if (!jobId) return;
    this.stopHeartbeat(jobId);

    const timer = setInterval(async () => {
      try {
        if (lockToken) {
          const renewed = await this.renewLock(jobId, lockToken);
          if (!renewed) {
            this.stopHeartbeat(jobId);
            if (typeof onLeaseLost === "function") {
              onLeaseLost();
            }
          }
        } else {
          const expiry = Date.now() + this.lockDuration;
          await this.producer.zadd(this.locksKey, expiry, jobId);
        }
      } catch {
        // Library should not crash on heartbeat network blips
      }
    }, this.heartbeatInterval);

    if (timer.unref) {
      timer.unref();
    }

    this.heartbeats.set(jobId, timer);
  }

  /**
   * Stop the heartbeat for a specific job.
   */
  stopHeartbeat(jobId) {
    if (!jobId) return;
    const timer = this.heartbeats.get(jobId);
    if (timer) {
      clearInterval(timer);
      this.heartbeats.delete(jobId);
    }
  }

  /**
   * Stop all active heartbeats (e.g. on shutdown).
   */
  stopAllHeartbeats() {
    for (const timer of this.heartbeats.values()) {
      clearInterval(timer);
    }
    this.heartbeats.clear();
  }

  /**
   * Release lock and remove job from active queue upon completion or failure.
   * Fenced by lockToken to ensure stale workers cannot release successor workers' locks.
   */
  async releaseLock(activeMember, jobId, lockToken = null) {
    if (jobId) {
      this.stopHeartbeat(jobId);
    }

    if (!jobId || !lockToken) {
      const pipeline = this.producer.pipeline();
      if (activeMember) {
        pipeline.lrem(this.activeQueueKey, 1, activeMember);
      }
      if (jobId) {
        pipeline.zrem(this.locksKey, jobId);
        pipeline.hdel(this.tokensKey, jobId);
        pipeline.hdel(this.stalledMetaKey, jobId);
      }
      await pipeline.exec();
      return;
    }

    return execLua(
      this.producer,
      "rqReleaseLock",
      RELEASE_LOCK_SPEC,
      [this.tokensKey, this.locksKey, this.activeQueueKey, this.stalledMetaKey],
      [jobId, lockToken, activeMember || ""]
    );
  }

  /**
   * Remove a job entry directly from active queue.
   */
  async removeFromActive(activeMember) {
    if (!activeMember) return;
    await this.producer.lrem(this.activeQueueKey, 1, activeMember);
  }

  /**
   * Get stalled metadata stored separately from the job hash.
   */
  async getStalledMetadata(jobId) {
    if (!jobId) return null;
    const raw = await this.producer.hget(this.stalledMetaKey, jobId);
    if (!raw) return null;
    try {
      return JSON.parse(raw);
    } catch {
      return null;
    }
  }

  /**
   * Recover stalled jobs whose locks have expired or active jobs that were orphaned.
   * Phase 1 scans expired locks and ensures provisional locks for un-locked active jobs.
   * Phase 2 (only when expired active jobs exist) recovers them atomically with all jobKeys
   * explicitly declared in KEYS for full Redis Cluster and ACL compliance.
   */
  async recoverStalledJobs() {
    const now = Date.now();
    const expiredActiveIds = await execLua(
      this.producer,
      "rqScanStalledLocks",
      SCAN_STALLED_LOCKS_SPEC,
      [this.locksKey, this.activeQueueKey, this.tokensKey],
      [now, this.lockDuration]
    );

    if (!Array.isArray(expiredActiveIds) || expiredActiveIds.length === 0) {
      return 0;
    }

    let totalRecovered = 0;
    const allEvents = [];

    for (let i = 0; i < expiredActiveIds.length; i += RECOVERY_BATCH_SIZE) {
      const chunk = expiredActiveIds.slice(i, i + RECOVERY_BATCH_SIZE);
      const keys = [
        this.locksKey,
        this.activeQueueKey,
        this.mainQueueKey,
        this.dlqKey,
        this.tokensKey,
        this.stalledMetaKey,
        ...chunk.map((id) => this._jobKey(id))
      ];
      const args = [now, this.maxStalledCount, this.maxRetries, ...chunk];

      const result = await execLua(
        this.producer,
        "rqRecoverStalledBatch",
        RECOVER_STALLED_BATCH_SPEC,
        keys,
        args
      );

      if (Array.isArray(result)) {
        totalRecovered += Number(result[0]) || 0;
        if (Array.isArray(result[1])) {
          allEvents.push(...result[1]);
        }
      } else {
        totalRecovered += Number(result) || 0;
      }
    }

    for (const item of allEvents) {
      if (!Array.isArray(item) || item.length < 3) continue;
      const [type, id, metaRaw] = item;

      let meta = {};
      try {
        meta = JSON.parse(metaRaw);
      } catch {}

      let job = null;
      if (this.jobStateManager) {
        try {
          job = await this.jobStateManager.getJob(id);
        } catch {}
      }
      if (!job) {
        job = { id };
      }

      Object.assign(job, meta);

      if (type === "stalled" && typeof this.onStalled === "function") {
        this.onStalled(job);
      } else if (type === "dlq") {
        if (this.jobStateManager && job && job.id) {
          await this.jobStateManager.applyRetention(job.id, "failed", job.removeOnFail, Date.now());
        }
        if (typeof this.onDLQ === "function") {
          this.onDLQ(job, meta.failureReason || "Job stalled");
        }
      }
    }

    return totalRecovered;
  }
}

module.exports = StalledJobManager;
