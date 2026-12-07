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

const RENEW_LOCK_CHECK_SPEC = {
  numberOfKeys: 3,
  lua: `
    local currentToken = redis.call('HGET', KEYS[1], ARGV[1])
    if currentToken ~= ARGV[2] then
      return 0
    end
    if redis.call('HGET', KEYS[3], 'cancelRequested') == '1' then
      return 2
    end
    redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
    return 1
  `
};

const DEQUEUE_BATCH_SPEC = {
  numberOfKeys: 7,
  lua: `
    local mainKey = KEYS[1]
    local activeKey = KEYS[2]
    local priorityKey = KEYS[3]
    local groupsKey = KEYS[4]
    local groupsSetKey = KEYS[5]
    local groupsWaitingKey = KEYS[6]
    local rateLimitKey = KEYS[7]

    local groupKeyPrefix = ARGV[1]
    local now = tonumber(ARGV[2])
    local rlMax = tonumber(ARGV[3]) or 0
    local rlDuration = tonumber(ARGV[4]) or 0
    local rlUnique = ARGV[5] or ''
    local maxCount = tonumber(ARGV[6]) or 1

    local prioCount = redis.call('ZCARD', priorityKey)
    local grpCount = redis.call('LLEN', groupsKey)
    local mainCount = redis.call('LLEN', mainKey)

    if prioCount == 0 and grpCount == 0 and mainCount == 0 then
      return { 'empty', 0 }
    end

    local limit = maxCount
    if rlMax > 0 and rlDuration > 0 then
      redis.call('ZREMRANGEBYSCORE', rateLimitKey, '-inf', now - rlDuration)
      local used = redis.call('ZCARD', rateLimitKey)
      if used >= rlMax then
        local oldest = redis.call('ZRANGE', rateLimitKey, 0, 0, 'WITHSCORES')
        local waitMs = 1
        if oldest and #oldest >= 2 then
          waitMs = math.max(1, math.ceil(tonumber(oldest[2]) + rlDuration - now))
        end
        return { 'rate_limited', waitMs }
      end
      limit = math.min(maxCount, rlMax - used)
    end

    local jobs = {}
    local normalScoreCutoff = 99960000000000

    for i = 1, limit do
      local jobId = nil

      local topPrio = redis.call('ZRANGE', priorityKey, 0, 0, 'WITHSCORES')
      if topPrio and #topPrio >= 2 and tonumber(topPrio[2]) < normalScoreCutoff then
        local popped = redis.call('ZPOPMIN', priorityKey, 1)
        if popped and #popped >= 1 then
          jobId = popped[1]
        end
      end

      if not jobId then
        while redis.call('LLEN', groupsKey) > 0 do
          local gid = redis.call('LPOP', groupsKey)
          if not gid then break end
          local gKey = groupKeyPrefix .. gid
          local popped = redis.call('ZPOPMIN', gKey, 1)
          if popped and #popped >= 1 then
            jobId = popped[1]
            local curW = tonumber(redis.call('GET', groupsWaitingKey)) or 0
            if curW > 0 then
              redis.call('DECR', groupsWaitingKey)
            end
            if redis.call('ZCARD', gKey) > 0 then
              redis.call('RPUSH', groupsKey, gid)
            else
              redis.call('SREM', groupsSetKey, gid)
            end
            break
          else
            redis.call('SREM', groupsSetKey, gid)
          end
        end
      end

      if not jobId and redis.call('LLEN', mainKey) > 0 then
        jobId = redis.call('LPOP', mainKey)
      end

      if not jobId and redis.call('ZCARD', priorityKey) > 0 then
        local popped = redis.call('ZPOPMIN', priorityKey, 1)
        if popped and #popped >= 1 then
          jobId = popped[1]
        end
      end

      if not jobId then
        break
      end

      redis.call('RPUSH', activeKey, jobId)
      if rlMax > 0 and rlDuration > 0 then
        redis.call('ZADD', rateLimitKey, now, rlUnique .. ':' .. tostring(i))
        redis.call('PEXPIRE', rateLimitKey, rlDuration)
      end
      table.insert(jobs, jobId)
    end

    if #jobs == 0 then
      return { 'empty', 0 }
    end

    return { 'jobs', jobs }
  `
};

const CHECK_AND_DEFER_RATE_LIMIT_SPEC = {
  numberOfKeys: 4,
  lua: `
    local rateLimitKey = KEYS[1]
    local delayedKey = KEYS[2]
    local activeKey = KEYS[3]
    local jobKey = KEYS[4]

    local jobId = ARGV[1]
    local now = tonumber(ARGV[2])
    local rlMax = tonumber(ARGV[3])
    local rlDuration = tonumber(ARGV[4])
    local uniqueMember = ARGV[5]

    redis.call('ZREMRANGEBYSCORE', rateLimitKey, '-inf', now - rlDuration)
    local used = redis.call('ZCARD', rateLimitKey)

    if used < rlMax then
      redis.call('ZADD', rateLimitKey, now, uniqueMember)
      redis.call('PEXPIRE', rateLimitKey, rlDuration)
      return { 1, 0, 0 }
    end

    local oldest = redis.call('ZRANGE', rateLimitKey, 0, 0, 'WITHSCORES')
    local waitMs = 1
    if oldest and #oldest >= 2 then
      waitMs = math.max(1, math.ceil(tonumber(oldest[2]) + rlDuration - now))
    end
    local executeAt = now + waitMs

    redis.call('LREM', activeKey, 1, jobId)
    redis.call('ZADD', delayedKey, executeAt, jobId)
    redis.call('HSET', jobKey, 'state', 'delayed', 'executeAt', tostring(executeAt))

    return { 0, waitMs, executeAt }
  `
};

const CANCEL_JOB_SPEC = {
  numberOfKeys: 10,
  lua: `
    local jobKey = KEYS[1]
    local mainKey = KEYS[2]
    local delayedKey = KEYS[3]
    local priorityKey = KEYS[4]
    local groupKey = KEYS[5]
    local groupsSetKey = KEYS[6]
    local groupsWaitingKey = KEYS[7]
    local waitingChildrenKey = KEYS[8]
    local depsSetKey = KEYS[9]
    local idemKey = KEYS[10]

    local jobId = ARGV[1]
    local now = ARGV[2]
    local reason = ARGV[3]

    if redis.call('EXISTS', jobKey) == 0 then
      return { 0, 'not_found' }
    end

    local st = redis.call('HGET', jobKey, 'state')
    if st == 'completed' or st == 'failed' or st == 'cancelled' then
      return { 0, st }
    end

    if st == 'active' then
      redis.call('HSET', jobKey, 'cancelRequested', '1', 'cancelledAt', now)
      if reason and reason ~= '' then
        redis.call('HSET', jobKey, 'cancellationReason', reason)
      end
      return { 2, 'active' }
    end

    redis.call('LREM', mainKey, 0, jobId)
    redis.call('ZREM', delayedKey, jobId)
    redis.call('ZREM', priorityKey, jobId)

    if groupKey ~= jobKey then
      if redis.call('ZREM', groupKey, jobId) > 0 then
        local curW = tonumber(redis.call('GET', groupsWaitingKey)) or 0
        if curW > 0 then
          redis.call('DECR', groupsWaitingKey)
        end
      end
    end

    redis.call('SREM', waitingChildrenKey, jobId)
    redis.call('DEL', depsSetKey)

    if idemKey ~= jobKey then
      if redis.call('GET', idemKey) == jobId then
        redis.call('DEL', idemKey)
      end
    end

    redis.call('HSET', jobKey, 'state', 'cancelled', 'cancelledAt', now)
    if reason and reason ~= '' then
      redis.call('HSET', jobKey, 'cancellationReason', reason)
    end

    return { 1, st or 'waiting' }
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
  rqRenewLockCheck: RENEW_LOCK_CHECK_SPEC,
  rqDequeueBatch: DEQUEUE_BATCH_SPEC,
  rqCheckAndDeferRateLimit: CHECK_AND_DEFER_RATE_LIMIT_SPEC,
  rqCancelJob: CANCEL_JOB_SPEC,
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
    this.delayedQueueKey = `${this.keyPrefix}:delayed`;
    this.priorityQueueKey = `${this.keyPrefix}:priority`;
    this.groupsKey = `${this.keyPrefix}:groups`;
    this.groupsSetKey = `${this.keyPrefix}:groups_set`;
    this.groupsWaitingKey = `${this.keyPrefix}:groups_waiting`;
    this.notifyKey = `${this.keyPrefix}:notify`;
    this.waitingChildrenKey = `${this.keyPrefix}:waiting_children`;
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
   * Non-blocking atomic batch dequeue supporting priority queues, fair group
   * round-robin, main FIFO queue, and queue-wide rate limiting.
   */
  async dequeueBatch(options = {}) {
    const {
      batchSize = 1,
      rateLimiter = null,
      uniqueNonce = ""
    } = options || {};

    const hasQueueLimiter =
      rateLimiter &&
      typeof rateLimiter === "object" &&
      !rateLimiter.groupKey &&
      rateLimiter.max > 0 &&
      rateLimiter.duration > 0;

    const rlKey = `${this.keyPrefix}:ratelimit:__queue__`;
    const rlMax = hasQueueLimiter ? rateLimiter.max : 0;
    const rlDuration = hasQueueLimiter ? rateLimiter.duration : 0;
    const now = Date.now();

    const result = await execLua(
      this.producer,
      "rqDequeueBatch",
      DEQUEUE_BATCH_SPEC,
      [
        this.mainQueueKey,
        this.activeQueueKey,
        this.priorityQueueKey,
        this.groupsKey,
        this.groupsSetKey,
        this.groupsWaitingKey,
        rlKey
      ],
      [
        `${this.keyPrefix}:group:`,
        now,
        rlMax,
        rlDuration,
        uniqueNonce || String(now),
        batchSize
      ]
    );

    if (!Array.isArray(result) || result.length === 0) {
      return { status: "empty", jobs: [], waitMs: 0 };
    }

    const status = result[0];
    if (status === "rate_limited") {
      return { status: "rate_limited", jobs: [], waitMs: Number(result[1]) || 1 };
    }
    if (status === "jobs") {
      return {
        status: "jobs",
        jobs: Array.isArray(result[1]) ? result[1] : [],
        waitMs: 0
      };
    }

    return { status: "empty", jobs: [], waitMs: 0 };
  }

  /**
   * Waits for a queue notification signal on consumer connection up to timeoutSec.
   */
  async waitForNotification(consumer, timeoutSec = 1) {
    if (!consumer || typeof consumer.blpop !== "function") {
      return null;
    }
    try {
      return await consumer.blpop(this.notifyKey, timeoutSec);
    } catch (err) {
      if (err.message && err.message.includes("Connection is closed")) {
        return null;
      }
      throw err;
    }
  }

  /**
   * Atomically checks a keyed rate limit and defers the job to delayed ZSET
   * without incrementing retry attempt if limited.
   */
  async checkAndDeferKeyedRateLimit(jobId, rlKeyName, max, duration, uniqueMember) {
    const rlKey = `${this.keyPrefix}:ratelimit:${rlKeyName}`;
    const jobKey = this._jobKey(jobId);
    const now = Date.now();

    const result = await execLua(
      this.producer,
      "rqCheckAndDeferRateLimit",
      CHECK_AND_DEFER_RATE_LIMIT_SPEC,
      [rlKey, this.delayedQueueKey, this.activeQueueKey, jobKey],
      [String(jobId), now, max, duration, uniqueMember || `${jobId}:${now}`]
    );

    if (Array.isArray(result) && Number(result[0]) === 0) {
      return {
        allowed: false,
        waitMs: Number(result[1]) || 1,
        executeAt: Number(result[2]) || now + 1
      };
    }
    return { allowed: true, waitMs: 0, executeAt: 0 };
  }

  /**
   * Atomically cancels a waiting/delayed/waiting-children job or flags an active job for cancellation.
   */
  async cancelJob(jobId, reason = "") {
    if (!jobId) {
      return { cancelled: false, status: "not_found" };
    }
    const idStr = String(jobId);
    const jobKey = this._jobKey(idStr);
    const meta = await this.producer.hmget(jobKey, "group", "idempotencyKey");
    const groupId = meta && meta[0] ? meta[0] : null;
    const idemId = meta && meta[1] ? meta[1] : null;

    const groupKey = groupId ? `${this.keyPrefix}:group:${groupId}` : jobKey;
    const idemKey = idemId ? `${this.keyPrefix}:idempotency:${idemId}` : jobKey;
    const depsKey = `${this.keyPrefix}:deps:${idStr}`;

    const res = await execLua(
      this.producer,
      "rqCancelJob",
      CANCEL_JOB_SPEC,
      [
        jobKey,
        this.mainQueueKey,
        this.delayedQueueKey,
        this.priorityQueueKey,
        groupKey,
        this.groupsSetKey,
        this.groupsWaitingKey,
        this.waitingChildrenKey,
        depsKey,
        idemKey
      ],
      [idStr, String(Date.now()), reason ? String(reason) : ""]
    );

    const code = Array.isArray(res) ? Number(res[0]) : 0;
    const prevState = Array.isArray(res) ? res[1] : "not_found";
    return {
      cancelled: code > 0,
      isActive: code === 2,
      previousState: prevState
    };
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
   * Renews visibility lock and checks if job cancellation was requested.
   * Returns 1 if renewed, 0 if lease lost, 2 if cancel requested.
   */
  async renewLockWithCancelCheck(jobId, lockToken) {
    if (!jobId || !lockToken) return 0;

    const newExpiry = Date.now() + this.lockDuration;
    const result = await execLua(
      this.producer,
      "rqRenewLockCheck",
      RENEW_LOCK_CHECK_SPEC,
      [this.tokensKey, this.locksKey, this._jobKey(jobId)],
      [jobId, lockToken, newExpiry]
    );

    return Number(result) || 0;
  }

  /**
   * Start a recurring heartbeat to extend the visibility lock while the job is active.
   * Calls onLeaseLost callback if the lock token is no longer valid, or onCancelled if cancelled.
   */
  startHeartbeat(jobId, lockToken = null, onLeaseLost = null, onCancelled = null) {
    if (!jobId) return;
    this.stopHeartbeat(jobId);

    const timer = setInterval(async () => {
      try {
        if (lockToken) {
          const status = await this.renewLockWithCancelCheck(jobId, lockToken);
          if (status === 0) {
            this.stopHeartbeat(jobId);
            if (typeof onLeaseLost === "function") {
              onLeaseLost();
            }
          } else if (status === 2) {
            this.stopHeartbeat(jobId);
            if (typeof onCancelled === "function") {
              onCancelled();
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

    if (totalRecovered > 0) {
      try {
        const len = await this.producer.llen(this.notifyKey);
        if (len === 0) {
          await this.producer.rpush(this.notifyKey, "1");
        }
      } catch {}
    }

    return totalRecovered;
  }
}

module.exports = StalledJobManager;
