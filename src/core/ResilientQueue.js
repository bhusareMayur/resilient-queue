const { EventEmitter } = require("events");
const { randomUUID, createHash } = require("node:crypto");

const RedisClient = require("../redis/RedisClient");
const { registerCommands, execLua } = require("../redis/LuaScripts");
const IdempotencyManager = require("../managers/IdempotencyManager");
const DLQManager = require("../managers/DLQManager");
const RetryManager = require("../managers/RetryManager");
const StalledJobManager = require("../managers/StalledJobManager");
const { JobTimeoutError, JobCancelledError } = require("../errors/Errors");
const JobStateManager = require("../managers/JobStateManager");
const { parseCron, getNextCronTimestamp } = require("../utils/CronParser");

const PRIORITY_TIERS = {
  critical: 10,
  high: 8,
  normal: 5,
  medium: 5,
  low: 2
};

function normalizePriority(priority) {
  if (priority === undefined || priority === null) {
    return null;
  }
  if (typeof priority === "string") {
    const key = priority.trim().toLowerCase();
    if (Object.prototype.hasOwnProperty.call(PRIORITY_TIERS, key)) {
      return PRIORITY_TIERS[key];
    }
    throw new Error(
      `Invalid priority tier "${priority}". Expected "critical", "high", "normal", "medium", "low", or a number 0-9999`
    );
  }
  if (typeof priority === "number" && Number.isFinite(priority) && priority >= 0 && priority <= 9999) {
    return priority;
  }
  throw new Error("priority must be a finite number between 0 and 9999 or a named tier");
}

function normalizeGroup(group) {
  if (group === undefined || group === null) {
    return null;
  }
  if (typeof group !== "string" || group.trim() === "") {
    throw new Error("group must be a non-empty string");
  }
  return group;
}

function validateRateLimiter(rateLimiter) {
  if (rateLimiter === undefined || rateLimiter === null) {
    return null;
  }
  if (typeof rateLimiter !== "object" || Array.isArray(rateLimiter)) {
    throw new Error("rateLimiter must be an object with max and duration");
  }
  const { max, duration, groupKey } = rateLimiter;
  if (typeof max !== "number" || !Number.isInteger(max) || max < 1) {
    throw new Error("rateLimiter.max must be a positive integer");
  }
  if (typeof duration !== "number" || !Number.isFinite(duration) || duration <= 0) {
    throw new Error("rateLimiter.duration must be a positive number");
  }
  if (groupKey !== undefined && groupKey !== null && typeof groupKey !== "function") {
    throw new Error("rateLimiter.groupKey must be a function");
  }
  return { max, duration, groupKey: groupKey || null };
}

function toTimestampMs(val, fieldName) {
  if (val === undefined || val === null) {
    return null;
  }
  if (val instanceof Date) {
    const ms = val.getTime();
    if (isNaN(ms)) {
      throw new Error(`${fieldName} must be a valid Date or timestamp`);
    }
    return ms;
  }
  if (typeof val === "number" && Number.isFinite(val)) {
    return val;
  }
  throw new Error(`${fieldName} must be a valid Date or timestamp`);
}

const ROLLBACK_PAUSED_JOB_SPEC = {
  numberOfKeys: 2,
  lua: `
    local removed = redis.call('LREM', KEYS[1], 1, ARGV[1])
    if removed > 0 then
      redis.call('LPUSH', KEYS[2], ARGV[1])
      return 1
    end
    return 0
  `
};

const LUA_COMMANDS = {
  rqRollbackPausedJob: ROLLBACK_PAUSED_JOB_SPEC
};

/**
 * Main queue class.
 */
class ResilientQueue extends EventEmitter {
  constructor(options = {}) {
    super();

    const {
      redisUrl,
      redis,
      cluster,
      clusterNodes,
      clusterOptions,
      client,
      connection,
      producer,
      consumer,
      maxRetries,
      baseDelay,
      maxDelay,
      backoff,
      strategy,
      jitter,
      delays,
      fn,
      keyPrefix = "rq",
      autoHashTag,
      stalledInterval = 15000,
      lockDuration = 30000,
      maxStalledCount = 1,
      jobTimeout = null,
      timeoutGracePeriod,
      maxDelayedPollInterval = 5000,
      removeOnComplete,
      removeOnFail,
      rateLimiter,
      maxLogEntries = 100
    } = options;

    if (
      !redisUrl &&
      !redis &&
      !cluster &&
      !clusterNodes &&
      !client &&
      !connection &&
      !producer &&
      !consumer &&
      !options.host &&
      !options.port &&
      !options.sentinels
    ) {
      throw new Error("redisUrl or redis options are required to initialize ResilientQueue");
    }

    if (jobTimeout !== undefined && jobTimeout !== null) {
      if (typeof jobTimeout !== "number" || !Number.isFinite(jobTimeout) || jobTimeout <= 0) {
        throw new Error("jobTimeout must be a positive number");
      }
    }

    if (timeoutGracePeriod !== undefined && timeoutGracePeriod !== null) {
      if (
        typeof timeoutGracePeriod !== "number" ||
        !Number.isFinite(timeoutGracePeriod) ||
        timeoutGracePeriod < 0
      ) {
        throw new Error("timeoutGracePeriod must be a non-negative number");
      }
    }

    if (maxDelayedPollInterval !== undefined && maxDelayedPollInterval !== null) {
      if (
        typeof maxDelayedPollInterval !== "number" ||
        !Number.isFinite(maxDelayedPollInterval) ||
        maxDelayedPollInterval <= 0
      ) {
        throw new Error("maxDelayedPollInterval must be a positive number");
      }
    }

    RetryManager.validateBackoffOptions({
      maxRetries,
      baseDelay,
      maxDelay,
      jitter,
      strategy,
      delays,
      backoff,
      fn
    });

    const resolvedBaseDelay =
      baseDelay ??
      (typeof backoff === "object" && backoff !== null ? backoff.baseDelay : undefined) ??
      500;
    const resolvedMaxRetries =
      maxRetries ??
      (typeof backoff === "object" && backoff !== null ? backoff.maxRetries : undefined) ??
      3;
    const resolvedMaxDelay =
      maxDelay ??
      (typeof backoff === "object" && backoff !== null ? backoff.maxDelay : undefined) ??
      60000;

    this.removeOnComplete = JobStateManager.normalizeRetentionPolicy(removeOnComplete);
    this.removeOnFail = JobStateManager.normalizeRetentionPolicy(removeOnFail);
    this.rateLimiter = validateRateLimiter(rateLimiter);

    if (
      maxLogEntries !== undefined &&
      maxLogEntries !== null &&
      (typeof maxLogEntries !== "number" || !Number.isInteger(maxLogEntries) || maxLogEntries < 1)
    ) {
      throw new Error("maxLogEntries must be a positive integer");
    }
    this.maxLogEntries = maxLogEntries || 100;

    this.jobTimeout = jobTimeout || null;
    this.lockDuration = lockDuration;
    this.timeoutGracePeriod =
      timeoutGracePeriod !== undefined && timeoutGracePeriod !== null
        ? timeoutGracePeriod
        : Math.min(5000, this.lockDuration || 30000);
    this.maxDelayedPollInterval = maxDelayedPollInterval;

    this.maxRetries = resolvedMaxRetries;
    this.baseDelay = resolvedBaseDelay;
    this.maxDelay = resolvedMaxDelay;
    this.backoff = backoff;
    this.strategy = strategy;
    this.jitter = jitter;
    this.delays = delays;
    this.customJobBackoffFns = new Map();

    this._isLocallyPaused = false;
    this._resumeWaiters = new Set();
    this._pausePollInterval =
      typeof options.pausePollInterval === "number" &&
      Number.isFinite(options.pausePollInterval) &&
      options.pausePollInterval > 0
        ? options.pausePollInterval
        : 50;

    this.isRunning = false;
    this.isClosed = false;
    this.workerCount = 0;
    this.retryScheduler = null;
    this.retrySchedulerTask = null;
    this._nextDelayedWakeAt = null;
    this._pendingEarlyWakeAt = null;
    this._promoteRetriesFn = null;
    this.stalledScheduler = null;
    this.stalledSchedulerTask = null;
    this.activeJobs = new Set();
    this._activeAbortControllers = new Set();
    this._stopSignalPromise = null;
    this._stopSignalResolve = null;
    this.fetcherPromise = null;
    this.workers = [];

    this._subscriber = null;
    this._isPubSubActive = false;
    this._controlMessageHandler = null;
    this._controlReadyHandler = null;
    this._controlSubscriberPromise = null;

    this.redisClientWrapper = new RedisClient(options);

    this.producer = this.redisClientWrapper.getProducer();
    this.consumer = this.redisClientWrapper.getConsumer();

    registerCommands(this.producer, LUA_COMMANDS);

    const effectiveKeyPrefix = this.redisClientWrapper.resolveKeyPrefix(keyPrefix, {
      autoHashTag
    });

    this.keyPrefix = effectiveKeyPrefix;
    this.mainQueueKey = `${effectiveKeyPrefix}:main`;
    this.delayedQueueKey = `${effectiveKeyPrefix}:delayed`;
    this.activeQueueKey = `${effectiveKeyPrefix}:active`;
    this.dlqKey = `${effectiveKeyPrefix}:dlq`;
    this.pausedKey = `${effectiveKeyPrefix}:paused`;
    this.controlChannel = `${effectiveKeyPrefix}:control`;
    this.priorityQueueKey = `${effectiveKeyPrefix}:priority`;
    this.groupsKey = `${effectiveKeyPrefix}:groups`;
    this.groupsSetKey = `${effectiveKeyPrefix}:groups_set`;
    this.groupsWaitingKey = `${effectiveKeyPrefix}:groups_waiting`;
    this.notifyKey = `${effectiveKeyPrefix}:notify`;
    this.waitingChildrenKey = `${effectiveKeyPrefix}:waiting_children`;
    this.repeatsKey = `${effectiveKeyPrefix}:repeats`;

    this.jobStateManager = new JobStateManager(
      this.producer,
      effectiveKeyPrefix,
      {
        removeOnComplete: this.removeOnComplete,
        removeOnFail: this.removeOnFail,
        maxLogEntries: this.maxLogEntries
      }
    );

    this.idempotencyManager = new IdempotencyManager(
      this.producer,
      effectiveKeyPrefix,
      {
        jobStateManager: this.jobStateManager
      }
    );

    this.dlqManager = new DLQManager(
      this.producer,
      effectiveKeyPrefix,
      {
        jobStateManager: this.jobStateManager,
        onDLQ: (job, reason) => {
          if (job && job.id) {
            this.customJobBackoffFns.delete(job.id);
          }
          this._safeEmit("dlq", job, reason);
        }
      }
    );

    this.retryManager = new RetryManager(
      this.producer,
      this.dlqManager,
      {
        jobStateManager: this.jobStateManager,
        maxRetries: resolvedMaxRetries,
        baseDelay: resolvedBaseDelay,
        maxDelay: resolvedMaxDelay,
        backoff: options.backoff,
        strategy: options.strategy,
        jitter: options.jitter,
        delays: options.delays,
        fn: options.fn,
        keyPrefix: effectiveKeyPrefix,
        onDelayedScheduled: (executeAt) => {
          this._notifyDelayedScheduled(executeAt).catch(() => {});
        },
        onRetrying: (job, error, attempt, delayMs) =>
          this._safeEmit("retrying", job, error, attempt, delayMs)
      }
    );

    this.stalledJobManager = new StalledJobManager(
      this.producer,
      {
        jobStateManager: this.jobStateManager,
        keyPrefix: effectiveKeyPrefix,
        stalledInterval,
        lockDuration,
        maxStalledCount,
        maxRetries: resolvedMaxRetries,
        onStalled: (job) => this._safeEmit("stalled", job),
        onDLQ: (job, reason) => {
          if (job && job.id) {
            this.customJobBackoffFns.delete(job.id);
          }
          this._safeEmit("dlq", job, reason);
        }
      }
    );
  }

  /**
   * Safely invoke event listeners so listener exceptions or rejected promises
   * never corrupt queue processing or trigger unhandled rejections.
   */
  _safeEmit(event, ...args) {
    try {
      const listeners = this.rawListeners(event);
      for (const listener of listeners) {
        try {
          const res = listener.apply(this, args);
          if (res && typeof res.catch === "function") {
            res.catch((err) => {
              if (event !== "error") {
                this._safeEmit("error", err);
              }
            });
          }
        } catch (listenerErr) {
          if (event !== "error") {
            this._safeEmit("error", listenerErr);
          }
        }
      }
    } catch {
      // Safety net to protect worker loop
    }
  }

  /**
   * Publishes a lightweight control message to the Pub/Sub control channel.
   */
  async _publishControl(message) {
    if (!this.producer || typeof this.producer.publish !== "function") {
      return;
    }
    try {
      await this.producer.publish(this.controlChannel, message);
    } catch {
      // Pub/Sub notifications are best-effort hints; Redis keys remain authoritative
    }
  }

  /**
   * Handles incoming Pub/Sub messages on the control channel.
   */
  _handleControlMessage(message) {
    if (message === "pause") {
      if (!this._isLocallyPaused) {
        this._isLocallyPaused = true;
        this._safeEmit("paused");
      }
    } else if (message === "resume") {
      if (this._isLocallyPaused) {
        this._isLocallyPaused = false;
        this._wakeResumeWaiters();
        this._safeEmit("resumed");
      }
    } else if (typeof message === "string" && message.startsWith("delayed:")) {
      const executeAt = Number(message.slice(8));
      if (Number.isFinite(executeAt)) {
        this._scheduleDelayedPromotionAt(executeAt);
      }
    } else if (typeof message === "string" && message.startsWith("cancel:")) {
      const cancelledId = message.slice(7);
      if (cancelledId && this._activeJobEntries) {
        const entry = this._activeJobEntries.get(cancelledId);
        if (entry) {
          entry.job.isCancelled = true;
          if (!entry.abortController.signal.aborted) {
            entry.abortController.abort(new JobCancelledError("Job was cancelled"));
          }
        }
      }
    }
  }

  /**
   * Notifies local and distributed adaptive delayed schedulers when a delayed job
   * or retry is scheduled.
   */
  async _notifyDelayedScheduled(executeAt) {
    if (typeof executeAt !== "number" || !Number.isFinite(executeAt)) {
      return;
    }
    if (this.isRunning) {
      this._scheduleDelayedPromotionAt(executeAt);
    }
    await this._publishControl(`delayed:${executeAt}`);
  }

  /**
   * Reschedules the adaptive delayed promotion timer earlier if a newly scheduled
   * delayed item is due before the current wake-up timestamp.
   */
  _scheduleDelayedPromotionAt(executeAt) {
    if (!this.isRunning || !this._promoteRetriesFn) {
      return;
    }

    if (this.retrySchedulerTask) {
      this._pendingEarlyWakeAt =
        this._pendingEarlyWakeAt === null
          ? executeAt
          : Math.min(this._pendingEarlyWakeAt, executeAt);
      return;
    }

    const now = Date.now();
    const targetWakeAt = Math.max(now, executeAt);

    if (
      this._nextDelayedWakeAt === null ||
      this._nextDelayedWakeAt === undefined ||
      targetWakeAt < this._nextDelayedWakeAt
    ) {
      if (this.retryScheduler) {
        clearTimeout(this.retryScheduler);
        this.retryScheduler = null;
      }

      const delayMs = Math.max(0, targetWakeAt - now);
      this._nextDelayedWakeAt = now + delayMs;
      this.retryScheduler = setTimeout(this._promoteRetriesFn, delayMs);
      if (this.retryScheduler.unref) {
        this.retryScheduler.unref();
      }
    }
  }

  /**
   * Starts the dedicated Pub/Sub subscriber for pause/resume and delayed wakeups,
   * and performs an initial pause state sync.
   */
  async _startControlSubscriber() {
    if (!this.isRunning || this.isClosed) {
      return;
    }

    const sub = this.redisClientWrapper.createSubscriber();
    if (sub && typeof sub.subscribe === "function") {
      this._subscriber = sub;
      let initialSubscribeDone = false;

      this._controlMessageHandler = (channel, message) => {
        if (channel !== this.controlChannel) return;
        this._handleControlMessage(message);
      };

      this._controlReadyHandler = () => {
        if (!initialSubscribeDone || !this.isRunning || this.isClosed) {
          return;
        }
        this.isPaused().catch(() => {});
        this._scheduleDelayedPromotionAt(Date.now());
      };

      sub.on("message", this._controlMessageHandler);
      sub.on("ready", this._controlReadyHandler);

      try {
        await sub.subscribe(this.controlChannel);
        initialSubscribeDone = true;
        this._isPubSubActive = true;
      } catch {
        this._isPubSubActive = false;
      }
    } else {
      this._isPubSubActive = false;
    }

    await this.isPaused();
  }

  /**
   * Stops and closes the Pub/Sub control subscriber connection.
   */
  async _stopControlSubscriber() {
    this._isPubSubActive = false;
    const sub = this._subscriber;
    this._subscriber = null;

    if (sub) {
      if (this._controlMessageHandler && typeof sub.removeListener === "function") {
        sub.removeListener("message", this._controlMessageHandler);
      }
      if (this._controlReadyHandler && typeof sub.removeListener === "function") {
        sub.removeListener("ready", this._controlReadyHandler);
      }
      this._controlMessageHandler = null;
      this._controlReadyHandler = null;

      try {
        if (typeof sub.unsubscribe === "function" && sub.status !== "end") {
          await sub.unsubscribe(this.controlChannel).catch(() => {});
        }
      } catch {}
    }

    await this.redisClientWrapper.closeSubscriber();
  }

  /**
   * Validates options and creates the job descriptor.
   */
  _prepareJob(data, options = {}) {
    const {
      idempotencyKey: rawIdempotencyKey,
      ttlSeconds: rawTtlSeconds,
      delay: rawDelay,
      runAt,
      jobTimeout,
      maxRetries,
      baseDelay,
      maxDelay,
      strategy,
      jitter,
      delays,
      backoff,
      fn,
      removeOnComplete,
      removeOnFail,
      priority: rawPriority,
      group: rawGroup,
      dependsOn,
      parentId,
      deduplication,
      unlockOnComplete: rawUnlockOnComplete,
      failParentOnFailure,
      _repeatKey,
      _repeatEpoch
    } = options || {};

    let deduplicationMode = "drop";
    let deduplicationDelay = null;
    let idempotencyKey = rawIdempotencyKey || null;
    let ttlSeconds = rawTtlSeconds ?? null;
    let unlockOnComplete = Boolean(rawUnlockOnComplete);

    if (deduplication !== undefined && deduplication !== null) {
      if (typeof deduplication !== "object" || Array.isArray(deduplication)) {
        throw new Error("deduplication must be an object");
      }
      if (!deduplication.key || typeof deduplication.key !== "string") {
        throw new Error("deduplication.key must be a non-empty string");
      }
      if (rawIdempotencyKey && rawIdempotencyKey !== deduplication.key) {
        throw new Error("Cannot specify conflicting idempotencyKey and deduplication.key");
      }
      idempotencyKey = deduplication.key;

      if (deduplication.mode !== undefined && deduplication.mode !== null) {
        if (!["drop", "debounce", "replace"].includes(deduplication.mode)) {
          throw new Error('deduplication.mode must be "drop", "debounce", or "replace"');
        }
        deduplicationMode = deduplication.mode;
      }

      if (deduplication.delay !== undefined && deduplication.delay !== null) {
        if (
          typeof deduplication.delay !== "number" ||
          !Number.isFinite(deduplication.delay) ||
          deduplication.delay < 0
        ) {
          throw new Error("deduplication.delay must be a non-negative number");
        }
        deduplicationDelay = deduplication.delay;
      }

      if (deduplication.ttlSeconds !== undefined && deduplication.ttlSeconds !== null) {
        ttlSeconds = deduplication.ttlSeconds;
      }

      if (deduplication.unlockOnComplete !== undefined) {
        unlockOnComplete = Boolean(deduplication.unlockOnComplete);
      }
    }

    if (ttlSeconds !== undefined && ttlSeconds !== null) {
      if (typeof ttlSeconds !== "number" || !Number.isInteger(ttlSeconds)) {
        throw new Error("ttlSeconds must be an integer");
      }
    }

    if (jobTimeout !== undefined && jobTimeout !== null) {
      if (typeof jobTimeout !== "number" || !Number.isFinite(jobTimeout) || jobTimeout <= 0) {
        throw new Error("jobTimeout must be a positive number");
      }
    }

    RetryManager.validateBackoffOptions({
      maxRetries,
      baseDelay,
      maxDelay,
      strategy,
      jitter,
      delays,
      backoff,
      fn
    });

    const priority = normalizePriority(rawPriority);
    const group = normalizeGroup(rawGroup);

    let normalizedDependsOn = null;
    if (dependsOn !== undefined && dependsOn !== null) {
      if (!Array.isArray(dependsOn)) {
        throw new Error("dependsOn must be an array of job IDs");
      }
      if (dependsOn.length > 0) {
        normalizedDependsOn = dependsOn.map((id) => {
          if (!id || (typeof id !== "string" && typeof id !== "number")) {
            throw new Error("Each dependency ID in dependsOn must be a non-empty string or number");
          }
          return String(id);
        });
      }
    }

    let resolvedRemoveOnComplete = this.removeOnComplete;
    if (options && "removeOnComplete" in options && options.removeOnComplete !== undefined) {
      resolvedRemoveOnComplete = JobStateManager.normalizeRetentionPolicy(options.removeOnComplete);
    }

    let resolvedRemoveOnFail = this.removeOnFail;
    if (options && "removeOnFail" in options && options.removeOnFail !== undefined) {
      resolvedRemoveOnFail = JobStateManager.normalizeRetentionPolicy(options.removeOnFail);
    }

    const delay =
      deduplicationMode === "debounce"
        ? deduplicationDelay ?? rawDelay
        : rawDelay;

    if (deduplicationMode === "debounce") {
      if (delay === undefined || delay === null || typeof delay !== "number" || !Number.isFinite(delay) || delay < 0) {
        throw new Error("debounce deduplication mode requires a non-negative delay");
      }
    }

    let isDelayed = false;
    let executeAt = null;

    if (delay !== undefined && delay !== null) {
      if (typeof delay !== "number" || !Number.isFinite(delay) || delay < 0) {
        throw new Error("delay must be a non-negative number");
      }
      isDelayed = true;
      executeAt = Date.now() + delay;
    }

    if (runAt !== undefined && runAt !== null) {
      if (rawDelay !== undefined && rawDelay !== null) {
        throw new Error("Cannot specify both delay and runAt");
      }
      const timestamp = toTimestampMs(runAt, "runAt");
      isDelayed = true;
      executeAt = timestamp;
    }

    const job = {
      id: randomUUID(),
      data,
      attempt: 0,
      stalledCount: 0,
      idempotencyKey: idempotencyKey || null,
      ttlSeconds: ttlSeconds ?? null,
      createdAt: Date.now()
    };

    if (priority !== null) {
      job.priority = priority;
    }

    if (group !== null) {
      job.group = group;
    }

    if (normalizedDependsOn) {
      job.dependsOn = normalizedDependsOn;
    }

    if (parentId) {
      job.parentId = String(parentId);
    }

    if (unlockOnComplete) {
      job.unlockOnComplete = true;
    }

    if (failParentOnFailure) {
      job.failParentOnFailure = true;
    }

    if (_repeatKey) {
      job.repeatKey = _repeatKey;
    }

    if (_repeatEpoch !== undefined && _repeatEpoch !== null) {
      job.repeatEpoch = _repeatEpoch;
    }

    if (resolvedRemoveOnComplete !== null && resolvedRemoveOnComplete !== undefined) {
      job.removeOnComplete = resolvedRemoveOnComplete;
    }

    if (resolvedRemoveOnFail !== null && resolvedRemoveOnFail !== undefined) {
      job.removeOnFail = resolvedRemoveOnFail;
    }

    if (jobTimeout !== undefined && jobTimeout !== null) {
      job.jobTimeout = jobTimeout;
    }

    if (maxRetries !== undefined && maxRetries !== null) {
      job.maxRetries = maxRetries;
    }

    if (baseDelay !== undefined && baseDelay !== null) {
      job.baseDelay = baseDelay;
    }

    if (maxDelay !== undefined && maxDelay !== null) {
      job.maxDelay = maxDelay;
    }

    if (strategy !== undefined && strategy !== null) {
      job.strategy = strategy;
    }

    if (jitter !== undefined && jitter !== null) {
      job.jitter = jitter;
    }

    if (delays !== undefined && delays !== null) {
      job.backoff = { ...(job.backoff || {}), delays };
    }

    if (backoff !== undefined && backoff !== null) {
      if (typeof backoff === "function") {
        job.backoff = { ...(job.backoff || {}), strategy: "custom" };
        this.customJobBackoffFns.set(job.id, backoff);
      } else if (typeof backoff === "string") {
        job.backoff = { ...(job.backoff || {}), strategy: backoff };
      } else if (typeof backoff === "object") {
        const { fn: customFn, ...serializableBackoff } = backoff;
        job.backoff = { ...(job.backoff || {}), ...serializableBackoff };
        if (typeof customFn === "function") {
          this.customJobBackoffFns.set(job.id, customFn);
        }
      }
    }

    if (typeof fn === "function") {
      this.customJobBackoffFns.set(job.id, fn);
    }

    if (delay !== undefined && delay !== null) {
      job.delay = delay;
    }

    if (runAt !== undefined && runAt !== null) {
      job.runAt = executeAt;
    }

    return {
      job,
      isDelayed,
      executeAt,
      delayMs: delay ?? 0,
      priority,
      group,
      dependsOn: normalizedDependsOn,
      idempotencyKey: idempotencyKey || null,
      ttlSeconds: ttlSeconds ?? null,
      deduplicationMode,
      unlockOnComplete,
      removeOnComplete: resolvedRemoveOnComplete,
      removeOnFail: resolvedRemoveOnFail
    };
  }

  /**
   * Computes dispatch mode & score/priority for dependency and replace scripts.
   */
  _resolveDispatchTarget(prepared) {
    if (prepared.isDelayed) {
      return { mode: "delayed", scoreOrPriority: prepared.executeAt, groupId: null };
    }
    if (prepared.group) {
      return {
        mode: "group",
        scoreOrPriority: prepared.priority ?? 5,
        groupId: prepared.group
      };
    }
    if (prepared.priority !== null && prepared.priority !== undefined) {
      return { mode: "priority", scoreOrPriority: prepared.priority, groupId: null };
    }
    return { mode: "main", scoreOrPriority: 5, groupId: null };
  }

  /**
   * Normalizes and validates repeatable job configuration.
   */
  _prepareRepeat(data, options) {
    const repeat = options.repeat;
    if (!repeat || typeof repeat !== "object" || Array.isArray(repeat)) {
      throw new Error("repeat must be an object with 'every' or 'cron'");
    }

    const { every, cron, key, limit, startDate, endDate, immediately, tz } = repeat;
    const hasEvery = every !== undefined && every !== null;
    const hasCron = cron !== undefined && cron !== null;

    if (hasEvery === hasCron) {
      throw new Error("repeat must specify exactly one of 'every' or 'cron'");
    }

    if (hasEvery && (typeof every !== "number" || !Number.isFinite(every) || every <= 0)) {
      throw new Error("repeat.every must be a positive number in milliseconds");
    }

    if (hasCron) {
      parseCron(cron);
    }

    if (limit !== undefined && limit !== null) {
      if (typeof limit !== "number" || !Number.isInteger(limit) || limit < 1) {
        throw new Error("repeat.limit must be a positive integer");
      }
    }

    const startMs = toTimestampMs(startDate, "repeat.startDate");
    const endMs = toTimestampMs(endDate, "repeat.endDate");

    const repeatKey =
      key && typeof key === "string"
        ? key
        : createHash("sha256")
            .update(JSON.stringify({ data, every: every ?? null, cron: cron ?? null, tz: tz ?? null }))
            .digest("hex")
            .slice(0, 16);

    const now = Date.now();
    let firstEpoch;
    if (immediately) {
      firstEpoch = startMs ? Math.max(now, startMs) : now;
    } else if (hasEvery) {
      firstEpoch = startMs ? Math.max(now, startMs) : now + every;
    } else {
      const ref = startMs ? Math.max(now, startMs - 1) : now;
      firstEpoch = getNextCronTimestamp(cron, ref, { tz });
    }

    const { repeat: _ignored, ...baseOpts } = options;
    const ttlSeconds =
      repeat.ttlSeconds ??
      options.ttlSeconds ??
      Math.max(60, Math.ceil(((every || 60000) * 2) / 1000));

    return {
      repeatKey,
      firstEpoch,
      ttlSeconds,
      endMs,
      baseOpts,
      spec: {
        repeatKey,
        data,
        options: baseOpts,
        every: hasEvery ? every : null,
        cron: hasCron ? cron : null,
        tz: tz || null,
        limit: limit ?? null,
        endDate: endMs,
        ttlSeconds,
        count: 1
      }
    };
  }

  /**
   * Enqueue a new job atomically in a single Redis round-trip.
   */
  async enqueue(data, options = {}) {
    if (options && options.repeat !== undefined && options.repeat !== null) {
      const rep = this._prepareRepeat(data, options);
      if (rep.endMs !== null && rep.firstEpoch > rep.endMs) {
        return null;
      }
      await this.producer.hset(this.repeatsKey, rep.repeatKey, JSON.stringify(rep.spec));
      return await this.enqueue(data, {
        ...rep.baseOpts,
        runAt: rep.firstEpoch,
        idempotencyKey: `repeat:${rep.repeatKey}:${rep.firstEpoch}`,
        ttlSeconds: rep.ttlSeconds,
        _repeatKey: rep.repeatKey,
        _repeatEpoch: rep.firstEpoch
      });
    }

    const prepared = this._prepareJob(data, options);
    const {
      job,
      isDelayed,
      executeAt,
      delayMs,
      priority,
      group,
      dependsOn,
      idempotencyKey,
      ttlSeconds,
      deduplicationMode
    } = prepared;

    if (dependsOn && dependsOn.length > 0) {
      const { mode, scoreOrPriority, groupId } = this._resolveDispatchTarget(prepared);
      const { mode: finalMode } = await this.idempotencyManager.enqueueWithDependencies(
        job,
        dependsOn,
        mode,
        scoreOrPriority,
        groupId,
        options
      );
      if (finalMode === "delayed" && executeAt !== null) {
        await this._notifyDelayedScheduled(executeAt);
      }
      return job.id;
    }

    if (deduplicationMode === "debounce") {
      const { action, jobId } = await this.idempotencyManager.debounceEnqueue(
        idempotencyKey,
        job,
        executeAt,
        delayMs,
        ttlSeconds,
        options
      );
      if (jobId !== job.id) {
        this.customJobBackoffFns.delete(job.id);
      }
      if (action === "created" || action === "debounced") {
        await this._notifyDelayedScheduled(executeAt);
      }
      return jobId;
    }

    if (deduplicationMode === "replace") {
      const { mode, scoreOrPriority, groupId } = this._resolveDispatchTarget(prepared);
      const { jobId } = await this.idempotencyManager.replaceEnqueue(
        idempotencyKey,
        job,
        mode,
        scoreOrPriority,
        groupId,
        ttlSeconds,
        options
      );
      if (jobId !== job.id) {
        this.customJobBackoffFns.delete(job.id);
      } else if (isDelayed && executeAt !== null) {
        await this._notifyDelayedScheduled(executeAt);
      }
      return jobId;
    }

    if (isDelayed) {
      if (!idempotencyKey) {
        await this.idempotencyManager.enqueueDelayed(
          this.delayedQueueKey,
          job,
          executeAt,
          options
        );
        await this._notifyDelayedScheduled(executeAt);
        return job.id;
      }

      const finalJobId = await this.idempotencyManager.registerAndEnqueueDelayed(
        this.delayedQueueKey,
        idempotencyKey,
        job,
        executeAt,
        ttlSeconds,
        options
      );

      if (finalJobId !== job.id) {
        this.customJobBackoffFns.delete(job.id);
      } else {
        await this._notifyDelayedScheduled(executeAt);
      }

      return finalJobId;
    }

    if (group !== null) {
      const effPriority = priority ?? 5;
      if (!idempotencyKey) {
        await this.idempotencyManager.enqueueGroup(job, group, effPriority, options);
        return job.id;
      }
      const finalJobId = await this.idempotencyManager.registerAndEnqueueGroup(
        idempotencyKey,
        job,
        group,
        effPriority,
        ttlSeconds,
        options
      );
      if (finalJobId !== job.id) {
        this.customJobBackoffFns.delete(job.id);
      }
      return finalJobId;
    }

    if (priority !== null) {
      if (!idempotencyKey) {
        await this.idempotencyManager.enqueuePriority(job, priority, options);
        return job.id;
      }
      const finalJobId = await this.idempotencyManager.registerAndEnqueuePriority(
        idempotencyKey,
        job,
        priority,
        ttlSeconds,
        options
      );
      if (finalJobId !== job.id) {
        this.customJobBackoffFns.delete(job.id);
      }
      return finalJobId;
    }

    if (!idempotencyKey) {
      await this.idempotencyManager.enqueue(this.mainQueueKey, job, options);
      return job.id;
    }

    const finalJobId = await this.idempotencyManager.registerAndEnqueue(
      this.mainQueueKey,
      idempotencyKey,
      job,
      ttlSeconds,
      options
    );

    if (finalJobId !== job.id) {
      this.customJobBackoffFns.delete(job.id);
    }

    return finalJobId;
  }

  /**
   * High-throughput batch enqueuing using an ioredis pipeline of atomic single-command enqueues.
   */
  async enqueueMany(jobs, defaultOptions = {}) {
    if (!Array.isArray(jobs)) {
      throw new Error("jobs must be an array");
    }

    if (jobs.length === 0) {
      return [];
    }

    const defOpts =
      defaultOptions && typeof defaultOptions === "object" && !Array.isArray(defaultOptions)
        ? defaultOptions
        : {};

    const prepared = [];
    for (const item of jobs) {
      let data;
      let itemOptions = {};

      if (item && typeof item === "object" && !Array.isArray(item) && "data" in item) {
        data = item.data;
        const { data: _, options: itemOpts, opts: itemOpts2, ...directOpts } = item;
        const safeOpts =
          itemOpts && typeof itemOpts === "object" && !Array.isArray(itemOpts)
            ? itemOpts
            : {};
        const safeOpts2 =
          itemOpts2 && typeof itemOpts2 === "object" && !Array.isArray(itemOpts2)
            ? itemOpts2
            : {};
        itemOptions = Object.assign({}, directOpts, safeOpts2, safeOpts);
      } else {
        data = item;
      }

      const mergedOptions = Object.assign({}, defOpts, itemOptions);
      prepared.push(this._prepareJob(data, mergedOptions));
    }

    const pipeline = this.producer.pipeline();

    for (const item of prepared) {
      const { job, isDelayed, executeAt, priority, group, idempotencyKey, ttlSeconds } = item;

      if (isDelayed) {
        if (!idempotencyKey) {
          this.idempotencyManager.appendEnqueueDelayed(
            pipeline,
            this.delayedQueueKey,
            job,
            executeAt,
            item
          );
        } else {
          this.idempotencyManager.appendRegisterAndEnqueueDelayed(
            pipeline,
            this.delayedQueueKey,
            idempotencyKey,
            job,
            executeAt,
            ttlSeconds,
            item
          );
        }
      } else if (group !== null) {
        const effPriority = priority ?? 5;
        if (!idempotencyKey) {
          this.idempotencyManager.appendEnqueueGroup(pipeline, job, group, effPriority, item);
        } else {
          this.idempotencyManager.appendRegisterAndEnqueueGroup(
            pipeline,
            idempotencyKey,
            job,
            group,
            effPriority,
            ttlSeconds,
            item
          );
        }
      } else if (priority !== null) {
        if (!idempotencyKey) {
          this.idempotencyManager.appendEnqueuePriority(pipeline, job, priority, item);
        } else {
          this.idempotencyManager.appendRegisterAndEnqueuePriority(
            pipeline,
            idempotencyKey,
            job,
            priority,
            ttlSeconds,
            item
          );
        }
      } else {
        if (!idempotencyKey) {
          this.idempotencyManager.appendEnqueue(
            pipeline,
            this.mainQueueKey,
            job,
            item
          );
        } else {
          this.idempotencyManager.appendRegisterAndEnqueue(
            pipeline,
            this.mainQueueKey,
            idempotencyKey,
            job,
            ttlSeconds,
            item
          );
        }
      }
    }

    const results = await pipeline.exec();

    if (!results) {
      throw new Error("Pipeline execution failed: no results returned");
    }

    const jobIds = [];
    let earliestDelayedAt = null;

    for (let i = 0; i < prepared.length; i++) {
      const [enqErr, enqRes] = results[i];
      if (enqErr) {
        throw enqErr;
      }

      const item = prepared[i];
      const finalId = item.idempotencyKey ? enqRes || item.job.id : item.job.id;

      if (item.idempotencyKey && finalId !== item.job.id) {
        this.customJobBackoffFns.delete(item.job.id);
      } else if (item.isDelayed && item.executeAt !== null) {
        if (earliestDelayedAt === null || item.executeAt < earliestDelayedAt) {
          earliestDelayedAt = item.executeAt;
        }
      }

      jobIds.push(finalId);
    }

    if (earliestDelayedAt !== null) {
      await this._notifyDelayedScheduled(earliestDelayedAt);
    }

    return jobIds;
  }

  /**
   * Atomically enqueues a parent-child DAG flow where parents wait in
   * "waiting-children" until all their children complete.
   */
  async enqueueFlow(flowSpec) {
    if (!flowSpec || typeof flowSpec !== "object" || Array.isArray(flowSpec)) {
      throw new Error("flowSpec must be a flow object with data and optional children");
    }

    const parents = [];
    const leaves = [];

    const buildNode = (spec, parentId = null) => {
      if (!spec || typeof spec !== "object" || !("data" in spec)) {
        throw new Error("Each flow node must be an object with a 'data' property");
      }

      const { data, children, options: specOpts, opts: specOpts2, ...directOpts } = spec;
      const mergedOpts = Object.assign(
        {},
        directOpts,
        specOpts2 && typeof specOpts2 === "object" ? specOpts2 : {},
        specOpts && typeof specOpts === "object" ? specOpts : {}
      );
      if (parentId) {
        mergedOpts.parentId = parentId;
      }

      const prepared = this._prepareJob(data, mergedOpts);
      const childNodes = Array.isArray(children) ? children : [];
      const childResults = [];

      if (childNodes.length > 0) {
        const depIds = [];
        for (const childSpec of childNodes) {
          const childNode = buildNode(childSpec, prepared.job.id);
          depIds.push(childNode.id);
          childResults.push(childNode);
        }
        prepared.flowDeps = Array.from(
          new Set([...(prepared.dependsOn || []), ...depIds])
        );
        prepared.job.dependsOn = prepared.flowDeps;
        parents.push(prepared);
      } else if (prepared.dependsOn && prepared.dependsOn.length > 0) {
        prepared.flowDeps = prepared.dependsOn;
        parents.push(prepared);
      } else {
        leaves.push(prepared);
      }

      return {
        id: prepared.job.id,
        jobId: prepared.job.id,
        children: childResults
      };
    };

    const tree = buildNode(flowSpec);
    const pipeline = this.producer.pipeline();

    // Register all parent nodes FIRST so dependents sets exist before leaves can execute.
    for (const parent of parents) {
      const { mode, scoreOrPriority, groupId } = this._resolveDispatchTarget(parent);
      this.idempotencyManager.appendEnqueueWithDependencies(
        pipeline,
        parent.job,
        parent.flowDeps,
        mode,
        scoreOrPriority,
        groupId,
        parent
      );
    }

    let earliestDelayedAt = null;
    for (const leaf of leaves) {
      const { job, isDelayed, executeAt, priority, group, idempotencyKey, ttlSeconds } = leaf;
      if (isDelayed) {
        if (earliestDelayedAt === null || executeAt < earliestDelayedAt) {
          earliestDelayedAt = executeAt;
        }
        if (!idempotencyKey) {
          this.idempotencyManager.appendEnqueueDelayed(
            pipeline,
            this.delayedQueueKey,
            job,
            executeAt,
            leaf
          );
        } else {
          this.idempotencyManager.appendRegisterAndEnqueueDelayed(
            pipeline,
            this.delayedQueueKey,
            idempotencyKey,
            job,
            executeAt,
            ttlSeconds,
            leaf
          );
        }
      } else if (group !== null) {
        const effPriority = priority ?? 5;
        if (!idempotencyKey) {
          this.idempotencyManager.appendEnqueueGroup(pipeline, job, group, effPriority, leaf);
        } else {
          this.idempotencyManager.appendRegisterAndEnqueueGroup(
            pipeline,
            idempotencyKey,
            job,
            group,
            effPriority,
            ttlSeconds,
            leaf
          );
        }
      } else if (priority !== null) {
        if (!idempotencyKey) {
          this.idempotencyManager.appendEnqueuePriority(pipeline, job, priority, leaf);
        } else {
          this.idempotencyManager.appendRegisterAndEnqueuePriority(
            pipeline,
            idempotencyKey,
            job,
            priority,
            ttlSeconds,
            leaf
          );
        }
      } else {
        if (!idempotencyKey) {
          this.idempotencyManager.appendEnqueue(pipeline, this.mainQueueKey, job, leaf);
        } else {
          this.idempotencyManager.appendRegisterAndEnqueue(
            pipeline,
            this.mainQueueKey,
            idempotencyKey,
            job,
            ttlSeconds,
            leaf
          );
        }
      }
    }

    const results = await pipeline.exec();
    if (!results) {
      throw new Error("Pipeline execution failed: no results returned");
    }
    for (const [err] of results) {
      if (err) throw err;
    }

    if (earliestDelayedAt !== null) {
      await this._notifyDelayedScheduled(earliestDelayedAt);
    }

    return tree;
  }

  /**
   * Sleeps for up to ms milliseconds, resolving early if stop() is called.
   */
  _sleepWithStop(ms) {
    if (!this.isRunning || ms <= 0) {
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      let timer = null;
      const done = () => {
        if (timer) {
          clearTimeout(timer);
          timer = null;
        }
        resolve();
      };
      timer = setTimeout(done, ms);
      if (timer.unref) {
        timer.unref();
      }
      if (this._stopSignalPromise) {
        this._stopSignalPromise.then(done);
      }
    });
  }

  /**
   * Starts the adaptive delayed scheduler and stalled-job recovery scheduler.
   */
  _startSchedulers() {
    if (this.retryScheduler) {
      clearTimeout(this.retryScheduler);
      this.retryScheduler = null;
    }

    const scheduleNextDelayedCheck = (nextExecuteAt) => {
      if (!this.isRunning) {
        return;
      }
      if (this.retryScheduler) {
        clearTimeout(this.retryScheduler);
        this.retryScheduler = null;
      }

      const maxPoll = this._isPubSubActive
        ? this.maxDelayedPollInterval
        : Math.min(100, this.maxDelayedPollInterval);

      let effectiveNext = nextExecuteAt;
      if (this._pendingEarlyWakeAt !== null) {
        effectiveNext =
          effectiveNext === null || effectiveNext === undefined
            ? this._pendingEarlyWakeAt
            : Math.min(effectiveNext, this._pendingEarlyWakeAt);
        this._pendingEarlyWakeAt = null;
      }

      let delayMs;
      if (effectiveNext === null || effectiveNext === undefined) {
        delayMs = maxPoll;
      } else {
        delayMs = Math.max(0, Math.min(effectiveNext - Date.now(), maxPoll));
      }

      this._nextDelayedWakeAt = Date.now() + delayMs;
      this.retryScheduler = setTimeout(promoteRetries, delayMs);
      if (this.retryScheduler.unref) {
        this.retryScheduler.unref();
      }
    };

    const promoteRetries = async () => {
      if (!this.isRunning) {
        return;
      }

      let nextExecuteAt = null;
      this.retrySchedulerTask = (async () => {
        try {
          await this._controlSubscriberPromise;
          if (!this.isRunning) return;
          const meta = await this.retryManager.promoteDueRetriesWithMeta();
          nextExecuteAt = meta.nextExecuteAt;
        } catch (error) {
          if (this.isRunning) {
            console.error("Retry scheduler encountered an error:", error);
          }
        }
      })();

      try {
        await this.retrySchedulerTask;
      } finally {
        this.retrySchedulerTask = null;
        if (this.isRunning) {
          scheduleNextDelayedCheck(nextExecuteAt);
        }
      }
    };

    this._promoteRetriesFn = promoteRetries;
    this.retryScheduler = setTimeout(promoteRetries, 0);

    if (this.stalledScheduler) {
      clearTimeout(this.stalledScheduler);
      this.stalledScheduler = null;
    }

    const promoteStalled = async () => {
      if (!this.isRunning) {
        return;
      }

      this.stalledSchedulerTask = (async () => {
        try {
          await this.stalledJobManager.recoverStalledJobs();
        } catch (error) {
          if (this.isRunning) {
            console.error("Stalled job scheduler encountered an error:", error);
          }
        }
      })();

      try {
        await this.stalledSchedulerTask;
      } finally {
        this.stalledSchedulerTask = null;

        if (this.isRunning) {
          this.stalledScheduler = setTimeout(
            promoteStalled,
            this.stalledJobManager.stalledInterval
          );
          if (this.stalledScheduler.unref) {
            this.stalledScheduler.unref();
          }
        }
      }
    };

    this.stalledScheduler = setTimeout(promoteStalled, 0);
  }

  /**
   * Attaches live job helper methods (updateProgress, log, getChildrenValues).
   */
  _attachJobMethods(job) {
    job.updateProgress = async (progress) => {
      try {
        await this.jobStateManager.updateProgress(job.id, progress);
        job.progress = progress;
        this._safeEmit("progress", job, progress);
      } catch (err) {
        this._safeEmit("error", err);
        throw err;
      }
    };

    job.log = async (message) => {
      try {
        const msgStr =
          typeof message === "string"
            ? message
            : JobStateManager.safeStringify(message) || String(message);
        await this.jobStateManager.addJobLog(job.id, msgStr, this.maxLogEntries);
        if (!Array.isArray(job.logs)) {
          job.logs = [];
        }
        job.logs.push(msgStr);
        if (job.logs.length > this.maxLogEntries) {
          job.logs = job.logs.slice(-this.maxLogEntries);
        }
        this._safeEmit("log", job, msgStr);
      } catch (err) {
        this._safeEmit("error", err);
        throw err;
      }
    };

    job.getChildrenValues = async () => {
      return await this.jobStateManager.getChildrenValues(job.id);
    };
  }

  /**
   * Hydrates one or more dequeued entries in a single Redis pipeline.
   */
  async _hydrateDequeuedJobs(entries) {
    if (!entries || entries.length === 0) {
      return [];
    }

    const legacySlots = [];
    const idSlots = [];

    for (let i = 0; i < entries.length; i++) {
      const entry = entries[i];
      const trimmed = typeof entry === "string" ? entry.trimStart() : "";
      if (trimmed.startsWith("{")) {
        try {
          const parsed = JSON.parse(entry);
          if (parsed && typeof parsed === "object" && parsed.id) {
            legacySlots.push({ idx: i, entry, job: parsed });
            continue;
          }
        } catch {
          // treat invalid JSON as missing
        }
        legacySlots.push({ idx: i, entry, job: null });
      } else {
        idSlots.push({ idx: i, entry, jobId: String(entry) });
      }
    }

    const hydrated = new Array(entries.length).fill(null);

    if (legacySlots.length > 0) {
      for (const slot of legacySlots) {
        if (!slot.job) continue;
        const meta = await this.stalledJobManager.getStalledMetadata(slot.job.id);
        if (meta) {
          slot.job.stalledCount = meta.stalledCount;
          slot.job.lastStalledAt = meta.lastStalledAt;
          if (meta.attempt !== undefined) {
            slot.job.attempt = meta.attempt;
          }
        } else {
          slot.job.stalledCount = slot.job.stalledCount || 0;
        }
        hydrated[slot.idx] = slot.job;
      }
    }

    if (idSlots.length > 0) {
      const pipeline = this.producer.pipeline();
      for (const slot of idSlots) {
        pipeline.hgetall(this.jobStateManager.jobKey(slot.jobId));
        pipeline.hget(this.stalledJobManager.stalledMetaKey, slot.jobId);
      }
      const results = await pipeline.exec();
      if (results) {
        for (let i = 0; i < idSlots.length; i++) {
          const slot = idSlots[i];
          const [hashErr, rawHash] = results[i * 2] || [];
          const [metaErr, rawMeta] = results[i * 2 + 1] || [];

          if (hashErr || !rawHash || Object.keys(rawHash).length === 0 || !rawHash.id) {
            continue;
          }

          const job = this.jobStateManager.deserializeJobHash(rawHash);
          if (!job) continue;

          if (!metaErr && rawMeta) {
            try {
              const meta = JSON.parse(rawMeta);
              if (meta) {
                job.stalledCount = meta.stalledCount;
                job.lastStalledAt = meta.lastStalledAt;
                if (meta.attempt !== undefined) {
                  job.attempt = meta.attempt;
                }
              }
            } catch {
              // ignore malformed metadata
            }
          } else {
            job.stalledCount = job.stalledCount || 0;
          }

          hydrated[slot.idx] = job;
        }
      }
    }

    return hydrated;
  }

  /**
   * Schedules the next occurrence of a repeatable/cron job using a deterministic idempotencyKey.
   */
  async _scheduleNextRepeat(job) {
    if (!job || !job.repeatKey || job.attempt !== 0 || job.stalledCount) {
      return;
    }

    try {
      const rawSpec = await this.producer.hget(this.repeatsKey, job.repeatKey);
      if (!rawSpec) {
        return;
      }

      const spec = JSON.parse(rawSpec);
      const nextCount = (spec.count || 1) + 1;
      if (spec.limit && nextCount > spec.limit) {
        await this.producer.hdel(this.repeatsKey, job.repeatKey);
        return;
      }

      const now = Date.now();
      let nextEpoch;
      if (spec.every) {
        nextEpoch = (job.repeatEpoch || now) + spec.every;
        if (nextEpoch <= now) {
          nextEpoch = now + spec.every;
        }
      } else if (spec.cron) {
        const ref = Math.max(now, job.repeatEpoch || now);
        nextEpoch = getNextCronTimestamp(spec.cron, ref, { tz: spec.tz });
      } else {
        return;
      }

      if (spec.endDate && nextEpoch > spec.endDate) {
        await this.producer.hdel(this.repeatsKey, job.repeatKey);
        return;
      }

      spec.count = nextCount;
      await this.producer.hset(this.repeatsKey, job.repeatKey, JSON.stringify(spec));

      await this.enqueue(spec.data, {
        ...(spec.options || {}),
        runAt: nextEpoch,
        idempotencyKey: `repeat:${job.repeatKey}:${nextEpoch}`,
        ttlSeconds: spec.ttlSeconds,
        _repeatKey: job.repeatKey,
        _repeatEpoch: nextEpoch
      });
    } catch (err) {
      this._safeEmit("error", err);
    }
  }

  /**
   * Marks a job as completed, handles unlockOnComplete, repeat scheduling, and parent dependencies.
   */
  async _settleJobCompleted(job, result) {
    job.state = "completed";
    job.result = result;
    job.returnValue = result;
    job.completedAt = Date.now();
    this.customJobBackoffFns.delete(job.id);

    await this.jobStateManager.transitionToCompleted(
      job.id,
      result,
      job.removeOnComplete
    );

    if (job.unlockOnComplete && job.idempotencyKey) {
      await this.idempotencyManager.releaseIdempotencyKey(job.idempotencyKey, job.id);
    }

    const unblocked = await this.idempotencyManager.completeChildDependencies(job.id, result);
    for (const parent of unblocked) {
      if (parent.status === 2 && parent.executeAt !== null) {
        await this._notifyDelayedScheduled(parent.executeAt);
      }
    }

    if (job.repeatKey) {
      await this._scheduleNextRepeat(job);
    }

    this._safeEmit("completed", job, result);
  }

  /**
   * Marks a job as cancelled without triggering retries or DLQ.
   */
  async _settleJobCancelled(job) {
    job.state = "cancelled";
    job.isCancelled = true;
    job.cancelledAt = Date.now();
    this.customJobBackoffFns.delete(job.id);
    await this.jobStateManager.transitionToCancelled(job.id, job.cancellationReason);
    if (job.idempotencyKey) {
      await this.idempotencyManager.releaseIdempotencyKey(job.idempotencyKey, job.id);
    }
    this._safeEmit("cancelled", job);
  }

  /**
   * Start processing jobs.
   */
  async process(handler, options = {}) {
    if (typeof handler !== "function") {
      throw new Error("A handler function must be provided to process()");
    }

    const { concurrency = 1, jobTimeout = null, timeoutGracePeriod } = options;

    if (!Number.isInteger(concurrency) || concurrency < 1) {
      throw new Error("Concurrency must be a positive integer");
    }

    if (jobTimeout !== undefined && jobTimeout !== null) {
      if (typeof jobTimeout !== "number" || !Number.isFinite(jobTimeout) || jobTimeout <= 0) {
        throw new Error("jobTimeout must be a positive number");
      }
    }

    if (timeoutGracePeriod !== undefined && timeoutGracePeriod !== null) {
      if (
        typeof timeoutGracePeriod !== "number" ||
        !Number.isFinite(timeoutGracePeriod) ||
        timeoutGracePeriod < 0
      ) {
        throw new Error("timeoutGracePeriod must be a non-negative number");
      }
    }

    const effectiveRateLimiter =
      options.rateLimiter !== undefined
        ? validateRateLimiter(options.rateLimiter)
        : this.rateLimiter;

    RetryManager.validateBackoffOptions(options);

    if (this.isRunning) {
      throw new Error("Queue is already processing");
    }

    this.isRunning = true;
    this.workerCount = concurrency;
    this.activeJobs = new Set();
    this._activeAbortControllers = new Set();
    this._activeJobEntries = new Map();
    this._stopSignalPromise = new Promise((resolve) => {
      this._stopSignalResolve = resolve;
    });

    this._controlSubscriberPromise = this._startControlSubscriber();
    this._startSchedulers();

    const executeJob = async (job, abortController) => {
      if (this.customJobBackoffFns.has(job.id)) {
        job._customBackoffFn = this.customJobBackoffFns.get(job.id);
      }

      let shouldProceed = true;

      // Apply idempotency only on the first attempt if it hasn't stalled.
      if (job.attempt === 0 && !job.stalledCount) {
        shouldProceed =
          await this.idempotencyManager.shouldProcess(
            job.idempotencyKey,
            job.ttlSeconds,
            job.id
          );
      }

      if (!shouldProceed) {
        return;
      }

      const timeoutMs =
        job.jobTimeout ??
        options.jobTimeout ??
        this.jobTimeout ??
        null;

      const gracePeriodMs =
        options.timeoutGracePeriod ?? this.timeoutGracePeriod;

      let settled = false;

      if (!timeoutMs || timeoutMs <= 0) {
        try {
          const result = await handler(job);
          if (job.isCancelled) {
            settled = true;
            await this._settleJobCancelled(job);
          } else if (!job.isLeaseLost && !settled) {
            settled = true;
            await this._settleJobCompleted(job, result);
          }
        } catch (error) {
          if (job.isCancelled) {
            settled = true;
            await this._settleJobCancelled(job);
          } else if (!job.isLeaseLost && !settled) {
            settled = true;
            job.state = "failed";
            job.failedAt = Date.now();
            job.failureReason =
              error?.message || (typeof error === "string" ? error : "Unknown error");
            this._safeEmit("failed", job, error);
            await this.retryManager.handleFailure(job, error, options);
          }
        }
        return;
      }

      let timeoutTimer = null;
      let timedOut = false;
      job.isTimedOut = false;

      let handlerPromise;
      try {
        handlerPromise = Promise.resolve().then(() => handler(job));
      } catch (syncError) {
        handlerPromise = Promise.reject(syncError);
      }

      // Prevent unhandled rejections on late handler rejection
      handlerPromise.catch(() => {});

      const timeoutPromise = new Promise((_, reject) => {
        timeoutTimer = setTimeout(() => {
          timedOut = true;
          job.isTimedOut = true;
          const timeoutErr = new JobTimeoutError(
            `Job execution timed out after ${timeoutMs}ms`,
            timeoutMs
          );
          if (abortController && !abortController.signal.aborted) {
            abortController.abort(timeoutErr);
          }
          reject(timeoutErr);
        }, timeoutMs);
      });

      try {
        const result = await Promise.race([handlerPromise, timeoutPromise]);
        if (job.isCancelled) {
          settled = true;
          await this._settleJobCancelled(job);
        } else if (!job.isLeaseLost && !timedOut && !settled) {
          settled = true;
          await this._settleJobCompleted(job, result);
        }
      } catch (error) {
        if (job.isCancelled) {
          settled = true;
          await this._settleJobCancelled(job);
          return;
        }

        if (!job.isLeaseLost && !settled) {
          settled = true;
          job.state = "failed";
          job.failedAt = Date.now();
          job.failureReason =
            error?.message || (typeof error === "string" ? error : "Unknown error");
          this._safeEmit("failed", job, error);
        }

        if (timedOut && gracePeriodMs > 0) {
          let graceTimer = null;
          try {
            await Promise.race([
              handlerPromise,
              new Promise((resolve) => {
                graceTimer = setTimeout(resolve, gracePeriodMs);
                if (graceTimer.unref) {
                  graceTimer.unref();
                }
              })
            ]).catch(() => {});
          } finally {
            if (graceTimer) {
              clearTimeout(graceTimer);
              graceTimer = null;
            }
          }
        }

        if (!job.isLeaseLost && !job.isCancelled) {
          await this.retryManager.handleFailure(job, error, options);
        }
      } finally {
        if (timeoutTimer) {
          clearTimeout(timeoutTimer);
          timeoutTimer = null;
        }

        this.stalledJobManager.stopHeartbeat(job.id);
      }
    };

    const runFetcher = async () => {
      await this._controlSubscriberPromise;

      while (this.isRunning) {
        if (this.activeJobs.size >= concurrency) {
          await Promise.race([
            ...Array.from(this.activeJobs),
            this._stopSignalPromise
          ]);
          continue;
        }

        if (this._isLocallyPaused) {
          await this._waitForResume();
          continue;
        }

        try {
          const dequeued = await this.stalledJobManager.dequeueBatch({
            batchSize: 1,
            rateLimiter: effectiveRateLimiter,
            uniqueNonce: randomUUID()
          });

          if (!this.isRunning) {
            if (dequeued.status === "jobs" && dequeued.jobs.length > 0) {
              await execLua(
                this.producer,
                "rqRollbackPausedJob",
                ROLLBACK_PAUSED_JOB_SPEC,
                [this.activeQueueKey, this.mainQueueKey],
                [dequeued.jobs[0]]
              ).catch(() => {});
            }
            break;
          }

          if (dequeued.status === "rate_limited") {
            this._safeEmit("rateLimited", { scope: "queue", waitMs: dequeued.waitMs });
            await this._sleepWithStop(Math.min(dequeued.waitMs, 1000));
            continue;
          }

          if (dequeued.status === "empty" || dequeued.jobs.length === 0) {
            await this.stalledJobManager.waitForNotification(this.consumer, 1);
            continue;
          }

          const dequeuedEntry = dequeued.jobs[0];

          if (this._isLocallyPaused) {
            try {
              await execLua(
                this.producer,
                "rqRollbackPausedJob",
                ROLLBACK_PAUSED_JOB_SPEC,
                [this.activeQueueKey, this.mainQueueKey],
                [dequeuedEntry]
              );
            } catch (err) {
              this._safeEmit("error", err);
            }
            await this._waitForResume();
            continue;
          }

          const hydratedList = await this._hydrateDequeuedJobs([dequeuedEntry]);
          const job = hydratedList[0];
          if (!job) {
            await this.stalledJobManager.removeFromActive(dequeuedEntry);
            continue;
          }

          // Keyed rate limiter check before acquiring lock / starting execution
          if (effectiveRateLimiter && effectiveRateLimiter.groupKey) {
            const rlGroupVal = await effectiveRateLimiter.groupKey(job);
            if (rlGroupVal !== undefined && rlGroupVal !== null && rlGroupVal !== "") {
              const rlRes = await this.stalledJobManager.checkAndDeferKeyedRateLimit(
                job.id,
                String(rlGroupVal),
                effectiveRateLimiter.max,
                effectiveRateLimiter.duration,
                `${job.id}:${randomUUID()}`
              );
              if (!rlRes.allowed) {
                await this._notifyDelayedScheduled(rlRes.executeAt);
                this._safeEmit("rateLimited", {
                  scope: "key",
                  key: String(rlGroupVal),
                  job,
                  waitMs: rlRes.waitMs
                });
                continue;
              }
            }
          }

          const lockToken = randomUUID();
          job.lockToken = lockToken;

          const abortController = new AbortController();
          job.signal = abortController.signal;
          job.isLeaseLost = false;
          job.isCancelled = false;

          const startedAt = Date.now();
          const jobKey = this.jobStateManager.jobKey(job.id);
          const initPipeline = this.producer.pipeline();
          initPipeline.hset(this.stalledJobManager.tokensKey, job.id, lockToken);
          initPipeline.zadd(
            this.stalledJobManager.locksKey,
            startedAt + this.stalledJobManager.lockDuration,
            job.id
          );
          initPipeline.hset(jobKey, {
            state: "active",
            startedAt: String(startedAt),
            attempt: String(job.attempt)
          });
          initPipeline.persist(jobKey);
          await initPipeline.exec();

          job.state = "active";
          job.progress = job.progress !== undefined ? job.progress : 0;
          job.startedAt = startedAt;

          this._attachJobMethods(job);
          this._activeAbortControllers.add(abortController);
          this._activeJobEntries.set(job.id, { job, abortController });

          this.stalledJobManager.startHeartbeat(
            job.id,
            lockToken,
            () => {
              job.isLeaseLost = true;
              if (!abortController.signal.aborted) {
                abortController.abort(
                  new Error(
                    "Job lease lost: lock expired or was recovered as stalled by another worker"
                  )
                );
              }
            },
            () => {
              job.isCancelled = true;
              if (!abortController.signal.aborted) {
                abortController.abort(new JobCancelledError("Job was cancelled"));
              }
            }
          );

          let jobPromise;
          jobPromise = (async () => {
            try {
              await executeJob(job, abortController);
            } catch (error) {
              if (this.isRunning) {
                console.error("Worker encountered an error:", error);
              }
            } finally {
              this._activeAbortControllers.delete(abortController);
              this._activeJobEntries.delete(job.id);
              try {
                await this.stalledJobManager.releaseLock(dequeuedEntry, job.id, lockToken);
              } catch (cleanupError) {
                if (this.isRunning) {
                  console.error("Failed to release stalled job lock:", cleanupError);
                }
              }
              this.activeJobs.delete(jobPromise);
            }
          })();

          this.activeJobs.add(jobPromise);
        } catch (error) {
          if (this.isRunning) {
            console.error("Worker encountered an error:", error);
          }
        }
      }
    };

    this.fetcherPromise = runFetcher();
    this.workers = [this.fetcherPromise];

    await this._controlSubscriberPromise;
  }

  /**
   * Starts batch worker processing, delivering arrays of up to `batchSize` jobs
   * to the handler, waiting up to `maxWaitMs` to fill partial batches.
   */
  async processBatch(handler, options = {}) {
    if (typeof handler !== "function") {
      throw new Error("A handler function must be provided to processBatch()");
    }

    const {
      batchSize = 10,
      maxWaitMs = 250,
      concurrency = 1,
      jobTimeout = null,
      timeoutGracePeriod
    } = options;

    if (!Number.isInteger(batchSize) || batchSize < 1) {
      throw new Error("batchSize must be a positive integer");
    }

    if (typeof maxWaitMs !== "number" || !Number.isFinite(maxWaitMs) || maxWaitMs < 0) {
      throw new Error("maxWaitMs must be a non-negative number");
    }

    if (!Number.isInteger(concurrency) || concurrency < 1) {
      throw new Error("Concurrency must be a positive integer");
    }

    if (jobTimeout !== undefined && jobTimeout !== null) {
      if (typeof jobTimeout !== "number" || !Number.isFinite(jobTimeout) || jobTimeout <= 0) {
        throw new Error("jobTimeout must be a positive number");
      }
    }

    if (timeoutGracePeriod !== undefined && timeoutGracePeriod !== null) {
      if (
        typeof timeoutGracePeriod !== "number" ||
        !Number.isFinite(timeoutGracePeriod) ||
        timeoutGracePeriod < 0
      ) {
        throw new Error("timeoutGracePeriod must be a non-negative number");
      }
    }

    const effectiveRateLimiter =
      options.rateLimiter !== undefined
        ? validateRateLimiter(options.rateLimiter)
        : this.rateLimiter;

    RetryManager.validateBackoffOptions(options);

    if (this.isRunning) {
      throw new Error("Queue is already processing");
    }

    this.isRunning = true;
    this.workerCount = concurrency;
    this.activeJobs = new Set();
    this._activeAbortControllers = new Set();
    this._activeJobEntries = new Map();
    this._stopSignalPromise = new Promise((resolve) => {
      this._stopSignalResolve = resolve;
    });

    this._controlSubscriberPromise = this._startControlSubscriber();
    this._startSchedulers();

    const executeBatch = async (batchEntries, batchJobs, abortController) => {
      const eligible = [];
      for (let i = 0; i < batchJobs.length; i++) {
        const job = batchJobs[i];
        if (this.customJobBackoffFns.has(job.id)) {
          job._customBackoffFn = this.customJobBackoffFns.get(job.id);
        }
        let shouldProceed = true;
        if (job.attempt === 0 && !job.stalledCount) {
          shouldProceed = await this.idempotencyManager.shouldProcess(
            job.idempotencyKey,
            job.ttlSeconds,
            job.id
          );
        }
        if (shouldProceed) {
          eligible.push(job);
        }
      }

      if (eligible.length === 0) {
        return;
      }

      const timeoutMs = options.jobTimeout ?? this.jobTimeout ?? null;
      const gracePeriodMs = options.timeoutGracePeriod ?? this.timeoutGracePeriod;

      let timeoutTimer = null;
      let timedOut = false;

      let handlerPromise;
      try {
        handlerPromise = Promise.resolve().then(() => handler(eligible));
      } catch (syncError) {
        handlerPromise = Promise.reject(syncError);
      }
      handlerPromise.catch(() => {});

      try {
        let rawResults;
        if (timeoutMs && timeoutMs > 0) {
          const timeoutPromise = new Promise((_, reject) => {
            timeoutTimer = setTimeout(() => {
              timedOut = true;
              const timeoutErr = new JobTimeoutError(
                `Batch execution timed out after ${timeoutMs}ms`,
                timeoutMs
              );
              for (const job of eligible) {
                job.isTimedOut = true;
              }
              if (abortController && !abortController.signal.aborted) {
                abortController.abort(timeoutErr);
              }
              reject(timeoutErr);
            }, timeoutMs);
          });
          rawResults = await Promise.race([handlerPromise, timeoutPromise]);
        } else {
          rawResults = await handlerPromise;
        }

        const perJobResults =
          Array.isArray(rawResults) && rawResults.length === eligible.length
            ? rawResults
            : null;

        for (let i = 0; i < eligible.length; i++) {
          const job = eligible[i];
          if (job.isCancelled) {
            await this._settleJobCancelled(job);
          } else if (!job.isLeaseLost && !timedOut) {
            const jobResult = perJobResults ? perJobResults[i] : rawResults;
            await this._settleJobCompleted(job, jobResult);
          }
        }
      } catch (error) {
        for (const job of eligible) {
          if (job.isCancelled) {
            await this._settleJobCancelled(job);
          } else if (!job.isLeaseLost) {
            job.state = "failed";
            job.failedAt = Date.now();
            job.failureReason =
              error?.message || (typeof error === "string" ? error : "Unknown error");
            this._safeEmit("failed", job, error);
          }
        }

        if (timedOut && gracePeriodMs > 0) {
          let graceTimer = null;
          try {
            await Promise.race([
              handlerPromise,
              new Promise((resolve) => {
                graceTimer = setTimeout(resolve, gracePeriodMs);
                if (graceTimer.unref) graceTimer.unref();
              })
            ]).catch(() => {});
          } finally {
            if (graceTimer) clearTimeout(graceTimer);
          }
        }

        for (const job of eligible) {
          if (!job.isLeaseLost && !job.isCancelled) {
            await this.retryManager.handleFailure(job, error, options);
          }
        }
      } finally {
        if (timeoutTimer) {
          clearTimeout(timeoutTimer);
          timeoutTimer = null;
        }
        for (const job of eligible) {
          this.stalledJobManager.stopHeartbeat(job.id);
        }
      }
    };

    const runBatchFetcher = async () => {
      await this._controlSubscriberPromise;

      while (this.isRunning) {
        if (this.activeJobs.size >= concurrency) {
          await Promise.race([
            ...Array.from(this.activeJobs),
            this._stopSignalPromise
          ]);
          continue;
        }

        if (this._isLocallyPaused) {
          await this._waitForResume();
          continue;
        }

        try {
          const collectedIds = [];
          const firstPop = await this.stalledJobManager.dequeueBatch({
            batchSize,
            rateLimiter: effectiveRateLimiter,
            uniqueNonce: randomUUID()
          });

          if (firstPop.status === "rate_limited") {
            this._safeEmit("rateLimited", { scope: "queue", waitMs: firstPop.waitMs });
            await this._sleepWithStop(Math.min(firstPop.waitMs, 1000));
            continue;
          }

          if (firstPop.status === "empty" || firstPop.jobs.length === 0) {
            await this.stalledJobManager.waitForNotification(this.consumer, 1);
            continue;
          }

          collectedIds.push(...firstPop.jobs);

          if (collectedIds.length < batchSize && maxWaitMs > 0 && this.isRunning && !this._isLocallyPaused) {
            const deadline = Date.now() + maxWaitMs;
            while (
              collectedIds.length < batchSize &&
              this.isRunning &&
              !this._isLocallyPaused
            ) {
              const remainingMs = deadline - Date.now();
              if (remainingMs <= 0) break;

              const waitSec = Math.max(0.01, remainingMs / 1000);
              await this.stalledJobManager.waitForNotification(this.consumer, waitSec);

              if (!this.isRunning || this._isLocallyPaused) break;

              const morePop = await this.stalledJobManager.dequeueBatch({
                batchSize: batchSize - collectedIds.length,
                rateLimiter: effectiveRateLimiter,
                uniqueNonce: randomUUID()
              });

              if (morePop.status === "rate_limited") {
                break;
              }
              if (morePop.status === "jobs" && morePop.jobs.length > 0) {
                collectedIds.push(...morePop.jobs);
              }
            }
          }

          if (this._isLocallyPaused) {
            for (const entry of collectedIds) {
              await execLua(
                this.producer,
                "rqRollbackPausedJob",
                ROLLBACK_PAUSED_JOB_SPEC,
                [this.activeQueueKey, this.mainQueueKey],
                [entry]
              ).catch(() => {});
            }
            await this._waitForResume();
            continue;
          }

          const hydrated = await this._hydrateDequeuedJobs(collectedIds);
          const validPairs = [];
          for (let i = 0; i < collectedIds.length; i++) {
            const entry = collectedIds[i];
            const job = hydrated[i];
            if (!job) {
              await this.stalledJobManager.removeFromActive(entry);
              continue;
            }
            if (effectiveRateLimiter && effectiveRateLimiter.groupKey) {
              const rlGroupVal = await effectiveRateLimiter.groupKey(job);
              if (rlGroupVal !== undefined && rlGroupVal !== null && rlGroupVal !== "") {
                const rlRes = await this.stalledJobManager.checkAndDeferKeyedRateLimit(
                  job.id,
                  String(rlGroupVal),
                  effectiveRateLimiter.max,
                  effectiveRateLimiter.duration,
                  `${job.id}:${randomUUID()}`
                );
                if (!rlRes.allowed) {
                  await this._notifyDelayedScheduled(rlRes.executeAt);
                  this._safeEmit("rateLimited", {
                    scope: "key",
                    key: String(rlGroupVal),
                    job,
                    waitMs: rlRes.waitMs
                  });
                  continue;
                }
              }
            }
            validPairs.push({ entry, job });
          }

          if (validPairs.length === 0) {
            continue;
          }

          const abortController = new AbortController();
          const startedAt = Date.now();
          const initPipeline = this.producer.pipeline();
          const activeMeta = [];

          for (const { entry, job } of validPairs) {
            const lockToken = randomUUID();
            job.lockToken = lockToken;
            job.signal = abortController.signal;
            job.isLeaseLost = false;
            job.isCancelled = false;
            job.state = "active";
            job.progress = job.progress !== undefined ? job.progress : 0;
            job.startedAt = startedAt;
            this._attachJobMethods(job);

            const jobKey = this.jobStateManager.jobKey(job.id);
            initPipeline.hset(this.stalledJobManager.tokensKey, job.id, lockToken);
            initPipeline.zadd(
              this.stalledJobManager.locksKey,
              startedAt + this.stalledJobManager.lockDuration,
              job.id
            );
            initPipeline.hset(jobKey, {
              state: "active",
              startedAt: String(startedAt),
              attempt: String(job.attempt)
            });
            initPipeline.persist(jobKey);

            activeMeta.push({ entry, job, lockToken });
            this._activeJobEntries.set(job.id, { job, abortController });
          }

          await initPipeline.exec();
          this._activeAbortControllers.add(abortController);

          for (const { job, lockToken } of activeMeta) {
            this.stalledJobManager.startHeartbeat(
              job.id,
              lockToken,
              () => {
                job.isLeaseLost = true;
                if (!abortController.signal.aborted) {
                  abortController.abort(
                    new Error(
                      "Job lease lost: lock expired or was recovered as stalled by another worker"
                    )
                  );
                }
              },
              () => {
                job.isCancelled = true;
                if (!abortController.signal.aborted) {
                  abortController.abort(new JobCancelledError("Job was cancelled"));
                }
              }
            );
          }

          let batchPromise;
          batchPromise = (async () => {
            try {
              await executeBatch(
                activeMeta.map((m) => m.entry),
                activeMeta.map((m) => m.job),
                abortController
              );
            } catch (error) {
              if (this.isRunning) {
                console.error("Batch worker encountered an error:", error);
              }
            } finally {
              this._activeAbortControllers.delete(abortController);
              for (const { entry, job, lockToken } of activeMeta) {
                this._activeJobEntries.delete(job.id);
                try {
                  await this.stalledJobManager.releaseLock(entry, job.id, lockToken);
                } catch (cleanupError) {
                  if (this.isRunning) {
                    console.error("Failed to release stalled job lock:", cleanupError);
                  }
                }
              }
              this.activeJobs.delete(batchPromise);
            }
          })();

          this.activeJobs.add(batchPromise);
        } catch (error) {
          if (this.isRunning) {
            console.error("Batch worker encountered an error:", error);
          }
        }
      }
    };

    this.fetcherPromise = runBatchFetcher();
    this.workers = [this.fetcherPromise];

    await this._controlSubscriberPromise;
  }

  /**
   * Validates shutdown timeoutMs option.
   */
  _validateShutdownOptions(options = {}) {
    const { timeoutMs = 10000 } = options || {};
    if (timeoutMs !== undefined && timeoutMs !== null) {
      if (typeof timeoutMs !== "number" || Number.isNaN(timeoutMs) || timeoutMs < 0) {
        throw new Error("timeoutMs must be a non-negative number");
      }
    }
    return timeoutMs;
  }

  /**
   * Stop the worker loop and wait for in-flight tasks up to `timeoutMs` (default 10000ms).
   * If active jobs exceed the grace period, aborts their AbortControllers cleanly.
   */
  async stop(options = {}) {
    const timeoutMs = this._validateShutdownOptions(options);

    const startTime = Date.now();
    this.isRunning = false;
    this._promoteRetriesFn = null;
    this._nextDelayedWakeAt = null;
    this._pendingEarlyWakeAt = null;
    this._wakeResumeWaiters();

    if (this._stopSignalResolve) {
      this._stopSignalResolve();
      this._stopSignalResolve = null;
    }

    if (this.retryScheduler) {
      clearTimeout(this.retryScheduler);
      this.retryScheduler = null;
    }

    if (this.stalledScheduler) {
      clearTimeout(this.stalledScheduler);
      this.stalledScheduler = null;
    }

    if (this._controlSubscriberPromise) {
      await this._controlSubscriberPromise.catch(() => {});
      this._controlSubscriberPromise = null;
    }

    const schedulerTask = this.retrySchedulerTask;
    if (schedulerTask) {
      await schedulerTask;
    }

    const stalledTask = this.stalledSchedulerTask;
    if (stalledTask) {
      await stalledTask;
    }

    const getRemainingMs = () => {
      if (timeoutMs === null || timeoutMs === Infinity) return Infinity;
      return Math.max(0, timeoutMs - (Date.now() - startTime));
    };

    if (this.fetcherPromise) {
      const rem = getRemainingMs();
      if (Number.isFinite(rem)) {
        let fetchTimer = null;
        await Promise.race([
          this.fetcherPromise,
          new Promise((resolve) => {
            fetchTimer = setTimeout(resolve, Math.max(rem, 50));
            if (fetchTimer.unref) fetchTimer.unref();
          })
        ]);
        if (fetchTimer) clearTimeout(fetchTimer);
      } else {
        await this.fetcherPromise;
      }
      if (!this.activeJobs || this.activeJobs.size === 0) {
        this.fetcherPromise = null;
      }
    }

    if (this.activeJobs && this.activeJobs.size > 0) {
      const rem = getRemainingMs();
      const allActive = Promise.all(Array.from(this.activeJobs));

      if (!Number.isFinite(rem)) {
        await allActive;
      } else {
        let shutdownTimer = null;
        let timedOut = false;
        await Promise.race([
          allActive,
          new Promise((resolve) => {
            shutdownTimer = setTimeout(() => {
              timedOut = true;
              resolve();
            }, rem);
            if (shutdownTimer.unref) shutdownTimer.unref();
          })
        ]);
        if (shutdownTimer) {
          clearTimeout(shutdownTimer);
          shutdownTimer = null;
        }

        if (timedOut && this.activeJobs.size > 0) {
          const abortErr = new Error(
            `Queue shutdown timeout exceeded (${timeoutMs}ms)`
          );
          if (this._activeAbortControllers) {
            for (const controller of this._activeAbortControllers) {
              if (!controller.signal.aborted) {
                controller.abort(abortErr);
              }
            }
          }

          if (this.stalledJobManager) {
            this.stalledJobManager.stopAllHeartbeats();
          }

          // Brief grace window for cooperative abort cleanup before returning
          const postAbortGraceMs = Math.min(250, this.timeoutGracePeriod || 250);
          if (postAbortGraceMs > 0 && this.activeJobs.size > 0) {
            let graceTimer = null;
            await Promise.race([
              Promise.all(Array.from(this.activeJobs)).catch(() => {}),
              new Promise((resolve) => {
                graceTimer = setTimeout(resolve, postAbortGraceMs);
                if (graceTimer.unref) graceTimer.unref();
              })
            ]);
            if (graceTimer) clearTimeout(graceTimer);
          }
        }
      }
    }

    await this._stopControlSubscriber();

    if (this.stalledJobManager) {
      this.stalledJobManager.stopAllHeartbeats();
    }
  }

  /**
   * Stop worker and close Redis connections safely within optional bounded shutdown timeout.
   */
  async close(options = {}) {
    this._validateShutdownOptions(options);
    if (this.isClosed) {
      return;
    }
    this.isClosed = true;

    await this.stop(options);
    this._cleanupPauseState();

    try {
      await this.redisClientWrapper.disconnect();
      if (this.workers && this.workers.length > 0) {
        let workerTimer = null;
        await Promise.race([
          Promise.all(this.workers).catch(() => {}),
          new Promise((resolve) => {
            workerTimer = setTimeout(resolve, 250);
            if (workerTimer.unref) workerTimer.unref();
          })
        ]);
        if (workerTimer) clearTimeout(workerTimer);
      }
    } finally {
      if (this.customJobBackoffFns) {
        this.customJobBackoffFns.clear();
      }
      if (this._activeAbortControllers) {
        this._activeAbortControllers.clear();
      }
      if (this._activeJobEntries) {
        this._activeJobEntries.clear();
      }
    }
  }

  /**
   * Retrieves persisted job details from Redis by ID.
   * Returns null when the job is missing or expired according to retention policy.
   *
   * @param {string} id Unique identifier of the job.
   * @returns {Promise<object|null>}
   */
  async getJob(id) {
    if (this.isClosed) {
      throw new Error("Queue is closed");
    }
    return await this.jobStateManager.getJob(id, {
      onUpdateProgress: (job, progress) => {
        this._safeEmit("progress", job, progress);
      },
      onLog: (job, msg) => {
        this._safeEmit("log", job, msg);
      },
      onError: (err) => {
        this._safeEmit("error", err);
      }
    });
  }

  /**
   * Retrieves bounded log entries for a job.
   */
  async getJobLogs(id, options = {}) {
    if (this.isClosed) {
      throw new Error("Queue is closed");
    }
    return await this.jobStateManager.getJobLogs(id, options);
  }

  /**
   * Retrieves completed child results map for a parent flow job.
   */
  async getChildrenValues(id) {
    if (this.isClosed) {
      throw new Error("Queue is closed");
    }
    return await this.jobStateManager.getChildrenValues(id);
  }

  /**
   * Cancels a waiting, delayed, waiting-children, or active job.
   * Waiting/delayed/waiting-children jobs are removed atomically.
   * Active jobs are flagged in Redis so the next heartbeat (or Pub/Sub) aborts job.signal.
   */
  async cancelJob(id, reason = "Job was cancelled") {
    if (this.isClosed) {
      throw new Error("Queue is closed");
    }
    const res = await this.stalledJobManager.cancelJob(id, reason);
    if (!res.cancelled) {
      return false;
    }

    if (res.isActive) {
      await this._publishControl(`cancel:${id}`);
    } else {
      this.customJobBackoffFns.delete(String(id));
      this._safeEmit("cancelled", { id: String(id), state: "cancelled", cancellationReason: reason });
    }
    return true;
  }

  /**
   * Returns all registered repeatable/cron job schedules.
   */
  async getRepeatableJobs() {
    if (this.isClosed) {
      throw new Error("Queue is closed");
    }
    const raw = await this.producer.hgetall(this.repeatsKey);
    const list = [];
    if (raw && typeof raw === "object") {
      for (const val of Object.values(raw)) {
        try {
          list.push(JSON.parse(val));
        } catch {}
      }
    }
    return list;
  }

  /**
   * Unregisters a repeatable/cron job schedule by repeatKey.
   */
  async removeRepeatable(repeatKey) {
    if (this.isClosed) {
      throw new Error("Queue is closed");
    }
    if (!repeatKey || typeof repeatKey !== "string") {
      return false;
    }
    const removed = await this.producer.hdel(this.repeatsKey, repeatKey);
    return Number(removed) > 0;
  }

  /**
   * Get recovery or failure metadata stored for a job.
   */
  async getJobMetadata(jobId) {
    return await this.stalledJobManager.getStalledMetadata(jobId);
  }

  /**
   * Retrieves paginated DLQ jobs.
   */
  async getDLQ(options = {}) {
    return await this.dlqManager.getDLQ(options);
  }

  /**
   * Returns exact count of DLQ jobs.
   */
  async getDLQCount() {
    return await this.dlqManager.getDLQCount();
  }

  /**
   * Atomically retries a specific DLQ job by moving it back to the main queue.
   */
  async retryDLQJob(jobId) {
    return await this.dlqManager.retryDLQJob(jobId);
  }

  /**
   * Atomically retries DLQ jobs in batches by moving them back to the main queue.
   */
  async retryAllDLQ(options = {}) {
    return await this.dlqManager.retryAllDLQ(options);
  }

  /**
   * Removes a specific failed job from DLQ and cleans up in-memory custom backoff state.
   */
  async removeDLQJob(jobId) {
    const removed = await this.dlqManager.removeDLQJob(jobId);
    if (removed && jobId) {
      this.customJobBackoffFns.delete(String(jobId));
    }
    return removed;
  }

  /**
   * Purges all jobs from DLQ, cleans associated metadata, and cleans up in-memory custom backoff state.
   */
  async purgeDLQ() {
    const entries = await this.producer.lrange(this.dlqKey, 0, -1).catch(() => []);
    const purged = await this.dlqManager.purgeDLQ();
    if (Array.isArray(entries)) {
      for (const entry of entries) {
        if (entry) {
          this.customJobBackoffFns.delete(String(entry));
        }
      }
    }
    return purged;
  }

  /**
   * Manually promotes due delayed and retry jobs from the delayed sorted set to the main queue.
   */
  async promoteDelayedJobs() {
    return await this.retryManager.promoteDueRetries();
  }

  /**
   * Waits until the queue is resumed or shut down.
   * Uses instant Pub/Sub wakeups when connected, falling back to pausePollInterval
   * only when Pub/Sub is unavailable.
   */
  _waitForResume() {
    if (!this.isRunning || this.isClosed || !this._isLocallyPaused) {
      return Promise.resolve();
    }

    return new Promise((resolve) => {
      let timer = null;

      const cleanupAndResolve = () => {
        if (timer) {
          clearTimeout(timer);
          timer = null;
        }
        this._resumeWaiters.delete(cleanupAndResolve);
        resolve();
      };

      this._resumeWaiters.add(cleanupAndResolve);

      if (!this._isPubSubActive) {
        timer = setTimeout(() => {
          cleanupAndResolve();
        }, this._pausePollInterval);

        if (timer && timer.unref) {
          timer.unref();
        }
      }
    });
  }

  /**
   * Wakes up any pending resume waiters.
   */
  _wakeResumeWaiters() {
    if (this._resumeWaiters && this._resumeWaiters.size > 0) {
      const waiters = Array.from(this._resumeWaiters);
      this._resumeWaiters.clear();
      for (const waiter of waiters) {
        try {
          waiter();
        } catch {
          // Safety net
        }
      }
    }
  }

  /**
   * Cleans up pause waiters and state on close.
   */
  _cleanupPauseState() {
    this._wakeResumeWaiters();
    this._isLocallyPaused = false;
  }

  /**
   * Returns real-time metrics for waiting, active, delayed, and dead-letter queue jobs.
   * Uses an ioredis pipeline to query all four states in a single network round-trip.
   *
   * @returns {Promise<{ waiting: number, active: number, delayed: number, dlq: number }>}
   */
  async getMetrics() {
    if (this.isClosed) {
      throw new Error("Queue is closed");
    }

    const pipeline = this.producer.pipeline();
    pipeline.llen(this.mainQueueKey);
    pipeline.llen(this.activeQueueKey);
    pipeline.zcard(this.delayedQueueKey);
    pipeline.llen(this.dlqKey);
    pipeline.zcard(this.priorityQueueKey);
    pipeline.get(this.groupsWaitingKey);

    const results = await pipeline.exec();

    if (!results) {
      throw new Error("Pipeline execution failed: no results returned");
    }

    for (let i = 0; i < results.length; i++) {
      const [err] = results[i];
      if (err) {
        throw err;
      }
    }

    const mainWaiting = Number(results[0][1]) || 0;
    const priorityWaiting = Number(results[4] && results[4][1]) || 0;
    const groupWaiting = Math.max(0, Number(results[5] && results[5][1]) || 0);

    return {
      waiting: mainWaiting + priorityWaiting + groupWaiting,
      active: Number(results[1][1]) || 0,
      delayed: Number(results[2][1]) || 0,
      dlq: Number(results[3][1]) || 0
    };
  }

  /**
   * Pauses queue job consumption.
   * Active jobs continue executing until finished, but no new jobs are dequeued.
   * Idempotent and coordinates across distributed workers using Redis + Pub/Sub.
   */
  async pause() {
    if (this.isClosed) {
      throw new Error("Queue is closed");
    }

    const wasPaused = this._isLocallyPaused;
    this._isLocallyPaused = true;

    try {
      await this.producer.set(this.pausedKey, "1");
      await this._publishControl("pause");
      if (!wasPaused) {
        this._safeEmit("paused");
      }
    } catch (err) {
      this._isLocallyPaused = wasPaused;
      throw err;
    }
  }

  /**
   * Resumes queue job consumption.
   * Dequeuing resumes promptly locally and across distributed workers.
   * Idempotent and coordinates across distributed workers using Redis + Pub/Sub.
   */
  async resume() {
    if (this.isClosed) {
      throw new Error("Queue is closed");
    }

    const wasPaused = this._isLocallyPaused;
    this._isLocallyPaused = false;

    try {
      const deleted = await this.producer.del(this.pausedKey);
      this._wakeResumeWaiters();
      await this._publishControl("resume");
      if (wasPaused || deleted > 0) {
        this._safeEmit("resumed");
      }
    } catch (err) {
      this._isLocallyPaused = wasPaused;
      throw err;
    }
  }

  /**
   * Returns whether the queue is currently paused.
   * Checks Redis state by default for distributed coordination,
   * with fallback to local state if Redis errors.
   *
   * @param {object|boolean} [options] Optional options or boolean localOnly flag.
   * @returns {Promise<boolean>}
   */
  async isPaused(options = {}) {
    const localOnly =
      typeof options === "boolean" ? options : Boolean(options && options.localOnly);

    if (localOnly || this.isClosed) {
      return this._isLocallyPaused;
    }

    try {
      const val = await this.producer.get(this.pausedKey);
      const redisPaused = val !== null && val !== undefined && val !== "0";

      if (this._isLocallyPaused !== redisPaused) {
        this._isLocallyPaused = redisPaused;
        if (redisPaused) {
          this._safeEmit("paused");
        } else {
          this._wakeResumeWaiters();
          this._safeEmit("resumed");
        }
      }

      return redisPaused;
    } catch {
      return this._isLocallyPaused;
    }
  }
}

module.exports = ResilientQueue;
