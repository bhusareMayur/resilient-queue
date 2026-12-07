const { EventEmitter } = require("events");
const { randomUUID } = require("node:crypto");

const RedisClient = require("../redis/RedisClient");
const { registerCommands, execLua } = require("../redis/LuaScripts");
const IdempotencyManager = require("../managers/IdempotencyManager");
const DLQManager = require("../managers/DLQManager");
const RetryManager = require("../managers/RetryManager");
const StalledJobManager = require("../managers/StalledJobManager");
const { JobTimeoutError } = require("../errors/Errors");
const JobStateManager = require("../managers/JobStateManager");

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
      removeOnFail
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

    this.jobStateManager = new JobStateManager(
      this.producer,
      effectiveKeyPrefix,
      {
        removeOnComplete: this.removeOnComplete,
        removeOnFail: this.removeOnFail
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
      idempotencyKey,
      ttlSeconds,
      delay,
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
      removeOnFail
    } = options || {};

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

    let resolvedRemoveOnComplete = this.removeOnComplete;
    if (options && "removeOnComplete" in options && options.removeOnComplete !== undefined) {
      resolvedRemoveOnComplete = JobStateManager.normalizeRetentionPolicy(options.removeOnComplete);
    }

    let resolvedRemoveOnFail = this.removeOnFail;
    if (options && "removeOnFail" in options && options.removeOnFail !== undefined) {
      resolvedRemoveOnFail = JobStateManager.normalizeRetentionPolicy(options.removeOnFail);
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
      if (delay !== undefined && delay !== null) {
        throw new Error("Cannot specify both delay and runAt");
      }
      let timestamp;
      if (runAt instanceof Date) {
        timestamp = runAt.getTime();
        if (isNaN(timestamp)) {
          throw new Error("runAt must be a valid Date or timestamp");
        }
      } else if (typeof runAt === "number" && Number.isFinite(runAt)) {
        timestamp = runAt;
      } else {
        throw new Error("runAt must be a valid Date or timestamp");
      }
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
      idempotencyKey: idempotencyKey || null,
      ttlSeconds: ttlSeconds ?? null,
      removeOnComplete: resolvedRemoveOnComplete,
      removeOnFail: resolvedRemoveOnFail
    };
  }

  /**
   * Enqueue a new job atomically in a single Redis round-trip.
   */
  async enqueue(data, options = {}) {
    const { job, isDelayed, executeAt, idempotencyKey, ttlSeconds } =
      this._prepareJob(data, options);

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
      const { job, isDelayed, executeAt, idempotencyKey, ttlSeconds } = item;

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

    RetryManager.validateBackoffOptions(options);

    if (this.isRunning) {
      throw new Error("Queue is already processing");
    }

    this.isRunning = true;
    this.workerCount = concurrency;
    this.activeJobs = new Set();

    // Start Pub/Sub control subscriber and sync initial pause state
    this._controlSubscriberPromise = this._startControlSubscriber();

    // Adaptive delayed retry promotion scheduler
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

    // Stalled jobs recovery scheduler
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

      let completedEmitted = false;
      let failedEmitted = false;

      if (!timeoutMs || timeoutMs <= 0) {
        try {
          const result = await handler(job);
          if (!job.isLeaseLost && !completedEmitted) {
            completedEmitted = true;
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
            this._safeEmit("completed", job, result);
          }
        } catch (error) {
          if (!job.isLeaseLost && !failedEmitted) {
            failedEmitted = true;
            job.state = "failed";
            job.failedAt = Date.now();
            job.failureReason = error?.message || (typeof error === "string" ? error : "Unknown error");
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
        if (!job.isLeaseLost && !timedOut && !completedEmitted) {
          completedEmitted = true;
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
          this._safeEmit("completed", job, result);
        }
      } catch (error) {
        if (!job.isLeaseLost && !failedEmitted) {
          failedEmitted = true;
          job.state = "failed";
          job.failedAt = Date.now();
          job.failureReason = error?.message || (typeof error === "string" ? error : "Unknown error");
          this._safeEmit("failed", job, error);
        }

        if (timedOut && gracePeriodMs > 0) {
          // Wait briefly (bounded by timeoutGracePeriod) for cooperative handler cleanup
          // before releasing the concurrency slot and scheduling retry/DLQ.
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

        if (!job.isLeaseLost) {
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

    const hydrateDequeuedJob = async (dequeuedEntry) => {
      const trimmed = typeof dequeuedEntry === "string" ? dequeuedEntry.trimStart() : "";
      if (trimmed.startsWith("{")) {
        try {
          const parsed = JSON.parse(dequeuedEntry);
          if (parsed && typeof parsed === "object" && parsed.id) {
            const meta = await this.stalledJobManager.getStalledMetadata(parsed.id);
            if (meta) {
              parsed.stalledCount = meta.stalledCount;
              parsed.lastStalledAt = meta.lastStalledAt;
              if (meta.attempt !== undefined) {
                parsed.attempt = meta.attempt;
              }
            } else {
              parsed.stalledCount = parsed.stalledCount || 0;
            }
            return parsed;
          }
        } catch {
          return null;
        }
      }

      const jobId = String(dequeuedEntry);
      const pipeline = this.producer.pipeline();
      pipeline.hgetall(this.jobStateManager.jobKey(jobId));
      pipeline.hget(this.stalledJobManager.stalledMetaKey, jobId);

      const results = await pipeline.exec();
      if (!results) return null;

      const [hashErr, rawHash] = results[0] || [];
      const [metaErr, rawMeta] = results[1] || [];

      if (hashErr || !rawHash || Object.keys(rawHash).length === 0 || !rawHash.id) {
        return null;
      }

      const job = this.jobStateManager.deserializeJobHash(rawHash);
      if (!job) return null;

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

      return job;
    };

    const runFetcher = async () => {
      await this._controlSubscriberPromise;

      while (this.isRunning) {
        // Wait if in-memory concurrency limit is reached
        if (this.activeJobs.size >= concurrency) {
          await Promise.race(Array.from(this.activeJobs));
          continue;
        }

        // In-memory pause check updated via Pub/Sub (zero Redis round-trips)
        if (this._isLocallyPaused) {
          await this._waitForResume();
          continue;
        }

        try {
          // Timeout = 1 second for graceful shutdown.
          // Atomically moves job ID from rq:main to rq:active
          const dequeuedEntry = await this.stalledJobManager.dequeue(
            this.consumer,
            1
          );

          if (!dequeuedEntry) {
            continue;
          }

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

          const job = await hydrateDequeuedJob(dequeuedEntry);
          if (!job) {
            await this.stalledJobManager.removeFromActive(dequeuedEntry);
            continue;
          }

          // Generate per-dequeue fencing token
          const lockToken = randomUUID();
          job.lockToken = lockToken;

          // Surface lease loss to the handler using AbortController and flags
          const abortController = new AbortController();
          job.signal = abortController.signal;
          job.isLeaseLost = false;

          // Acquire lock with fencing token and transition job to 'active' in a single pipeline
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

          // Attach asynchronous updateProgress method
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

          // Start heartbeat with fencing token and lease loss callback
          this.stalledJobManager.startHeartbeat(job.id, lockToken, () => {
            job.isLeaseLost = true;
            if (!abortController.signal.aborted) {
              abortController.abort(
                new Error(
                  "Job lease lost: lock expired or was recovered as stalled by another worker"
                )
              );
            }
          });

          // Dispatch job to the in-memory pool
          let jobPromise;
          jobPromise = (async () => {
            try {
              await executeJob(job, abortController);
            } catch (error) {
              if (this.isRunning) {
                console.error("Worker encountered an error:", error);
              }
            } finally {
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
   * Stop the worker loop and wait for in-flight tasks to finish.
   */
  async stop() {
    this.isRunning = false;
    this._promoteRetriesFn = null;
    this._nextDelayedWakeAt = null;
    this._pendingEarlyWakeAt = null;
    this._wakeResumeWaiters();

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

    if (this.fetcherPromise) {
      await this.fetcherPromise;
      this.fetcherPromise = null;
    }

    if (this.activeJobs && this.activeJobs.size > 0) {
      await Promise.all(Array.from(this.activeJobs));
    }

    await this._stopControlSubscriber();

    if (this.stalledJobManager) {
      this.stalledJobManager.stopAllHeartbeats();
    }
  }

  /**
   * Stop worker and close Redis connections safely.
   */
  async close() {
    if (this.isClosed) {
      return;
    }
    this.isClosed = true;

    await this.stop();
    this._cleanupPauseState();

    try {
      if (this.workers && this.workers.length > 0) {
        await Promise.all(this.workers);
      }
    } finally {
      if (this.customJobBackoffFns) {
        this.customJobBackoffFns.clear();
      }
      await this.redisClientWrapper.disconnect();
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
      onError: (err) => {
        this._safeEmit("error", err);
      }
    });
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

    return {
      waiting: Number(results[0][1]) || 0,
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
