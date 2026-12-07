const fs = require("node:fs");
const path = require("node:path");
const Redis = require("ioredis");
const calculateSlot = require("cluster-key-slot");

const {
  ResilientQueue,
  RetryableError,
  FatalError,
  JobTimeoutError
} = require("../src");
const RedisClient = require("../src/redis/RedisClient");
const { execLua, appendLua } = require("../src/redis/LuaScripts");

const redisUrl = "redis://127.0.0.1:6379";

jest.setTimeout(25000);

async function waitForCondition(conditionFn, timeoutMs = 5000, intervalMs = 25) {
  const startTime = Date.now();
  while (Date.now() - startTime < timeoutMs) {
    try {
      if (await conditionFn()) {
        return;
      }
    } catch {
      // ignore and retry
    }
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
  throw new Error(`waitForCondition timed out after ${timeoutMs}ms`);
}

describe("Core Architectural & Performance Refactors", () => {
  let redis;
  let queue;
  const extraQueues = [];

  beforeAll(() => {
    redis = new Redis(redisUrl);
  });

  beforeEach(async () => {
    await redis.flushall();
  });

  afterEach(async () => {
    if (queue) {
      await queue.close();
      queue = null;
    }
    while (extraQueues.length > 0) {
      const q = extraQueues.pop();
      try {
        await q.close();
      } catch {}
    }
  });

  afterAll(async () => {
    await redis.flushall();
    await redis.quit();
  });

  describe("1. Zero uuid dependency (node:crypto randomUUID)", () => {
    test("package.json has ioredis as the sole runtime dependency", () => {
      const pkg = JSON.parse(
        fs.readFileSync(path.join(__dirname, "..", "package.json"), "utf8")
      );
      expect(Object.keys(pkg.dependencies)).toEqual(["ioredis"]);
      expect(pkg.dependencies.uuid).toBeUndefined();
    });

    test("generates valid RFC 4122 v4 UUIDs for job IDs and lock tokens", async () => {
      queue = new ResilientQueue({ redisUrl, keyPrefix: "test-uuid" });
      const uuidV4Regex =
        /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

      const jobId = await queue.enqueue({ hello: "crypto" });
      expect(jobId).toMatch(uuidV4Regex);

      let observedToken = null;
      await queue.process(async (job) => {
        observedToken = job.lockToken;
      });

      await waitForCondition(() => observedToken !== null);
      expect(observedToken).toMatch(uuidV4Regex);
    });
  });

  describe("2. EVALSHA via ioredis defineCommand", () => {
    test("registers Lua commands via defineCommand and avoids raw redis.eval on real clients", async () => {
      queue = new ResilientQueue({ redisUrl, keyPrefix: "test-evalsha" });

      const expectedCommands = [
        "rqRollbackPausedJob",
        "rqUpdateProgress",
        "rqApplyRetention",
        "rqPruneJobs",
        "rqEnqueue",
        "rqEnqueueDelayed",
        "rqRegisterAndEnqueue",
        "rqRegisterAndEnqueueDelayed",
        "rqShouldProcess",
        "rqRetrySingleDLQ",
        "rqRetryBatchDLQ",
        "rqRemoveDLQ",
        "rqPurgeBatchDLQ",
        "rqScheduleRetry",
        "rqPromoteDueRetries",
        "rqMarkWaitingBatch",
        "rqRenewLock",
        "rqReleaseLock",
        "rqScanStalledLocks",
        "rqRecoverStalledBatch"
      ];

      for (const cmd of expectedCommands) {
        expect(typeof queue.producer[cmd]).toBe("function");
      }

      const evalSpy = jest.spyOn(queue.producer, "eval");

      const id1 = await queue.enqueue({ n: 1 }, { idempotencyKey: "k-evalsha" });
      await queue.jobStateManager.updateProgress(id1, 50);
      await queue.dlqManager.moveToDLQ({ id: id1, data: { n: 1 } }, new FatalError("err"));
      expect(await queue.retryDLQJob(id1)).toBe(true);
      await queue.promoteDelayedJobs();
      await queue.stalledJobManager.recoverStalledJobs();

      expect(evalSpy).not.toHaveBeenCalled();
      evalSpy.mockRestore();
    });

    test("LuaScripts falls back to eval() on minimal mock clients without defineCommand", async () => {
      const mockEval = jest.fn(async () => 42);
      const mockClient = { eval: mockEval };
      const spec = { numberOfKeys: 1, lua: "return 42" };

      const res = await execLua(mockClient, "rqMockTest", spec, ["k1"], ["a1"]);
      expect(res).toBe(42);
      expect(mockEval).toHaveBeenCalledWith("return 42", 1, "k1", "a1");

      const mockPipelineEval = jest.fn();
      const mockPipeline = { eval: mockPipelineEval };
      appendLua(mockPipeline, mockClient, "rqMockTest", spec, ["k1"], ["a1"]);
      expect(mockPipelineEval).toHaveBeenCalledWith("return 42", 1, "k1", "a1");
    });
  });

  describe("3. ID-Referenced Queues & Single-Round-Trip Atomic enqueue()", () => {
    test("stores only jobId strings in main, delayed, active, and dlq lists/zsets", async () => {
      queue = new ResilientQueue({
        redisUrl,
        keyPrefix: "test-idref",
        maxRetries: 0
      });

      const waitingId = await queue.enqueue({ msg: "waiting" });
      const delayedId = await queue.enqueue({ msg: "delayed" }, { delay: 5000 });

      expect(await redis.lrange("test-idref:main", 0, -1)).toEqual([waitingId]);
      expect(await redis.zrange("test-idref:delayed", 0, -1)).toEqual([delayedId]);

      let activeEntriesDuringRun = null;
      let unblock;
      const blocker = new Promise((r) => {
        unblock = r;
      });

      await queue.process(async (job) => {
        if (job.id === waitingId) {
          activeEntriesDuringRun = await redis.lrange("test-idref:active", 0, -1);
          await blocker;
          throw new FatalError("move to dlq");
        }
      });

      await waitForCondition(() => activeEntriesDuringRun !== null);
      expect(activeEntriesDuringRun).toEqual([waitingId]);

      unblock();
      await waitForCondition(async () => (await queue.getDLQCount()) === 1);

      expect(await redis.lrange("test-idref:dlq", 0, -1)).toEqual([waitingId]);
      const dlqPage = await queue.getDLQ();
      expect(dlqPage.jobs[0].id).toBe(waitingId);
      expect(dlqPage.jobs[0].data).toEqual({ msg: "waiting" });
    });

    test("enqueue() executes in a single Redis round-trip without orphan hashes on duplicate or error", async () => {
      queue = new ResilientQueue({ redisUrl, keyPrefix: "test-atomic-enq" });

      const hsetSpy = jest.spyOn(queue.producer, "hset");
      const rpushSpy = jest.spyOn(queue.producer, "rpush");
      const cleanupSpy = jest.spyOn(queue.jobStateManager, "cleanupJob");

      const id1 = await queue.enqueue({ a: 1 });
      const id2 = await queue.enqueue({ b: 2 }, { idempotencyKey: "idem-1" });
      const id2Dup = await queue.enqueue({ b: 3 }, { idempotencyKey: "idem-1" });

      expect(id2Dup).toBe(id2);
      expect(hsetSpy).not.toHaveBeenCalled();
      expect(rpushSpy).not.toHaveBeenCalled();
      expect(cleanupSpy).not.toHaveBeenCalled();

      // Verify zero orphan job hashes exist (only id1 and id2)
      const jobKeys = await redis.keys("test-atomic-enq:job:*");
      expect(jobKeys.sort()).toEqual([
        `test-atomic-enq:job:${id1}`,
        `test-atomic-enq:job:${id2}`
      ].sort());

      // Destination type mismatch must also leave zero orphan job hashes
      await redis.set("test-atomic-enq:delayed", "wrong-type");
      await expect(
        queue.enqueue({ c: 3 }, { delay: 1000 })
      ).rejects.toThrow(/Delayed queue key must be a Redis zset/);

      const jobKeysAfterErr = await redis.keys("test-atomic-enq:job:*");
      expect(jobKeysAfterErr.length).toBe(2);

      hsetSpy.mockRestore();
      rpushSpy.mockRestore();
      cleanupSpy.mockRestore();
    });

    test("DLQManager.js no longer contains RESET_JOB_LUA or JSON string scanning", () => {
      const dlqSource = fs.readFileSync(
        path.join(__dirname, "..", "src", "managers", "DLQManager.js"),
        "utf8"
      );
      expect(dlqSource).not.toContain("RESET_JOB_LUA");
      expect(dlqSource).not.toContain("cjson.decode");
    });
  });

  describe("4. Pub/Sub Control Channel & Adaptive Delayed Scheduler", () => {
    test("eliminates per-job GET rq:paused round-trips during processing", async () => {
      queue = new ResilientQueue({ redisUrl, keyPrefix: "test-nopause-get" });

      const getSpy = jest.spyOn(queue.producer, "get");
      let processed = 0;

      await queue.enqueueMany([
        { data: 1 },
        { data: 2 },
        { data: 3 },
        { data: 4 },
        { data: 5 }
      ]);

      await queue.process(async () => {
        processed++;
      });

      await waitForCondition(() => processed === 5);

      // Only 1 initial sync GET rq:paused at process() startup, zero per-job GETs
      const pausedGets = getSpy.mock.calls.filter(
        ([k]) => k === queue.pausedKey
      );
      expect(pausedGets.length).toBe(1);
      getSpy.mockRestore();
    });

    test("uses Pub/Sub for instant cross-worker pause and resume without polling timers", async () => {
      const q1 = new ResilientQueue({ redisUrl, keyPrefix: "test-pubsub-pause" });
      const q2 = new ResilientQueue({ redisUrl, keyPrefix: "test-pubsub-pause" });
      extraQueues.push(q1, q2);

      const processed = [];
      await q2.process(async (job) => {
        processed.push(job.data.n);
      });

      expect(q2._isPubSubActive).toBe(true);

      await q1.pause();
      await waitForCondition(() => q2._isLocallyPaused === true);

      await q1.enqueue({ n: 10 });
      await new Promise((r) => setTimeout(r, 150));
      expect(processed).toEqual([]);

      await q1.resume();
      await waitForCondition(() => processed.length === 1);
      expect(processed).toEqual([10]);
      expect(q2._isLocallyPaused).toBe(false);
    });

    test("adaptive delayed scheduler avoids idle 100ms polling and wakes early via Pub/Sub", async () => {
      queue = new ResilientQueue({
        redisUrl,
        keyPrefix: "test-adaptive-delay",
        maxDelayedPollInterval: 3000
      });

      const promoteSpy = jest.spyOn(queue.retryManager, "promoteDueRetriesWithMeta");
      const processed = [];

      await queue.process(async (job) => {
        processed.push(job.data.tag);
      });

      // Wait 500ms while delayed set is empty: should NOT poll every 100ms (only initial startup call)
      await new Promise((r) => setTimeout(r, 500));
      expect(promoteSpy.mock.calls.length).toBeLessThanOrEqual(2);

      // Enqueue a later delayed job (5s) then an earlier delayed job (150ms) from another producer
      const producerQueue = new ResilientQueue({
        redisUrl,
        keyPrefix: "test-adaptive-delay"
      });
      extraQueues.push(producerQueue);

      await producerQueue.enqueue({ tag: "later" }, { delay: 5000 });
      const prevWakeAt = queue._nextDelayedWakeAt;

      // Enqueuing an even later job should not disturb an earlier wake-up,
      // while enqueuing a 150ms job wakes the scheduler early via Pub/Sub!
      const start = Date.now();
      await producerQueue.enqueue({ tag: "early" }, { delay: 150 });

      await waitForCondition(() => processed.includes("early"), 1500);
      const elapsed = Date.now() - start;

      expect(elapsed).toBeLessThan(1200);
      expect(prevWakeAt).toBeGreaterThan(Date.now());
      promoteSpy.mockRestore();
    });
  });

  describe("5. Strict Redis Cluster Key Declaration & Hash-Tag Guard", () => {
    test("no Lua script in src/ constructs dynamic :job: keys inside Lua", () => {
      const srcFiles = [
        "src/core/ResilientQueue.js",
        "src/managers/DLQManager.js",
        "src/managers/IdempotencyManager.js",
        "src/managers/JobStateManager.js",
        "src/managers/RetryManager.js",
        "src/managers/StalledJobManager.js"
      ];

      for (const relPath of srcFiles) {
        const content = fs.readFileSync(path.join(__dirname, "..", relPath), "utf8");
        expect(content).not.toMatch(/\.\.\s*['"]:job:['"]/);
      }
    });

    test("RedisClient auto-detects cluster mode and wraps untagged keyPrefix by default", () => {
      expect(RedisClient.hasHashTag("{rq}")).toBe(true);
      expect(RedisClient.hasHashTag("app:{orders}")).toBe(true);
      expect(RedisClient.hasHashTag("rq")).toBe(false);
      expect(RedisClient.hasHashTag("{}")).toBe(false);
      expect(RedisClient.wrapHashTag("orders")).toBe("{orders}");
      expect(RedisClient.wrapHashTag("{orders}")).toBe("{orders}");

      const clusterQueue = new ResilientQueue({
        cluster: [{ host: "127.0.0.1", port: 7000 }],
        clusterOptions: { lazyConnect: true },
        keyPrefix: "orders"
      });
      extraQueues.push(clusterQueue);

      expect(clusterQueue.redisClientWrapper.isCluster).toBe(true);
      expect(clusterQueue.keyPrefix).toBe("{orders}");

      // All queue keys must map to the exact same cluster slot
      const keys = [
        clusterQueue.mainQueueKey,
        clusterQueue.activeQueueKey,
        clusterQueue.delayedQueueKey,
        clusterQueue.dlqKey,
        clusterQueue.pausedKey,
        clusterQueue.stalledJobManager.locksKey,
        clusterQueue.stalledJobManager.tokensKey,
        clusterQueue.stalledJobManager.stalledMetaKey,
        clusterQueue.jobStateManager.completedKey,
        clusterQueue.jobStateManager.failedKey,
        clusterQueue.jobStateManager.jobKey("job-123"),
        `${clusterQueue.keyPrefix}:idempotency:idem-456`
      ];

      const expectedSlot = calculateSlot(keys[0]);
      for (const key of keys) {
        expect(calculateSlot(key)).toBe(expectedSlot);
      }
    });

    test("autoHashTag: false preserves prefix and emits a cluster warning", () => {
      const warnSpy = jest.spyOn(process, "emitWarning").mockImplementation(() => {});
      try {
        const clusterQueue = new ResilientQueue({
          cluster: [{ host: "127.0.0.1", port: 7000 }],
          clusterOptions: { lazyConnect: true },
          keyPrefix: "untagged",
          autoHashTag: false
        });
        extraQueues.push(clusterQueue);

        expect(clusterQueue.keyPrefix).toBe("untagged");
        expect(warnSpy).toHaveBeenCalledWith(
          expect.stringContaining("CROSSSLOT"),
          expect.objectContaining({ code: "RESILIENT_QUEUE_CLUSTER_HASHTAG" })
        );
      } finally {
        warnSpy.mockRestore();
      }
    });
  });

  describe("6. customJobBackoffFns Cleanup, Declarative Delays, & timeoutGracePeriod", () => {
    test("cleans up customJobBackoffFns on removeDLQJob, purgeDLQ, and idempotent duplicate", async () => {
      queue = new ResilientQueue({ redisUrl, keyPrefix: "test-fn-cleanup" });

      const id1 = await queue.enqueue(
        { task: 1 },
        { idempotencyKey: "k-fn", backoff: { strategy: "custom", fn: () => 100 } }
      );
      expect(queue.customJobBackoffFns.size).toBe(1);

      // Duplicate idempotent enqueue must NOT leak candidate fn
      const id1Dup = await queue.enqueue(
        { task: 1 },
        { idempotencyKey: "k-fn", backoff: { strategy: "custom", fn: () => 100 } }
      );
      expect(id1Dup).toBe(id1);
      expect(queue.customJobBackoffFns.size).toBe(1);

      // Simulate another worker moving id1 to DLQ, then removing it via this queue
      await redis.rpush("test-fn-cleanup:dlq", id1);
      expect(queue.customJobBackoffFns.has(id1)).toBe(true);
      await queue.removeDLQJob(id1);
      expect(queue.customJobBackoffFns.has(id1)).toBe(false);

      // Simulate another worker moving id2 to DLQ, then purging via this queue
      const id2 = await queue.enqueue(
        { task: 2 },
        { backoff: { strategy: "custom", fn: () => 200 } }
      );
      await redis.rpush("test-fn-cleanup:dlq", id2);
      expect(queue.customJobBackoffFns.size).toBe(1);
      await queue.purgeDLQ();
      expect(queue.customJobBackoffFns.size).toBe(0);
    });

    test("declarative delays array persists across separate producer and worker instances", async () => {
      const producerQ = new ResilientQueue({ redisUrl, keyPrefix: "test-decl-delays" });
      const workerQ = new ResilientQueue({
        redisUrl,
        keyPrefix: "test-decl-delays",
        maxRetries: 3
      });
      extraQueues.push(producerQ, workerQ);

      const retryingDelays = [];
      workerQ.on("retrying", (_job, _err, attempt, delayMs) => {
        retryingDelays.push({ attempt, delayMs });
      });

      let attempts = 0;
      await workerQ.process(async () => {
        attempts++;
        if (attempts <= 3) {
          throw new RetryableError("retry with declarative schedule");
        }
        return "done";
      });

      await producerQ.enqueue(
        { job: "distributed-delays" },
        { backoff: { delays: [60, 140, 260] } }
      );

      await waitForCondition(() => attempts === 4);
      expect(retryingDelays).toEqual([
        { attempt: 1, delayMs: 60 },
        { attempt: 2, delayMs: 140 },
        { attempt: 3, delayMs: 260 }
      ]);
    });

    test("validates delays and timeoutGracePeriod options strictly", () => {
      expect(() => new ResilientQueue({ redisUrl, backoff: { delays: [] } })).toThrow(
        "delays must be a non-empty array of non-negative numbers"
      );
      expect(() => new ResilientQueue({ redisUrl, backoff: { delays: [-5] } })).toThrow(
        "delays must be a non-empty array of non-negative numbers"
      );
      expect(() => new ResilientQueue({ redisUrl, timeoutGracePeriod: -1 })).toThrow(
        "timeoutGracePeriod must be a non-negative number"
      );
      expect(() => new ResilientQueue({ redisUrl, timeoutGracePeriod: "bad" })).toThrow(
        "timeoutGracePeriod must be a non-negative number"
      );

      const defaultGraceQ = new ResilientQueue({ redisUrl, lockDuration: 20000 });
      expect(defaultGraceQ.timeoutGracePeriod).toBe(5000);
      extraQueues.push(defaultGraceQ);

      const shortLockQ = new ResilientQueue({ redisUrl, lockDuration: 1200 });
      expect(shortLockQ.timeoutGracePeriod).toBe(1200);
      extraQueues.push(shortLockQ);
    });

    test("timeoutGracePeriod prevents hung handlers from starving concurrency slots", async () => {
      queue = new ResilientQueue({
        redisUrl,
        keyPrefix: "test-grace-period",
        lockDuration: 15000,
        jobTimeout: 60,
        timeoutGracePeriod: 100,
        maxRetries: 0
      });

      const completed = [];
      const failed = [];
      queue.on("completed", (job) => completed.push(job.data.id));
      queue.on("failed", (job) => failed.push(job.data.id));

      await queue.process(
        async (job) => {
          if (job.data.hang) {
            // Deliberately ignore job.signal and hang for 2 seconds
            await new Promise((r) => setTimeout(r, 2000));
            return "too-late";
          }
          return "fast-ok";
        },
        { concurrency: 1 }
      );

      const start = Date.now();
      await queue.enqueue({ id: "hung-job", hang: true });
      await queue.enqueue({ id: "fast-job", hang: false });

      await waitForCondition(() => completed.includes("fast-job"), 3000);
      const elapsed = Date.now() - start;

      // Without timeoutGracePeriod, concurrency=1 would wait lockDuration (15,000ms)!
      expect(elapsed).toBeLessThan(1200);
      expect(failed).toContain("hung-job");
      expect(completed).toEqual(["fast-job"]);
    });
  });
});
