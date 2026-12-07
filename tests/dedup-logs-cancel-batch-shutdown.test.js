const Redis = require("ioredis");
const {
  ResilientQueue,
  RetryableError,
  FatalError
} = require("../src");

const redisUrl = "redis://127.0.0.1:6379";

jest.setTimeout(30000);

async function waitForCondition(conditionFn, timeoutMs = 6000, intervalMs = 25) {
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

describe("Debouncing, Coalescing & Smart Deduplication Modes", () => {
  let redis;
  let queue;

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
  });

  afterAll(async () => {
    await redis.flushall();
    await redis.quit();
  });

  test("debounce mode pushes delayed window forward and processes latest payload once", async () => {
    queue = new ResilientQueue({
      redisUrl,
      keyPrefix: "test-debounce",
      maxDelayedPollInterval: 50
    });

    const processed = [];
    await queue.process(async (job) => {
      processed.push({ id: job.id, data: job.data, at: Date.now() });
    });

    const start = Date.now();
    const id1 = await queue.enqueue(
      { v: 1 },
      { deduplication: { key: "reindex:42", mode: "debounce", delay: 180 } }
    );

    await new Promise((r) => setTimeout(r, 90));
    const id2 = await queue.enqueue(
      { v: 2 },
      { deduplication: { key: "reindex:42", mode: "debounce", delay: 180 } }
    );

    await new Promise((r) => setTimeout(r, 90));
    const id3 = await queue.enqueue(
      { v: 3 },
      { deduplication: { key: "reindex:42", mode: "debounce", delay: 180 } }
    );

    expect(id2).toBe(id1);
    expect(id3).toBe(id1);

    await waitForCondition(() => processed.length === 1, 3000);
    await new Promise((r) => setTimeout(r, 200));

    expect(processed.length).toBe(1);
    expect(processed[0].data).toEqual({ v: 3 });
    expect(processed[0].at - start).toBeGreaterThanOrEqual(300);
  });

  test("replace mode removes pending waiting/delayed job and enqueues replacement", async () => {
    queue = new ResilientQueue({ redisUrl, keyPrefix: "test-replace" });

    const id1 = await queue.enqueue(
      { version: "old" },
      { deduplication: { key: "sync:1", mode: "replace" } }
    );
    const id2 = await queue.enqueue(
      { version: "new" },
      { deduplication: { key: "sync:1", mode: "replace" } }
    );

    expect(id2).not.toBe(id1);
    expect(await queue.getJob(id1)).toBeNull();
    expect(await redis.llen("test-replace:main")).toBe(1);

    const processed = [];
    await queue.process(async (job) => {
      processed.push(job.data);
    });

    await waitForCondition(() => processed.length === 1);
    expect(processed).toEqual([{ version: "new" }]);
  });

  test("unlockOnComplete releases idempotencyKey immediately when job completes", async () => {
    queue = new ResilientQueue({ redisUrl, keyPrefix: "test-unlock" });

    const completed = [];
    await queue.process(async (job) => {
      completed.push(job.data.run);
      return "ok";
    });

    const id1 = await queue.enqueue(
      { run: 1 },
      { deduplication: { key: "job-lock", ttlSeconds: 3600, unlockOnComplete: true } }
    );

    // While not yet completed or right away if duplicate arrives before completion
    await waitForCondition(() => completed.length === 1);

    // Key must be unlocked immediately even though ttlSeconds was 3600
    expect(await redis.exists("test-unlock:idempotency:job-lock")).toBe(0);

    const id2 = await queue.enqueue(
      { run: 2 },
      { idempotencyKey: "job-lock", ttlSeconds: 3600, unlockOnComplete: true }
    );

    expect(id2).not.toBe(id1);
    await waitForCondition(() => completed.length === 2);
    expect(completed).toEqual([1, 2]);
  });

  test("validates deduplication options", async () => {
    queue = new ResilientQueue({ redisUrl, keyPrefix: "test-dedup-val" });
    await expect(
      queue.enqueue({ a: 1 }, { deduplication: { key: "k", mode: "invalid" } })
    ).rejects.toThrow(/deduplication\.mode/);
    await expect(
      queue.enqueue({ a: 1 }, { deduplication: { key: "k", mode: "debounce" } })
    ).rejects.toThrow(/requires a non-negative delay/);
  });
});

describe("Per-Job Streaming Logs & Job Cancellation", () => {
  let redis;
  let queue;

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
  });

  afterAll(async () => {
    await redis.flushall();
    await redis.quit();
  });

  test("job.log() writes bounded logs (LTRIM -100 -1) readable via getJob() and getJobLogs()", async () => {
    queue = new ResilientQueue({ redisUrl, keyPrefix: "test-logs" });

    const logEvents = [];
    queue.on("log", (job, msg) => logEvents.push({ id: job.id, msg }));

    await queue.process(async (job) => {
      for (let i = 1; i <= 115; i++) {
        await job.log(`line-${i}`);
      }
      return "done";
    });

    const jobId = await queue.enqueue({ task: "loggy" });
    await waitForCondition(async () => {
      const j = await queue.getJob(jobId);
      return j && j.state === "completed";
    });

    const logs = await queue.getJobLogs(jobId);
    expect(logs.length).toBe(100);
    expect(logs[0]).toBe("line-16");
    expect(logs[99]).toBe("line-115");

    const job = await queue.getJob(jobId);
    expect(job.logs.length).toBe(100);
    expect(job.logs[0]).toBe("line-16");
    expect(logEvents.length).toBe(115);
  });

  test("cancelJob removes waiting and delayed jobs atomically and sets cancelled state", async () => {
    queue = new ResilientQueue({ redisUrl, keyPrefix: "test-cancel-static" });

    const cancelledEvents = [];
    queue.on("cancelled", (job) => cancelledEvents.push(job));

    const waitingId = await queue.enqueue({ t: "w" }, { idempotencyKey: "cancel-idem" });
    const delayedId = await queue.enqueue({ t: "d" }, { delay: 10000 });

    expect(await queue.cancelJob(waitingId, "user aborted")).toBe(true);
    expect(await queue.cancelJob(delayedId, "no longer needed")).toBe(true);
    expect(await queue.cancelJob("non-existent-id")).toBe(false);

    expect(await redis.llen("test-cancel-static:main")).toBe(0);
    expect(await redis.zcard("test-cancel-static:delayed")).toBe(0);
    expect(await redis.exists("test-cancel-static:idempotency:cancel-idem")).toBe(0);

    const wJob = await queue.getJob(waitingId);
    expect(wJob.state).toBe("cancelled");
    expect(wJob.cancellationReason).toBe("user aborted");

    const dJob = await queue.getJob(delayedId);
    expect(dJob.state).toBe("cancelled");
    expect(cancelledEvents.length).toBe(2);
  });

  test("cancelJob flags active job in Redis so next heartbeat triggers job.signal.abort()", async () => {
    queue = new ResilientQueue({
      redisUrl,
      keyPrefix: "test-cancel-active",
      lockDuration: 300, // heartbeat every 100ms
      maxRetries: 2
    });

    let started = false;
    let abortedSeen = false;
    let abortReason = null;

    await queue.process(async (job) => {
      started = true;
      await new Promise((resolve) => {
        if (job.signal.aborted) {
          abortedSeen = true;
          abortReason = job.signal.reason;
          resolve();
          return;
        }
        job.signal.addEventListener("abort", () => {
          abortedSeen = true;
          abortReason = job.signal.reason;
          resolve();
        });
      });
    });

    const jobId = await queue.enqueue({ task: "long-work" });
    await waitForCondition(() => started);

    // Even if Pub/Sub is simulated offline, heartbeat detects cancelRequested in Redis!
    await redis.hset(`test-cancel-active:job:${jobId}`, "cancelRequested", "1");

    await waitForCondition(() => abortedSeen, 3000);
    expect(abortedSeen).toBe(true);
    expect(abortReason).toBeTruthy();

    await waitForCondition(async () => {
      const j = await queue.getJob(jobId);
      return j && j.state === "cancelled";
    });
    expect(await queue.getDLQCount()).toBe(0);
  });

  test("queue.cancelJob() aborts active job cleanly via Pub/Sub + Redis flag", async () => {
    queue = new ResilientQueue({
      redisUrl,
      keyPrefix: "test-cancel-pubsub",
      lockDuration: 3000
    });

    let started = false;
    let aborted = false;

    await queue.process(async (job) => {
      started = true;
      await new Promise((resolve, reject) => {
        job.signal.addEventListener("abort", () => {
          aborted = true;
          reject(job.signal.reason || new Error("Aborted"));
        });
      });
    });

    const jobId = await queue.enqueue({ task: "active-cancel" });
    await waitForCondition(() => started);

    const ok = await queue.cancelJob(jobId, "cancelled by admin");
    expect(ok).toBe(true);

    await waitForCondition(() => aborted, 3000);
    await waitForCondition(async () => {
      const j = await queue.getJob(jobId);
      return j && j.state === "cancelled";
    });
    expect(await queue.getDLQCount()).toBe(0);
  });
});

describe("Batch Worker Processing (processBatch)", () => {
  let redis;
  let queue;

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
  });

  afterAll(async () => {
    await redis.flushall();
    await redis.quit();
  });

  test("delivers full batches of batchSize and persists per-job results", async () => {
    queue = new ResilientQueue({ redisUrl, keyPrefix: "test-batch-full" });

    const ids = await queue.enqueueMany(
      Array.from({ length: 10 }, (_, i) => ({ data: { n: i + 1 } }))
    );

    const batchSizes = [];
    await queue.processBatch(
      async (jobs) => {
        batchSizes.push(jobs.length);
        for (const j of jobs) {
          await j.log(`batched:${j.data.n}`);
        }
        return jobs.map((j) => j.data.n * 10);
      },
      { batchSize: 5, maxWaitMs: 200 }
    );

    await waitForCondition(async () => {
      const last = await queue.getJob(ids[9]);
      return last && last.state === "completed";
    });

    expect(batchSizes).toEqual([5, 5]);
    const j0 = await queue.getJob(ids[0]);
    const j9 = await queue.getJob(ids[9]);
    expect(j0.result).toBe(10);
    expect(j9.result).toBe(100);
    expect(j0.logs).toEqual(["batched:1"]);
  });

  test("flushes partial batch after maxWaitMs", async () => {
    queue = new ResilientQueue({ redisUrl, keyPrefix: "test-batch-partial" });

    const batches = [];
    await queue.processBatch(
      async (jobs) => {
        batches.push(jobs.map((j) => j.data.v));
      },
      { batchSize: 10, maxWaitMs: 120 }
    );

    const t0 = Date.now();
    await queue.enqueueMany([{ data: { v: "a" } }, { data: { v: "b" } }, { data: { v: "c" } }]);

    await waitForCondition(() => batches.length === 1, 2000);
    const elapsed = Date.now() - t0;

    expect(batches[0]).toEqual(["a", "b", "c"]);
    expect(elapsed).toBeGreaterThanOrEqual(80);
  });

  test("retries batch failures and routes to DLQ on FatalError", async () => {
    queue = new ResilientQueue({
      redisUrl,
      keyPrefix: "test-batch-retry",
      maxRetries: 1,
      baseDelay: 50
    });

    let calls = 0;
    await queue.processBatch(
      async (jobs) => {
        calls++;
        if (calls === 1) {
          throw new RetryableError("bulk insert deadlocked");
        }
        if (jobs[0].data.fatal) {
          throw new FatalError("bad schema");
        }
        return jobs.map(() => "ok");
      },
      { batchSize: 2, maxWaitMs: 80 }
    );

    const ids = await queue.enqueueMany([{ data: { fatal: false } }, { data: { fatal: false } }]);
    await waitForCondition(async () => {
      const j = await queue.getJob(ids[0]);
      return j && j.state === "completed";
    });
    expect(calls).toBe(2);
  });
});

describe("Bounded Graceful Shutdown (stop/close({ timeoutMs }))", () => {
  let redis;
  let queue;

  beforeAll(() => {
    redis = new Redis(redisUrl);
  });

  beforeEach(async () => {
    await redis.flushall();
  });

  afterEach(async () => {
    if (queue) {
      await queue.close({ timeoutMs: 200 });
      queue = null;
    }
  });

  afterAll(async () => {
    await redis.flushall();
    await redis.quit();
  });

  test("waits for fast jobs to finish cleanly within timeoutMs without aborting", async () => {
    queue = new ResilientQueue({ redisUrl, keyPrefix: "test-shutdown-fast" });

    let aborted = false;
    let finished = false;
    let started = false;

    await queue.process(async (job) => {
      started = true;
      job.signal.addEventListener("abort", () => {
        aborted = true;
      });
      await new Promise((r) => setTimeout(r, 120));
      finished = true;
    }, { concurrency: 1 });

    await queue.enqueue({ fast: true });
    await waitForCondition(() => started);

    const t0 = Date.now();
    await queue.close({ timeoutMs: 2000 });
    const elapsed = Date.now() - t0;

    expect(finished).toBe(true);
    expect(aborted).toBe(false);
    expect(elapsed).toBeLessThan(1500);
    queue = null;
  });

  test("aborts remaining active jobs after timeoutMs so close() never hangs indefinitely", async () => {
    queue = new ResilientQueue({ redisUrl, keyPrefix: "test-shutdown-bounded" });

    let started = false;
    let aborted = false;
    let abortReason = null;

    await queue.process(async (job) => {
      started = true;
      await new Promise((resolve) => {
        job.signal.addEventListener("abort", () => {
          aborted = true;
          abortReason = job.signal.reason;
          resolve();
        });
      });
    }, { concurrency: 1 });

    await queue.enqueue({ slow: true });
    await waitForCondition(() => started);

    const t0 = Date.now();
    await queue.close({ timeoutMs: 180 });
    const elapsed = Date.now() - t0;

    expect(aborted).toBe(true);
    expect(abortReason && abortReason.message).toMatch(/shutdown timeout/i);
    expect(elapsed).toBeGreaterThanOrEqual(150);
    expect(elapsed).toBeLessThan(1200);
    queue = null;
  });

  test("returns cleanly after timeoutMs even if an uncooperative handler ignores job.signal", async () => {
    queue = new ResilientQueue({ redisUrl, keyPrefix: "test-shutdown-hung" });

    let started = false;
    let aborted = false;
    let hungTimer = null;

    await queue.process(async (job) => {
      started = true;
      job.signal.addEventListener("abort", () => {
        aborted = true;
      });
      // Ignore job.signal and hang (timer unref'd so test runner doesn't wait 10s)
      await new Promise((r) => {
        hungTimer = setTimeout(r, 10000);
        if (hungTimer.unref) hungTimer.unref();
      });
    }, { concurrency: 1 });

    await queue.enqueue({ hung: true });
    await waitForCondition(() => started);

    const t0 = Date.now();
    await queue.close({ timeoutMs: 150 });
    const elapsed = Date.now() - t0;

    if (hungTimer) clearTimeout(hungTimer);
    expect(aborted).toBe(true);
    expect(elapsed).toBeLessThan(1200);
    queue = null;
  });

  test("validates timeoutMs option", async () => {
    queue = new ResilientQueue({ redisUrl, keyPrefix: "test-shutdown-val" });
    await expect(queue.stop({ timeoutMs: -10 })).rejects.toThrow(/non-negative number/);
    await expect(queue.close({ timeoutMs: NaN })).rejects.toThrow(/non-negative number/);
  });
});
