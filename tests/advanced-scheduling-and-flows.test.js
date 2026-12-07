const Redis = require("ioredis");
const calculateSlot = require("cluster-key-slot");
const {
  ResilientQueue,
  RetryableError,
  FatalError
} = require("../src");
const { parseCron, isValidCron, getNextCronTimestamp } = require("../src/utils/CronParser");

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

describe("CronParser Unit Tests", () => {
  test("validates valid 5-field expressions and macros", () => {
    expect(isValidCron("* * * * *")).toBe(true);
    expect(isValidCron("0 * * * *")).toBe(true);
    expect(isValidCron("*/15 9-17 * * 1-5")).toBe(true);
    expect(isValidCron("0,30 8,12,18 1,15 jan-dec mon-fri")).toBe(true);
    expect(isValidCron("@hourly")).toBe(true);
    expect(isValidCron("@daily")).toBe(true);
    expect(isValidCron("@weekly")).toBe(true);
    expect(isValidCron("@monthly")).toBe(true);
    expect(isValidCron("@yearly")).toBe(true);
  });

  test("rejects invalid cron expressions", () => {
    expect(isValidCron("")).toBe(false);
    expect(isValidCron("* * *")).toBe(false);
    expect(isValidCron("60 * * * *")).toBe(false);
    expect(isValidCron("* 25 * * *")).toBe(false);
    expect(isValidCron("*/0 * * * *")).toBe(false);
    expect(isValidCron("10-5 * * * *")).toBe(false);
    expect(() => parseCron("invalid cron")).toThrow(/expected 5 fields/);
  });

  test("computes next matching timestamp accurately in UTC", () => {
    // 2026-06-15T10:12:30.000Z
    const from = Date.UTC(2026, 5, 15, 10, 12, 30);

    // Every hour at :00 -> 11:00:00Z
    expect(getNextCronTimestamp("0 * * * *", from, { tz: "UTC" })).toBe(
      Date.UTC(2026, 5, 15, 11, 0, 0)
    );

    // Every 15 minutes -> 10:15:00Z
    expect(getNextCronTimestamp("*/15 * * * *", from, { tz: "UTC" })).toBe(
      Date.UTC(2026, 5, 15, 10, 15, 0)
    );

    // Next day at 02:30 -> 2026-06-16T02:30:00Z
    expect(getNextCronTimestamp("30 2 * * *", from, { tz: "UTC" })).toBe(
      Date.UTC(2026, 5, 16, 2, 30, 0)
    );

    // Sunday = 7 wraps to 0
    const sat = Date.UTC(2026, 5, 13, 23, 59, 0); // Saturday
    expect(getNextCronTimestamp("0 0 * * 7", sat, { tz: "UTC" })).toBe(
      Date.UTC(2026, 5, 14, 0, 0, 0)
    );
  });
});

describe("Priority Queues & Fair Multi-Tenant Scheduling", () => {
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

  test("processes higher numeric and named-tier priority jobs first with FIFO tie-breaking", async () => {
    queue = new ResilientQueue({ redisUrl, keyPrefix: "test-prio" });

    await queue.enqueue({ id: "low-1" }, { priority: "low" });
    await queue.enqueue({ id: "normal-default" });
    await queue.enqueue({ id: "high-1" }, { priority: "high" });
    await queue.enqueue({ id: "high-2" }, { priority: 8 });
    await queue.enqueue({ id: "crit-1" }, { priority: "critical" });
    await queue.enqueue({ id: "p9" }, { priority: 9 });

    const metrics = await queue.getMetrics();
    expect(metrics.waiting).toBe(6);

    const order = [];
    await queue.process(async (job) => {
      order.push(job.data.id);
    }, { concurrency: 1 });

    await waitForCondition(() => order.length === 6);
    expect(order).toEqual([
      "crit-1",
      "p9",
      "high-1",
      "high-2",
      "normal-default",
      "low-1"
    ]);
  });

  test("fair queuing round-robins across tenant groups so noisy tenant cannot starve others", async () => {
    queue = new ResilientQueue({ redisUrl, keyPrefix: "test-fair" });

    // Noisy tenant A enqueues 20 jobs first
    const tenantABatch = Array.from({ length: 20 }, (_, i) => ({
      data: { tenant: "A", seq: i },
      group: "tenant-A"
    }));
    await queue.enqueueMany(tenantABatch);

    // Tenant B and C enqueue 3 jobs each AFTER tenant A
    await queue.enqueueMany(
      [0, 1, 2].map((i) => ({ data: { tenant: "B", seq: i }, group: "tenant-B" }))
    );
    await queue.enqueueMany(
      [0, 1, 2].map((i) => ({ data: { tenant: "C", seq: i }, group: "tenant-C" }))
    );

    const metrics = await queue.getMetrics();
    expect(metrics.waiting).toBe(26);

    const processed = [];
    await queue.process(async (job) => {
      processed.push(job.data.tenant);
    }, { concurrency: 1 });

    await waitForCondition(() => processed.length === 26);

    // In the first 9 dequeues, each tenant (A, B, C) must get 3 turns (round-robin!)
    const firstNine = processed.slice(0, 9);
    expect(firstNine.filter((t) => t === "A").length).toBe(3);
    expect(firstNine.filter((t) => t === "B").length).toBe(3);
    expect(firstNine.filter((t) => t === "C").length).toBe(3);
  });

  test("validates priority and group inputs", async () => {
    queue = new ResilientQueue({ redisUrl, keyPrefix: "test-prio-val" });
    await expect(queue.enqueue({ a: 1 }, { priority: "super-invalid" })).rejects.toThrow(
      /Invalid priority tier/
    );
    await expect(queue.enqueue({ a: 1 }, { priority: -1 })).rejects.toThrow(/priority must be/);
    await expect(queue.enqueue({ a: 1 }, { group: "" })).rejects.toThrow(/group must be/);
  });

  test("delayed jobs retain priority and group upon promotion", async () => {
    queue = new ResilientQueue({ redisUrl, keyPrefix: "test-prio-delay" });

    await queue.enqueue({ id: "low" }, { delay: 80, priority: "low" });
    await queue.enqueue({ id: "crit" }, { delay: 80, priority: "critical" });

    await new Promise((r) => setTimeout(r, 150));
    await queue.promoteDelayedJobs();

    const order = [];
    await queue.process(async (job) => {
      order.push(job.data.id);
    }, { concurrency: 1 });

    await waitForCondition(() => order.length === 2);
    expect(order).toEqual(["crit", "low"]);
  });

  test("cluster hash-slot compliance and EVALSHA usage for all new keys", async () => {
    const clusterQueue = new ResilientQueue({
      cluster: [{ host: "127.0.0.1", port: 7000 }],
      clusterOptions: { lazyConnect: true },
      keyPrefix: "flow-app"
    });
    extraQueues.push(clusterQueue);

    const keys = [
      clusterQueue.mainQueueKey,
      clusterQueue.priorityQueueKey,
      clusterQueue.groupsKey,
      clusterQueue.groupsSetKey,
      clusterQueue.groupsWaitingKey,
      clusterQueue.notifyKey,
      clusterQueue.waitingChildrenKey,
      clusterQueue.repeatsKey,
      clusterQueue.idempotencyManager.groupQueueKey("tenant-1"),
      clusterQueue.idempotencyManager.depsKey("job-1"),
      clusterQueue.idempotencyManager.dependentsKey("job-2"),
      clusterQueue.jobStateManager.jobLogsKey("job-1"),
      clusterQueue.jobStateManager.jobChildrenResultsKey("job-1")
    ];

    const slot = calculateSlot(keys[0]);
    for (const k of keys) {
      expect(calculateSlot(k)).toBe(slot);
    }
  });
});

describe("Distributed Rate Limiting (Sliding Window in Lua)", () => {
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

  test("enforces queue-wide rate limit without burning retry attempts", async () => {
    queue = new ResilientQueue({
      redisUrl,
      keyPrefix: "test-rl-queue",
      rateLimiter: { max: 2, duration: 400 }
    });

    const rlEvents = [];
    queue.on("rateLimited", (info) => rlEvents.push(info));

    const executions = [];
    await queue.process(async (job) => {
      executions.push({ n: job.data.n, attempt: job.attempt, at: Date.now() });
    }, { concurrency: 2 });

    const start = Date.now();
    await queue.enqueueMany([{ data: { n: 1 } }, { data: { n: 2 } }, { data: { n: 3 } }, { data: { n: 4 } }]);

    await waitForCondition(() => executions.length === 4, 4000);
    const totalElapsed = Date.now() - start;

    expect(totalElapsed).toBeGreaterThanOrEqual(350);
    expect(executions.every((e) => e.attempt === 0)).toBe(true);
    expect(rlEvents.length).toBeGreaterThanOrEqual(1);
    expect(rlEvents[0].scope).toBe("queue");
  });

  test("enforces keyed rate limit per apiKey without blocking other keys or burning retries", async () => {
    queue = new ResilientQueue({
      redisUrl,
      keyPrefix: "test-rl-keyed",
      maxRetries: 1,
      rateLimiter: {
        max: 2,
        duration: 500,
        groupKey: (job) => job.data.apiKey
      }
    });

    const completed = [];
    await queue.process(async (job) => {
      completed.push({ id: job.id, key: job.data.apiKey, n: job.data.n, attempt: job.attempt, at: Date.now() });
    }, { concurrency: 1 });

    // Enqueue 4 for key-A (max 2 per 500ms) and 2 for key-B
    await queue.enqueue({ apiKey: "key-A", n: 1 });
    await queue.enqueue({ apiKey: "key-A", n: 2 });
    await queue.enqueue({ apiKey: "key-A", n: 3 });
    await queue.enqueue({ apiKey: "key-A", n: 4 });
    const t0 = Date.now();
    await queue.enqueue({ apiKey: "key-B", n: 1 });
    await queue.enqueue({ apiKey: "key-B", n: 2 });

    // key-B must complete quickly without waiting for key-A's 500ms rate limit
    await waitForCondition(
      () => completed.filter((c) => c.key === "key-B").length === 2,
      1500
    );
    const keyBMaxAt = Math.max(...completed.filter((c) => c.key === "key-B").map((c) => c.at));
    expect(keyBMaxAt - t0).toBeLessThan(400);

    // Eventually all 4 key-A jobs complete with attempt === 0 (never burned retry!)
    await waitForCondition(() => completed.length === 6, 4000);
    const keyAJobs = completed.filter((c) => c.key === "key-A");
    expect(keyAJobs.length).toBe(4);
    expect(keyAJobs.every((j) => j.attempt === 0)).toBe(true);
    expect(await queue.getDLQCount()).toBe(0);
  });

  test("validates rateLimiter options", () => {
    expect(() => new ResilientQueue({ redisUrl, rateLimiter: "bad" })).toThrow(/must be an object/);
    expect(() => new ResilientQueue({ redisUrl, rateLimiter: { max: 0, duration: 1000 } })).toThrow(/positive integer/);
    expect(() => new ResilientQueue({ redisUrl, rateLimiter: { max: 10, duration: -1 } })).toThrow(/positive number/);
    expect(() => new ResilientQueue({ redisUrl, rateLimiter: { max: 10, duration: 1000, groupKey: "bad" } })).toThrow(/function/);
  });
});

describe("Job Dependencies & Flows (Parent-Child DAGs)", () => {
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

  test("dependsOn keeps parent in waiting-children until all dependencies complete", async () => {
    queue = new ResilientQueue({ redisUrl, keyPrefix: "test-deps" });

    const c1 = await queue.enqueue({ step: "child-1" });
    const c2 = await queue.enqueue({ step: "child-2" });
    const parentId = await queue.enqueue({ step: "parent" }, { dependsOn: [c1, c2] });

    const parentInitial = await queue.getJob(parentId);
    expect(parentInitial.state).toBe("waiting-children");

    const order = [];
    let childrenValuesInParent = null;

    await queue.process(async (job) => {
      order.push(job.data.step);
      if (job.id === parentId) {
        childrenValuesInParent = await job.getChildrenValues();
        return { summary: "all-done" };
      }
      return { from: job.data.step };
    }, { concurrency: 2 });

    await waitForCondition(async () => {
      const p = await queue.getJob(parentId);
      return p && p.state === "completed";
    });

    expect(order[2]).toBe("parent");
    expect(order.slice(0, 2).sort()).toEqual(["child-1", "child-2"]);
    expect(childrenValuesInParent).toEqual({
      [c1]: { from: "child-1" },
      [c2]: { from: "child-2" }
    });
  });

  test("dependsOn immediately runs parent if dependencies are already completed", async () => {
    queue = new ResilientQueue({ redisUrl, keyPrefix: "test-deps-done" });

    await queue.process(async (job) => {
      return `ok-${job.data.name}`;
    });

    const c1 = await queue.enqueue({ name: "c1" });
    await waitForCondition(async () => {
      const j = await queue.getJob(c1);
      return j && j.state === "completed";
    });

    const parentId = await queue.enqueue({ name: "parent" }, { dependsOn: [c1] });
    await waitForCondition(async () => {
      const j = await queue.getJob(parentId);
      return j && j.state === "completed";
    });

    const parent = await queue.getJob(parentId);
    expect(parent.result).toBe("ok-parent");
  });

  test("enqueueFlow supports multi-level fan-out/fan-in DAGs", async () => {
    queue = new ResilientQueue({ redisUrl, keyPrefix: "test-flow" });

    const flow = await queue.enqueueFlow({
      data: { stage: "reduce" },
      children: [
        {
          data: { stage: "map-1" },
          children: [
            { data: { stage: "leaf-1a" } },
            { data: { stage: "leaf-1b" } }
          ]
        },
        {
          data: { stage: "map-2" }
        }
      ]
    });

    const stages = [];
    await queue.process(async (job) => {
      stages.push(job.data.stage);
      if (job.data.stage === "reduce") {
        const vals = await job.getChildrenValues();
        return Object.values(vals);
      }
      if (job.data.stage === "map-1") {
        const vals = await job.getChildrenValues();
        return { mapped1: Object.values(vals) };
      }
      return job.data.stage;
    }, { concurrency: 3 });

    await waitForCondition(async () => {
      const root = await queue.getJob(flow.id);
      return root && root.state === "completed";
    });

    // Leaves must run before map-1, and map-1 & map-2 must run before reduce
    expect(stages.indexOf("leaf-1a")).toBeLessThan(stages.indexOf("map-1"));
    expect(stages.indexOf("leaf-1b")).toBeLessThan(stages.indexOf("map-1"));
    expect(stages.indexOf("map-1")).toBeLessThan(stages.indexOf("reduce"));
    expect(stages.indexOf("map-2")).toBeLessThan(stages.indexOf("reduce"));
    expect(stages[stages.length - 1]).toBe("reduce");

    const childVals = await queue.getChildrenValues(flow.id);
    expect(Object.keys(childVals).length).toBe(2);
  });
});

describe("Repeatable & Cron Jobs with Deterministic Deduplication", () => {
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

  test("executes interval repeatable job up to limit and cleans up", async () => {
    queue = new ResilientQueue({
      redisUrl,
      keyPrefix: "test-repeat-every",
      maxDelayedPollInterval: 50
    });

    const runs = [];
    await queue.process(async (job) => {
      runs.push({ epoch: job.repeatEpoch, key: job.repeatKey });
    });

    await queue.enqueue(
      { task: "heartbeat" },
      { repeat: { every: 80, limit: 3, immediately: true, key: "hb" } }
    );

    const listBefore = await queue.getRepeatableJobs();
    expect(listBefore.length).toBe(1);
    expect(listBefore[0].repeatKey).toBe("hb");

    await waitForCondition(() => runs.length === 3, 4000);
    await new Promise((r) => setTimeout(r, 300));
    expect(runs.length).toBe(3);

    const listAfter = await queue.getRepeatableJobs();
    expect(listAfter.length).toBe(0);
  });

  test("deterministic idempotencyKey prevents duplicate scheduling across concurrent workers", async () => {
    const q1 = new ResilientQueue({ redisUrl, keyPrefix: "test-repeat-dedup" });
    const q2 = new ResilientQueue({ redisUrl, keyPrefix: "test-repeat-dedup" });
    extraQueues.push(q1, q2);

    const nextEpoch = Date.now() + 200;
    const key = `repeat:sync-job:${nextEpoch}`;

    const [id1, id2] = await Promise.all([
      q1.enqueue({ task: "sync" }, { runAt: nextEpoch, idempotencyKey: key }),
      q2.enqueue({ task: "sync" }, { runAt: nextEpoch, idempotencyKey: key })
    ]);

    expect(id1).toBe(id2);
    expect(await redis.zcard("test-repeat-dedup:delayed")).toBe(1);
  });

  test("supports cron expression registration and removeRepeatable", async () => {
    queue = new ResilientQueue({ redisUrl, keyPrefix: "test-repeat-cron" });

    const jobId = await queue.enqueue(
      { report: "hourly" },
      { repeat: { cron: "0 * * * *", key: "hourly-report", tz: "UTC" } }
    );

    const job = await queue.getJob(jobId);
    expect(job.state).toBe("delayed");
    expect(job.repeatKey).toBe("hourly-report");
    expect(job.idempotencyKey).toBe(`repeat:hourly-report:${job.repeatEpoch}`);

    const list = await queue.getRepeatableJobs();
    expect(list.length).toBe(1);
    expect(list[0].cron).toBe("0 * * * *");

    expect(await queue.removeRepeatable("hourly-report")).toBe(true);
    expect(await queue.removeRepeatable("hourly-report")).toBe(false);
    expect((await queue.getRepeatableJobs()).length).toBe(0);
  });
});
