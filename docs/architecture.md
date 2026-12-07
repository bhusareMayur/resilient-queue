# Architecture & Internals

This document details the internal design, concurrency model, data flow, and distributed systems patterns implemented in `@mayurbhusare/resilient-queue`.

---

## Table of Contents

- [Design Philosophy](#design-philosophy)
- [System Architecture Diagram](#system-architecture-diagram)
- [Dual Redis Connection Model](#dual-redis-connection-model)
- [In-Memory Worker Concurrency Pool](#in-memory-worker-concurrency-pool)
- [Reliable Queue Pattern & Crash Durability](#reliable-queue-pattern-crash-durability)
  - [Atomic Dequeue](#atomic-dequeue)
  - [Visibility Locks & Heartbeat Renewal](#visibility-locks-heartbeat-renewal)
  - [Per-Dequeue Fencing Tokens](#per-dequeue-fencing-tokens)
  - [Lease Loss Detection & AbortSignal](#lease-loss-detection-abortsignal)
  - [Stalled Job Recovery Scheduler](#stalled-job-recovery-scheduler)
  - [Preserving Pristine Raw Payloads](#preserving-pristine-raw-payloads)
  - [Poison Pill Protection](#poison-pill-protection)
- [Crash-Durable Delayed Retries](#crash-durable-delayed-retries)
- [Atomic Enqueue-Time Idempotency](#atomic-enqueue-time-idempotency)
- [Dead-Letter Queue (DLQ) Lifecycle](#dead-letter-queue-dlq-lifecycle)

---

## Design Philosophy

Traditional in-memory or Redis `BLPOP` queues suffer from critical limitations in distributed production environments:
1. **Data Loss on Worker Crash**: If a worker dequeues a job via `BLPOP` and crashes immediately (due to OOM, `SIGKILL`, or hardware failure), the job is permanently lost.
2. **Volatile Timers**: Retries scheduled using Node.js `setTimeout` memory timers vanish if the worker restarts.
3. **Socket Bottlenecks**: Creating a separate Redis socket per concurrent worker thread quickly exhausts Redis connection limits.
4. **Stale Execution (Split-Brain)**: Delayed or paused workers can wake up and release or overwrite locks belonging to successor workers.

`ResilientQueue` addresses these challenges with zero heavy frameworks, relying solely on `ioredis`, Node.js built-in `node:crypto`, and atomic Redis primitives (cached `EVALSHA` Lua scripts via `defineCommand`, `BLMOVE`, ID-referenced lists/sorted sets, and Pub/Sub control channels).

---

## System Architecture Diagram

```mermaid
flowchart TD
    subgraph Producer Flow
        P[queue.enqueue] -->|Atomic Lua Check| IDEM{Idempotency Key Exists?}
        IDEM -- "Yes (Duplicate)" --> RET[Return Existing Job ID]
        IDEM -- "No" --> REG[Register Key in rq:idempotency\nRPUSH to rq:main]
    end

    REG --> MAIN[(rq:main)]

    subgraph Consumer Flow
        MAIN -->|Atomic BLMOVE 1s| ACTIVE[(rq:active)]
        ACTIVE --> ACQ[Acquire Lock in rq:locks\nGenerate lockToken in rq:lock_tokens]
        ACQ --> VERIFY{attempt == 0 & stalled == 0?}
        VERIFY -- "Duplicate Mismatch" --> DISCARD[Discard & Release Lock]
        VERIFY -- "Valid" --> EXEC[Execute Handler & Run Heartbeat]
    end

    subgraph Job Outcomes
        EXEC -->|Success| CLEAN[Release Lock & LREM from rq:active]
        EXEC -->|Throws RetryableError| RETRY{attempt <= maxRetries?}
        EXEC -->|Throws FatalError / Unhandled| DLQ_PUSH[RPUSH to rq:dlq]
        RETRY -- Yes --> DELAYED[(rq:delayed\nZSET: score = now + delay)]
        RETRY -- No --> DLQ_PUSH
    end

    DELAYED -.->|Periodic Atomic Lua Promotion| MAIN

    subgraph Stalled Recovery
        LOCKS[(rq:locks)] -.->|Lock Expired / Worker Dead?| REC_LUA[Atomic Lua Recovery]
        REC_LUA -->|stalledCount <= maxStalledCount| MAIN
        REC_LUA -->|stalledCount > maxStalledCount| DLQ_PUSH
    end
```

---

## Dual Redis Connection Model

Redis commands are executed sequentially per connection socket. A connection executing a blocking command (such as `BLMOVE` or `BRPOPLPUSH`) is held open by the Redis server until a job is pushed or the timeout expires.

Because a blocked socket cannot execute other commands (and a subscribed socket cannot run regular commands), `ResilientQueue` separates connections by role:

```mermaid
graph LR
    subgraph ResilientQueue Instance
        ProducerConn[Producer Connection\nNon-blocking Writes, EVALSHA & PUBLISH]
        ConsumerConn[Consumer Connection\nDedicated Blocking Reads]
        SubConn[Subscriber Connection\nControl Pub/Sub Channel]
    end

    subgraph Redis Server
        MainQ[(rq:main)]
        ActiveQ[(rq:active)]
        Locks[(rq:locks)]
        Delayed[(rq:delayed)]
        DLQ[(rq:dlq)]
        JobHash[(rq:job:id)]
        ControlCh((rq:control))
    end

    ProducerConn -->|EVALSHA, HSET, ZADD, PUBLISH| MainQ
    ProducerConn -->|EVALSHA, ZADD| Delayed
    ProducerConn -->|RPUSH| DLQ
    ProducerConn -->|Heartbeat EVALSHA| Locks
    ProducerConn -->|HGETALL, HSET| JobHash
    ConsumerConn -->|BLMOVE 1s| ActiveQ
    ControlCh -->|pause / resume / delayed| SubConn
```

1. **Producer Connection**: Reserved for immediate commands (`EVALSHA` Lua scripts, `HGETALL`, `HSET`, `ZADD`, `PUBLISH`, heartbeats, DLQ routing).
2. **Consumer Connection**: Exclusively reserved for blocking reads (`BLMOVE` / `BRPOPLPUSH`).
3. **Subscriber Connection** *(created when `process()` starts)*: Subscribes to `<keyPrefix>:control` for instant distributed `pause`/`resume` notifications and early adaptive delayed-scheduler wakeups, eliminating per-job `GET rq:paused` round-trips and idle polling.

This guarantees that enqueuing new jobs, heartbeating active locks, and promoting retries are never blocked by an idle consumer waiting for work.

---

## In-Memory Worker Concurrency Pool

Naive queue implementations often open a separate Redis socket per concurrent worker thread. With 50 instances each running 20 concurrent workers, this consumes $50 \times 20 = 1{,}000$ active Redis connections.

`ResilientQueue` solves this using a **single consumer connection** with an in-memory worker pool:
- Workers are orchestrated by a single fetcher loop.
- Dequeued jobs are placed in an internal `Set` of active Promises (`this.activeJobs`).
- When `this.activeJobs.size >= concurrency`, the fetcher pauses using `await Promise.race(this.activeJobs)`.
- As soon as any running job settles, a slot opens up, and the fetcher immediately pulls the next job.

This maintains high concurrency with predictable, constant connection overhead: **exactly 2 Redis connections per process**, regardless of the configured concurrency level.

---

## Reliable Queue Pattern & Crash Durability

### Atomic Dequeue

Jobs are fetched using Redis `BLMOVE` (Redis 6.2+) with automatic fallback to `BRPOPLPUSH` for Redis 5.x:

```redis
BLMOVE rq:main rq:active LEFT RIGHT 1
```

This ensures atomicity:
- The job is moved from `rq:main` to `rq:active` in a single Redis operation.
- **The job is never deleted from Redis during execution.**
- If the worker process is killed (`SIGKILL`, OOM, reboot), the job remains in `rq:active`.

### Visibility Locks & Heartbeat Renewal

Immediately upon dequeuing:
1. The worker records a visibility lock in `rq:locks` with an expiration timestamp (`Date.now() + lockDuration`).
2. A lightweight background timer (`setInterval`) fires at one-third of the lock duration (`Math.floor(lockDuration / 3)`), refreshing the timestamp in `rq:locks` as long as the worker remains alive.

### Per-Dequeue Fencing Tokens

In distributed environments, a worker may experience a stop-the-world garbage collection pause or network blip exceeding its `lockDuration`. During this pause, the recovery scheduler may declare the job stalled and assign it to a successor worker.

To prevent the stale worker from releasing or renewing the successor worker's lock when it wakes up, each dequeue generates a unique **fencing token** (`lockToken` UUID):
- The token is recorded in `rq:lock_tokens`.
- Lock renewal (`renewLock`) and lock release (`releaseLock`) execute atomic Lua scripts that verify that the caller's `lockToken` matches the token currently stored in `rq:lock_tokens`.
- If the token does not match, the operation fails safely without altering successor state.

### Lease Loss Detection & AbortSignal

When a worker's lock token is superseded or expires:
1. The heartbeat detects renewal failure.
2. The queue sets `job.isLeaseLost = true`.
3. If an `AbortController` was attached, `job.signal` is triggered with an abort reason.

Handlers can inspect `job.signal.aborted` or pass `job.signal` to abort-aware APIs (such as `fetch`) to terminate work immediately upon lease loss.

### Stalled Job Recovery Scheduler

A background scheduler periodically runs the `recoverStalledJobs` Lua script:
1. Finds jobs in `rq:locks` whose score is $\le \text{Date.now()}$.
2. Matches each expired ID to an entry in `rq:active`.
3. Atomically removes the job from `rq:active`, cleans up its expired lock and token, and either re-queues it into `rq:main` or routes it to `rq:dlq`.

### ID-Referenced Storage & Pristine Payloads

`ResilientQueue` stores job payloads and metadata once in `<keyPrefix>:job:<id>` (Redis Hash). The `<keyPrefix>:main`, `<keyPrefix>:active`, `<keyPrefix>:delayed`, and `<keyPrefix>:dlq` structures store **only the `jobId` string** rather than duplicating serialized JSON payloads:
- Cuts Redis memory usage roughly in half and eliminates `cjson.decode` loops inside Redis's single-threaded Lua engine.
- Enables single-round-trip atomic `enqueue()` (creating the hash and pushing the ID in one `EVALSHA` Lua call, leaving zero orphan hashes on idempotent duplicates or errors).
- Keeps `retryDLQJob` and `recoverStalledJobs` fast and corruption-free without `cjson` array-mutation bugs (`[]` -> `{}`).
- All Lua scripts register once via `ioredis` `defineCommand` (`EVALSHA` with `NOSCRIPT` fallback) and explicitly declare every accessed Redis key in `KEYS` for full Redis Cluster and Redis 7 ACL compliance.

### Poison Pill Protection

If a corrupted job causes workers to crash repeatedly, the recovery scheduler tracks `stalledCount`. When `stalledCount > maxStalledCount` (default: `1`), the job is diverted straight to `rq:dlq` with a diagnostic failure reason, preventing infinite crash loops.

---

## Crash-Durable Delayed Retries

When a handler throws a `RetryableError` and retry attempts remain:
1. The retry delay is computed using exponential backoff:
   $$\text{delay} = \text{baseDelay} \times 2^{\text{attempt}}$$
2. The job ID is persisted into a Redis Sorted Set (`rq:delayed`) where the **score is the execution timestamp** (`Date.now() + delay`), and its hash state in `rq:job:<id>` is updated to `"delayed"` atomically.
3. An adaptive promotion scheduler runs `promoteDueRetriesWithMeta()` via `EVALSHA`:
   - Atomically promotes due IDs (`ZRANGEBYSCORE ...` -> `ZREM` + `RPUSH`) and returns the score of the next scheduled item (`ZRANGE 0 0 WITHSCORES`).
   - Sleeps until `min(nextScore - now, maxDelayedPollInterval)` (default 5s cap) instead of busy-polling every 100ms, waking early via `<keyPrefix>:control` Pub/Sub only when an earlier delayed job is enqueued.

Because retries are stored directly in Redis rather than in-memory Node.js timers, scheduled retries survive process reboots and redeployments.

---

## Atomic Enqueue-Time Idempotency

When `queue.enqueue(data, { idempotencyKey, ttlSeconds })` is called:
1. An atomic Redis Lua script executes against `rq:idempotency:<idempotencyKey>`:
   - If the key exists, Redis immediately returns the existing job ID without pushing a new job.
   - If the key does not exist, Redis sets the key to the candidate job ID (with optional `EX` expiration) and pushes the job payload to `rq:main`.
2. As a defense-in-depth measure, workers verify during dequeue that the job ID matches the registered idempotency key on initial execution (`attempt === 0`).
3. Subsequent retries (`attempt > 0`) and recovered stalled jobs (`stalledCount > 0`) bypass idempotency checks, ensuring in-flight jobs run to completion.

---

## Dead-Letter Queue (DLQ) Lifecycle

Jobs are routed to `rq:dlq` under four conditions:
1. A handler throws a `FatalError`.
2. A handler throws an unhandled error that does not inherit from `RetryableError`.
3. A job exceeds `maxRetries` following successive `RetryableError` throws.
4. A job exceeds `maxStalledCount` following worker crashes.

DLQ entries preserve the entire original payload, appended with diagnostic properties:
- `failedAt`: Unix timestamp in milliseconds when the job entered the DLQ.
- `failureReason`: Description of the error or stall threshold exceeded.
- `lastError`: Error message from previous attempts.
- `attempt`: Final attempt count.

---

## Priority Queues, Fair Scheduling & Rate Limiting

### Priority & Fair Round-Robin Dequeue (`rqDequeueBatch`)
- Prioritized jobs are stored in `<keyPrefix>:priority` (Sorted Set) using score `(10000 - priority) * 1e10 + (seq % 1e10)` for strict FIFO tie-breaking within each priority level.
- Tenant-isolated jobs (`{ group: "tenant-A" }`) are stored in `<keyPrefix>:group:<id>` and coordinated via `<keyPrefix>:groups` + `<keyPrefix>:groups_set`. On each dequeue, Lua pops the head group, pops 1 job from that group, and rotates the group back to the tail if items remain — preventing noisy tenants from starving others.
- Standard un-prioritized, un-grouped jobs remain in `<keyPrefix>:main`.
- When all queues are empty, the consumer connection waits on `<keyPrefix>:notify` via `BLPOP`, waking immediately on new enqueues or promotions.

### Distributed Sliding-Window Rate Limiting
- **Queue-wide (`!groupKey`)**: Checked atomically inside `rqDequeueBatch` via a sliding-window ZSET (`<keyPrefix>:ratelimit:__queue__`). When limited, Lua returns the exact wait TTL without popping jobs or burning retry attempts.
- **Keyed (`groupKey(job)`)**: Checked atomically via `rqCheckAndDeferRateLimit`. When limited, the job is moved back to `<keyPrefix>:delayed` at `now + waitMs` without incrementing `attempt`.

### Parent–Child DAGs (`waiting-children`)
- Parent jobs with `dependsOn` or `enqueueFlow()` remain in `<keyPrefix>:waiting_children` while `<keyPrefix>:deps:<parentId>` has `SCARD > 0`.
- When a child completes, `rqCompleteDependency` atomically removes the child ID, stores its serialized result in `<keyPrefix>:job:<parentId>:children_results`, and transitions the parent into the active scheduling queues as soon as `SCARD` reaches `0`.

### Bounded Graceful Shutdown
- `stop({ timeoutMs = 10000 })` and `close({ timeoutMs = 10000 })` break out of idle concurrency/pause waits immediately and allow in-flight active jobs up to `timeoutMs` to finish before triggering `abortController.abort()` on remaining active jobs.
