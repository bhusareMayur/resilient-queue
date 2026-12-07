# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [2.4.0] - 2026-12-07

### Added
- **Priority Queues & Fair Multi-Tenant Scheduling**: Added numeric (`0–9999`) and named tier (`"critical"`, `"high"`, `"normal"`, `"medium"`, `"low"`) priority scheduling (`<keyPrefix>:priority` + `<keyPrefix>:seq` FIFO tie-breaking) and per-tenant round-robin fair queuing (`{ group: "tenant-A" }`) across `<keyPrefix>:groups` and `<keyPrefix>:group:<id>` in Lua (`rqDequeueBatch`).
- **Distributed Rate Limiting (Sliding Window in Lua)**: Added queue-wide and keyed (`groupKey(job)`) sliding-window rate limiting (`rateLimiter: { max, duration, groupKey }`) enforced atomically in Lua (`rqDequeueBatch` and `rqCheckAndDeferRateLimit`), deferring rate-limited jobs without incrementing `attempt` or burning retries, plus `"rateLimited"` lifecycle events.
- **Job Dependencies & Lightweight Flows (Parent–Child DAGs)**: Added `dependsOn: [jobId1, ...]` on `enqueue()` and recursive `enqueueFlow({ data, children })` backed by `<keyPrefix>:deps:<parentId>`, `<keyPrefix>:dependents:<childId>`, `<keyPrefix>:waiting_children`, atomic Lua parent transition (`rqCompleteDependency`), and `job.getChildrenValues()` / `queue.getChildrenValues(id)`.
- **Repeatable & Cron Jobs with Deterministic Deduplication**: Added zero-dependency 5-field cron parser (`src/utils/CronParser.js`) and `{ repeat: { every | cron, key?, limit?, startDate?, endDate?, immediately?, tz? } }` using deterministic `idempotencyKey = repeat:<key>:<nextEpoch>`, plus `queue.getRepeatableJobs()` and `queue.removeRepeatable(repeatKey)`.
- **Debouncing & Coalescing (Smart Deduplication Modes)**: Extended `idempotencyKey` with `deduplication: { key, mode: "drop" | "debounce" | "replace", delay, ttlSeconds, unlockOnComplete }` and top-level `unlockOnComplete` via atomic Lua scripts (`rqDebounceEnqueue`, `rqReplaceEnqueue`, `rqReleaseIdempotency`).
- **Per-Job Streaming Logs & Job Cancellation**: Added `job.log(msg)` (`rqAddJobLog`: `RPUSH` + `LTRIM -maxLogEntries -1` on `<keyPrefix>:job:<id>:logs`), `queue.getJobLogs(id, options)`, `"log"` / `"cancelled"` events, `JobCancelledError`, and `queue.cancelJob(id, reason)` for atomic waiting/delayed/waiting-children removal and heartbeat/Pub/Sub active job `AbortSignal` cancellation.
- **Batch Worker Processing (`processBatch`)**: Added `queue.processBatch(handler, { batchSize, maxWaitMs, concurrency, ... })` for bulk processing using atomic Lua batch dequeue.
- **Bounded Graceful Shutdown (`stop({ timeoutMs })` & `close({ timeoutMs })`)**: Added `{ timeoutMs = 10000 }` grace period to `stop()` and `close()` that aborts remaining active job `AbortController`s after timeout so Kubernetes `SIGTERM` drains cleanly.

---

## [2.3.0] - 2026-12-07

### Added
- **Declarative Retry Delays (`delays`)**: Added Redis-serializable per-attempt delay schedules (`delays: number[]`) for distributed-safe per-job backoff configuration across worker restarts and multiple processes.
- **Timeout Grace Period (`timeoutGracePeriod`)**: Added configurable cooperative cleanup grace period on job timeout (default `Math.min(5000, lockDuration)`), preventing hung handlers from holding worker concurrency slots for the full `lockDuration`.
- **Redis Cluster Auto Hash-Tag Guard (`autoHashTag`)**: Added cluster mode detection in `RedisClient` that automatically wraps untagged `keyPrefix` values as `{keyPrefix}` (`autoHashTag: true` by default) or emits a `RESILIENT_QUEUE_CLUSTER_HASHTAG` warning when disabled.
- **Adaptive Delayed Scheduler (`maxDelayedPollInterval`)**: Added Pub/Sub early wakeups on `<keyPrefix>:control` and adaptive sleep bounded by `maxDelayedPollInterval` (default `5000` ms) using the next scheduled ZSET timestamp (`ZRANGE 0 0 WITHSCORES`).

### Changed
- **Zero `uuid` Runtime Dependency**: Replaced `uuid` with Node.js built-in `node:crypto` (`randomUUID()`), leaving `ioredis` as the sole runtime dependency (requires Node.js 18+).
- **Cached Lua Script Execution (`EVALSHA`)**: Registered all 20 Lua scripts once via `ioredis` `defineCommand` (with `eval` fallback for minimal mocks), eliminating repeated script payload transfers and Lua re-parsing.
- **ID-Referenced Queues & Single-Round-Trip `enqueue()`**: Switched `main`, `delayed`, `active`, and `dlq` lists/sorted sets to store `jobId` references while keeping job payloads once in `<keyPrefix>:job:<id>`. Eliminated `RESET_JOB_LUA` and `cjson.decode` loops in Lua, cut Redis memory usage roughly in half, and made `enqueue()` / `enqueueMany()` atomic single-round-trip operations with zero orphan hashes.
- **Pub/Sub Pause/Resume Control Channel**: Replaced per-job `GET <keyPrefix>:paused` round-trips and 50ms resume polling with `<keyPrefix>:control` Pub/Sub notifications and an initial startup sync.
- **Strict Redis Cluster Key Declaration**: Removed all dynamic key construction (`.. ':job:' ..`) inside Lua so every accessed key is explicitly declared in `KEYS`.

### Fixed
- **In-Memory Custom Backoff Cleanup**: Fixed `customJobBackoffFns` leaks on `removeDLQJob()`, `purgeDLQ()`, and idempotent duplicate rejections in `enqueue()` / `enqueueMany()`, and cleared timeout grace timers cleanly on settlement.

---

## [2.2.0] - 2026-10-20

### Added
- **Job State Persistence & `getJob()`**: Persist job lifecycle states (`waiting`, `active`, `delayed`, `completed`, `failed`) and complete execution records in Redis (`rq:job:<id>`). Inspect live and past job states, return values, failure reasons, and execution metadata via `queue.getJob(jobId)`.
- **Real-Time Job Progress Tracking**: Report progress during job execution via `job.updateProgress(progress)` inside worker handlers or `queue.updateJobProgress(jobId, progress)`. Supports numeric progress percentages (0–100) or structured metadata objects with automatic `progress` event emission across listeners.
- **Configurable Job Retention Policies**: Added granular retention policies via `removeOnComplete` and `removeOnFail` configurable at queue initialization or per-job enqueuing:
  - Boolean: `true` for immediate removal on completion/failure; `false` to retain indefinitely.
  - Count-based retention: Retain the last `N` completed/failed jobs using Redis Sorted Sets (`rq:completed`, `rq:failed`).
  - Age-based retention: Automatically expire job records after a configured TTL in seconds (`{ age: seconds }` or combined `{ count: N, age: seconds }`).
- **`progress` Lifecycle Event**: Added `queue.on("progress", (job, progress) => { ... })` lifecycle event with safe listener error boundary protection.
- **TypeScript Type Definitions**: Complete TypeScript typings in `index.d.ts` for `JobState`, `JobProgress`, `RetentionOption`, `RetentionPolicy`, `getJob()`, and `job.updateProgress()`.

### Fixed
- **Test Suite Stability**: Resolved active metric race conditions and connection leaks in metrics and pause test suites (`tests/metrics-and-pause.test.js`).

---

## [2.0.2] - 2026-10-17

### Changed
- Migrated repository URLs, bug tracker, and homepage to the official `resilient-queue` GitHub organization.
- Updated license and documentation copyright attribution to `Resilient Queue`.
- Updated contributing guidelines and security advisory links.

---

## [2.0.1] - 2026-10-17

### Documentation
- Reaffirmed active project maintenance status and added production-ready badges in `README.md`.
- Updated `CONTRIBUTING.md` guidelines to reflect an active development roadmap and welcoming contribution posture.

---

## [2.0.0] - 2026-10-17

### Added
- **Real-Time Queue Metrics**: Retrieve waiting, active, delayed, and dead-letter queue job counts in a single network round-trip via `queue.getMetrics()`.
- **Distributed Pause & Resume**: Pause and resume job consumption locally and across distributed worker nodes with atomic Redis coordination (`pause()`, `resume()`, `isPaused()`), active-job draining, and race-safe rollback.
- **Configurable Retry Backoff Engine**: Added configurable backoff strategies (exponential, fixed, linear), jitter algorithms (full, equal, none), configurable delay caps (`maxDelay`), and per-job dynamic backoff overrides.
- **Lifecycle Events Observability**: Native Node.js `EventEmitter` lifecycle hooks (`completed`, `failed`, `retrying`, `dlq`, `stalled`, `paused`, `resumed`) with isolated listener safety and zero queue corruption.
- **Job Execution Timeouts**: Configurable execution timeouts (`jobTimeout`) with cooperative cancellation via `AbortSignal`, `JobTimeoutError`, automatic retry/DLQ routing, and safe lock retention.
- **Scheduled Delayed Jobs**: Direct job scheduling via `delay` and `runAt` backed by Redis Sorted Sets (`rq:delayed`) and atomic Lua promotion.
- **High-Throughput Batch Enqueuing**: Pipeline-backed batch enqueuing via `queue.enqueueMany()` for 50x–100x throughput boost.
- **Native Dead-Letter Queue (DLQ) Management**: Comprehensive DLQ inspection and remediation API (`getDLQ`, `getDLQCount`, `retryDLQJob`, `retryAllDLQ`, `removeDLQJob`, `purgeDLQ`).
- **Flexible Redis Connection Support**: Initialize `ResilientQueue` using connection URLs, `ioredis` options objects, existing client instances, dedicated producer/consumer pairs, or Redis Cluster configurations with hash tag support.
- **Stalled Job Protection & Worker Crash Recovery**: Active visibility heartbeats renew job locks in `rq:locks`; background scheduler recovers abandoned jobs from `rq:active` via atomic Lua script.
- **Per-Dequeue Fencing Tokens**: Unique `lockToken` assigned per dequeue in `rq:lock_tokens` to prevent stale workers from releasing or renewing successor workers' locks.
- **Lease Loss Detection**: Surface revoked or expired leases to handlers via `job.isLeaseLost` and `job.signal` (`AbortSignal`).
- **External Stalled Metadata Tracking**: Store recovery metadata in `rq:stalled_meta` to keep raw JSON job payloads intact and prevent Lua `cjson` array corruption.
- **Poison Pill Routing**: Automatically route jobs that exceed `maxStalledCount` straight to `rq:dlq`.
- **TypeScript Type Definitions**: Complete TypeScript typings exported via `index.d.ts`.
- **Job Metadata API**: Added `queue.getJobMetadata(jobId)` to inspect recovery and failure metadata.

### Changed
- Defense-in-depth dequeue-time idempotency now checks `job.id` against registered candidate ID on initial attempt.
- Worker concurrency now uses an in-memory worker pool with `Promise.race` backpressure over a single consumer socket.

---

## [1.2.3] - 2026-10-14

### Fixed
- Resolved worker concurrency Redis socket bottleneck by replacing multi-connection worker model with an in-memory worker pool using `Promise.race` backpressure over a single consumer connection.

### Documentation
- Overhauled `README.md` to reflect actual codebase architecture, APIs, and Redis key layout.

---

## [1.2.2] - 2026-10-10

### Fixed
- Persisted delayed retries in Redis Sorted Set (`rq:delayed`) so scheduled retries survive queue restarts and server reboots.
- Implemented atomic Lua promotion script for transferring due retries from `rq:delayed` to `rq:main`.

---

## [1.2.1] - 2026-10-10

### Fixed
- Resolved worker loop syntax errors and improved error boundary handling.

### Security
- Updated dependencies (`ioredis`, `uuid`, `jest`) to resolve security vulnerabilities.

---

## [1.2.0] - 2026-02-18

### Changed
- Updated graceful shutdown in `queue.close()` to await active in-flight worker execution before disconnecting.

### Documentation
- Added maintenance mode notice to repository.

---

## [1.1.0] - 2026-02-18

### Added
- Added worker concurrency support via the `concurrency` option in `queue.process(handler, options)`.

---

## [1.0.3] - 2026-02-17

### Fixed
- Corrected repository URL in `package.json`.

---

## [1.0.2] - 2026-02-17

### Fixed
- Cleaned up package metadata.

---

## [1.0.1] - 2026-02-17

### Documentation
- Updated repository and documentation links.

---

## [1.0.0] - 2026-02-15

### Added
- Initial stable release of `@mayurbhusare/resilient-queue`.
- Core `ResilientQueue` class backed by Redis FIFO list.
- Dedicated producer and consumer dual Redis connection architecture.
- Custom `RetryableError` and `FatalError` classes.
- Exponential backoff retry handling with configurable `maxRetries` and `baseDelay`.
- Dead-Letter Queue (`<keyPrefix>:dlq`) routing for unhandled errors and exhausted retries.
- Idempotency manager with Redis `SET NX` support.
- Graceful worker shutdown via `stop()` and `close()`.
- Jest test suite with in-band execution.
