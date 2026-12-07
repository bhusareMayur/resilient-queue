import { EventEmitter } from "events";
import type { Redis, Cluster, RedisOptions, ClusterOptions, ClusterNode } from "ioredis";

/**
 * Lifecycle states of a job.
 */
export type JobState =
  | "waiting"
  | "active"
  | "delayed"
  | "waiting-children"
  | "completed"
  | "failed"
  | "cancelled";

/**
 * Named priority tiers mapped to numeric priorities (critical=10, high=8, normal=5, medium=5, low=2).
 */
export type PriorityTier = "critical" | "high" | "normal" | "medium" | "low";

/**
 * Priority value: numeric priority (0–9999, higher runs first) or named tier.
 */
export type JobPriority = number | PriorityTier;

/**
 * Distributed rate limiter configuration (sliding window in Lua).
 */
export interface RateLimiterOptions<T = any> {
  /**
   * Maximum number of jobs allowed within the duration window.
   */
  max: number;

  /**
   * Sliding window duration in milliseconds.
   */
  duration: number;

  /**
   * Optional key selector for per-tenant / per-API-key rate limits.
   * When omitted, the rate limit applies queue-wide.
   */
  groupKey?: (job: Job<T>) => string | number | null | undefined | Promise<string | number | null | undefined>;
}

/**
 * Smart deduplication configuration extending idempotencyKey.
 */
export interface DeduplicationOptions {
  /**
   * Unique deduplication key.
   */
  key: string;

  /**
   * Deduplication mode:
   * - "drop" (default): Keep existing job and return its ID.
   * - "debounce": Push delayed execution window forward when a new event arrives.
   * - "replace": Remove pending waiting/delayed job and enqueue the new job.
   */
  mode?: "drop" | "debounce" | "replace";

  /**
   * Delay in milliseconds for debounce mode (or fallback delay).
   */
  delay?: number;

  /**
   * Optional TTL in seconds for the deduplication key in Redis.
   */
  ttlSeconds?: number | null;

  /**
   * Release the deduplication key immediately once the job completes.
   */
  unlockOnComplete?: boolean;
}

/**
 * Repeat / cron schedule configuration.
 */
export interface RepeatOptions {
  /**
   * Fixed repeat interval in milliseconds (mutually exclusive with `cron`).
   */
  every?: number;

  /**
   * Standard 5-field cron expression (e.g. "0 * * * *") or macro ("@hourly", "@daily", etc.).
   */
  cron?: string;

  /**
   * Optional explicit repeat key used in deterministic idempotency keys (`repeat:<key>:<epoch>`).
   */
  key?: string;

  /**
   * Maximum total number of executions before stopping.
   */
  limit?: number;

  /**
   * Earliest start Date or timestamp in milliseconds.
   */
  startDate?: Date | number;

  /**
   * Optional end Date or timestamp in milliseconds after which repeating stops.
   */
  endDate?: Date | number;

  /**
   * Schedule the first run immediately instead of waiting one interval/tick.
   */
  immediately?: boolean;

  /**
   * Timezone mode for cron evaluation ("UTC" or local).
   */
  tz?: "UTC" | "local";

  /**
   * TTL in seconds for each tick's deterministic idempotency key.
   */
  ttlSeconds?: number;
}

/**
 * Flow node specification for `enqueueFlow()`.
 */
export interface FlowJobSpec<T = any> extends EnqueueOptions {
  /**
   * Job payload data.
   */
  data: T;

  /**
   * Optional child jobs that must complete before this parent job becomes eligible.
   */
  children?: FlowJobSpec<any>[];

  /**
   * Optional enqueue options object overriding flat properties.
   */
  options?: EnqueueOptions;

  /**
   * Alias for options.
   */
  opts?: EnqueueOptions;
}

/**
 * Result tree returned by `enqueueFlow()`.
 */
export interface FlowJobResult {
  id: string;
  jobId: string;
  children: FlowJobResult[];
}

/**
 * Options for graceful shutdown in `stop()` and `close()`.
 */
export interface ShutdownOptions {
  /**
   * Maximum time in milliseconds to wait for active jobs before aborting their signals.
   * @default 10000
   */
  timeoutMs?: number | null;
}

/**
 * Options for reading bounded job logs via `getJobLogs()`.
 */
export interface GetJobLogsOptions {
  start?: number;
  end?: number;
}

/**
 * Options for batch worker processing via `processBatch()`.
 */
export interface ProcessBatchOptions<T = any> extends ProcessOptions<T> {
  /**
   * Maximum number of jobs delivered in each batch.
   * @default 10
   */
  batchSize?: number;

  /**
   * Maximum milliseconds to wait to fill a partial batch before dispatching.
   * @default 250
   */
  maxWaitMs?: number;
}

/**
 * Retention policy configuration for completed or failed jobs.
 */
export interface RetentionPolicy {
  /**
   * Maximum age in seconds before the job hash is automatically removed.
   */
  age?: number;

  /**
   * Maximum number of jobs to retain (older jobs are trimmed).
   */
  count?: number;
}

/**
 * Retention option: boolean (true = remove immediately, false = keep indefinitely),
 * number (max count to keep), or RetentionPolicy object ({ age, count }).
 */
export type RetentionOption = boolean | number | RetentionPolicy;

/**
 * Represents a queued job.
 */
export interface Job<T = any> {
  /**
   * Unique UUID v4 identifying the job.
   */
  id: string;

  /**
   * The user-provided job payload.
   */
  data: T;

  /**
   * The number of retry attempts executed so far (starts at 0 on initial try).
   */
  attempt: number;

  /**
   * Current lifecycle state of the job ("waiting" | "active" | "delayed" | "completed" | "failed").
   */
  state?: JobState;

  /**
   * Current execution progress percentage (0–100).
   */
  progress?: number;

  /**
   * Result or return value from successful job completion.
   */
  result?: any;

  /**
   * Alias for result.
   */
  returnValue?: any;

  /**
   * Diagnostic reason or error message describing why the job failed.
   */
  failureReason?: string;

  /**
   * Unix timestamp (in milliseconds) when the job execution started.
   */
  startedAt?: number;

  /**
   * Unix timestamp (in milliseconds) when the job finished successfully.
   */
  completedAt?: number;

  /**
   * Unix timestamp (in milliseconds) when the job failed.
   */
  failedAt?: number;

  /**
   * Retention policy for when the job completes successfully.
   */
  removeOnComplete?: RetentionOption;

  /**
   * Retention policy for when the job fails.
   */
  removeOnFail?: RetentionOption;

  /**
   * Updates the job's progress in Redis (0–100) and emits a "progress" event on the queue.
   *
   * @param progress Progress percentage between 0 and 100.
   */
  updateProgress?: (progress: number) => Promise<void>;

  /**
   * Appends a log line to the job's bounded Redis log list (RPUSH + LTRIM).
   */
  log?: (message: string | any) => Promise<void>;

  /**
   * Bounded list of log lines persisted for this job.
   */
  logs?: string[];

  /**
   * Retrieves completed return values of child jobs (keyed by child job ID) for flow parents.
   */
  getChildrenValues?: () => Promise<Record<string, any>>;

  /**
   * Numeric priority assigned to this job (if prioritized).
   */
  priority?: number;

  /**
   * Fair-queuing tenant/group identifier (if grouped).
   */
  group?: string;

  /**
   * List of dependency job IDs this job waited/waits on.
   */
  dependsOn?: string[];

  /**
   * Parent flow job ID if created via enqueueFlow().
   */
  parentId?: string;

  /**
   * Whether idempotency key is released immediately upon completion.
   */
  unlockOnComplete?: boolean;

  /**
   * Repeatable job schedule key (if repeatable).
   */
  repeatKey?: string;

  /**
   * Scheduled epoch timestamp (ms) for this repeatable occurrence.
   */
  repeatEpoch?: number;

  /**
   * Whether cancellation was requested or completed for this job.
   */
  isCancelled?: boolean;

  /**
   * Unix timestamp (in milliseconds) when the job was cancelled.
   */
  cancelledAt?: number;

  /**
   * Optional reason recorded when the job was cancelled.
   */
  cancellationReason?: string;

  /**
   * Optional idempotency key supplied during enqueue.
   */
  idempotencyKey: string | null;

  /**
   * Optional TTL in seconds for the idempotency key in Redis.
   */
  ttlSeconds: number | null;

  /**
   * Unix timestamp (in milliseconds) when the job was enqueued.
   */
  createdAt: number;

  /**
   * Error message from the previous failed attempt (available on retries).
   */
  lastError?: string;

  /**
   * Unix timestamp (in milliseconds) of the most recent retry attempt.
   */
  retriedAt?: number;

  /**
   * The number of times this job stalled (due to worker crash or timeout) and was recovered.
   */
  stalledCount?: number;

  /**
   * Unix timestamp (in milliseconds) when the job was most recently recovered from a stalled state.
   */
  lastStalledAt?: number;

  /**
   * Standard AbortSignal triggered if the job lease is lost (e.g. stalled or recovered by another worker) or on timeout.
   */
  signal?: AbortSignal;

  /**
   * Boolean flag indicating whether this worker's visibility lease for the job has expired or was revoked.
   */
  isLeaseLost?: boolean;

  /**
   * Per-dequeue fencing token identifying this specific execution lease.
   */
  lockToken?: string;

  /**
   * Optional delay in milliseconds applied when the job was enqueued.
   */
  delay?: number;

  /**
   * Unix timestamp (in milliseconds) when the job is scheduled to execute.
   */
  runAt?: number;

  /**
   * Optional execution timeout in milliseconds applied to this job.
   */
  jobTimeout?: number;

  /**
   * Boolean flag indicating whether this job execution exceeded its configured execution timeout.
   */
  isTimedOut?: boolean;

  /**
   * Configured retry backoff options or strategy for this job.
   */
  backoff?: BackoffOptions<T> | BackoffStrategy | CustomBackoffFn<T>;

  /**
   * Maximum retry attempts for this job, overriding worker and queue defaults.
   */
  maxRetries?: number;

  /**
   * Base delay in milliseconds for this job, overriding worker and queue defaults.
   */
  baseDelay?: number;

  /**
   * Maximum delay cap in milliseconds for this job, overriding worker and queue defaults.
   */
  maxDelay?: number;

  /**
   * Backoff strategy for this job, overriding worker and queue defaults.
   */
  strategy?: BackoffStrategy;

  /**
   * Jitter flag for this job, overriding worker and queue defaults.
   */
  jitter?: boolean;
}

/**
 * Custom connection pair providing separate producer and consumer clients.
 */
export interface RedisConnectionPair {
  producer: Redis | Cluster;
  consumer?: Redis | Cluster;
}

/**
 * Redis Cluster configuration.
 */
export interface ClusterConfig {
  nodes: ClusterNode[];
  options?: ClusterOptions;
}

/**
 * Supported backoff strategies.
 */
export type BackoffStrategy = "exponential" | "fixed" | "custom";

/**
 * Custom backoff callback signature.
 * Receives the attempt number, error that caused failure, and job descriptor.
 * Can return a delay in milliseconds synchronously or asynchronously.
 */
export type CustomBackoffFn<T = any> = (
  attempt: number,
  error: Error,
  job: Job<T>
) => number | Promise<number>;

/**
 * Options configuring the retry backoff engine.
 */
export interface BackoffOptions<T = any> {
  /**
   * Backoff strategy: "exponential" (default), "fixed", or "custom".
   * @default "exponential"
   */
  strategy?: BackoffStrategy;

  /**
   * Base delay in milliseconds used by backoff strategies.
   * @default 500
   */
  baseDelay?: number;

  /**
   * Maximum retry delay cap in milliseconds for exponential backoff.
   * @default 60000
   */
  maxDelay?: number;

  /**
   * Enables random jitter to avoid thundering herds.
   * For exponential: AWS Equal Jitter [capped/2, capped].
   * For fixed: ±20% jitter [baseDelay * 0.8, baseDelay * 1.2].
   * @default false
   */
  jitter?: boolean;

  /**
   * Custom backoff callback when strategy is "custom".
   *
   * @remarks
   * Functions cannot be serialized to Redis. Define `fn` at the queue or worker (`process()`)
   * level for distributed-safe execution across restarts and multiple workers, or use
   * declarative `delays` for per-job custom schedules.
   */
  fn?: CustomBackoffFn<T>;

  /**
   * Declarative per-attempt delay schedule in milliseconds (e.g. `[1000, 5000, 30000]`).
   * Serialized in Redis so per-job schedules survive restarts and distributed workers.
   */
  delays?: number[];

  /**
   * Maximum number of retry attempts before routing to the DLQ.
   * @default 3
   */
  maxRetries?: number;
}

/**
 * Configuration options for initializing ResilientQueue.
 */
export interface QueueOptions {
  /**
   * Redis connection URL (e.g. "redis://127.0.0.1:6379").
   * Preserved for backward compatibility.
   */
  redisUrl?: string;

  /**
   * Flexible Redis connection options:
   * - Connection URL string (e.g. "redis://127.0.0.1:6379")
   * - Standard ioredis options object (supports host, port, db, tls, sentinels, etc.)
   * - Existing Redis or Cluster client instance
   * - Redis Cluster configuration with nodes and options
   * - Custom separate producer/consumer connection pair
   */
  redis?:
    | string
    | RedisOptions
    | Redis
    | Cluster
    | ClusterConfig
    | RedisConnectionPair;

  /**
   * Redis Cluster configuration or list of cluster nodes.
   */
  cluster?: ClusterNode[] | ClusterConfig;

  /**
   * List of Redis Cluster nodes.
   */
  clusterNodes?: ClusterNode[];

  /**
   * Options for Redis Cluster.
   */
  clusterOptions?: ClusterOptions;

  /**
   * Existing Redis or Cluster client instance.
   */
  client?: Redis | Cluster;

  /**
   * Producer connection or options.
   */
  producer?: Redis | Cluster | RedisOptions | string;

  /**
   * Consumer connection or options.
   */
  consumer?: Redis | Cluster | RedisOptions | string;

  /**
   * Maximum number of retry attempts before routing a failed job to the DLQ.
   * @default 3
   */
  maxRetries?: number;

  /**
   * Base retry delay in milliseconds for exponential backoff (baseDelay * 2^attempt).
   * @default 500
   */
  baseDelay?: number;

  /**
   * Maximum retry delay cap in milliseconds for exponential backoff.
   * @default 60000
   */
  maxDelay?: number;

  /**
   * Retry backoff strategy: "exponential" (default), "fixed", or "custom".
   * @default "exponential"
   */
  strategy?: BackoffStrategy;

  /**
   * Enable random jitter for retry backoff delays.
   * @default false
   */
  jitter?: boolean;

  /**
   * Declarative per-attempt delay schedule in milliseconds (e.g. `[1000, 5000, 30000]`).
   */
  delays?: number[];

  /**
   * Configurable retry backoff engine options, strategy name, or custom function.
   */
  backoff?: BackoffOptions | BackoffStrategy | CustomBackoffFn;

  /**
   * Key namespace prefix for Redis keys (e.g. "rq" produces "rq:main", "rq:delayed", etc.).
   *
   * @remarks
   * For Redis Cluster deployments, `keyPrefix` MUST contain a Redis hash tag (e.g. `"{rq}"`),
   * ensuring that all multi-key Lua scripts and BLMOVE operations map to the same hash slot.
   * When cluster mode is detected and `autoHashTag` is enabled (default `true`), untagged
   * prefixes are automatically wrapped as `{keyPrefix}`.
   *
   * @default "rq"
   */
  keyPrefix?: string;

  /**
   * Automatically wraps `keyPrefix` in `{...}` hash tags when Redis Cluster mode is detected.
   * Set to `false` to disable auto-wrapping (emits a CROSSSLOT warning if untagged).
   * @default true
   */
  autoHashTag?: boolean;

  /**
   * Interval in milliseconds at which the stalled job recovery scheduler runs.
   * @default 15000
   */
  stalledInterval?: number;

  /**
   * Visibility timeout duration in milliseconds before an unacknowledged active job is considered stalled.
   * @default 30000
   */
  lockDuration?: number;

  /**
   * Maximum times a job can stall (crashed worker) before being moved directly to DLQ.
   * @default 1
   */
  maxStalledCount?: number;

  /**
   * Default execution timeout in milliseconds for jobs processed by this queue.
   */
  jobTimeout?: number;

  /**
   * Maximum time in milliseconds to wait for cooperative handler cleanup after `jobTimeout`
   * triggers before releasing the concurrency slot and scheduling retry/DLQ.
   * @default Math.min(5000, lockDuration)
   */
  timeoutGracePeriod?: number;

  /**
   * Fallback polling interval in milliseconds used by paused workers only when Pub/Sub is unavailable.
   * @default 50
   */
  pausePollInterval?: number;

  /**
   * Maximum sleep interval in milliseconds for the adaptive delayed job scheduler between checks.
   * Early wakeups happen immediately via Pub/Sub when earlier delayed jobs are enqueued.
   * @default 5000
   */
  maxDelayedPollInterval?: number;

  /**
   * Default retention policy for completed jobs (true to remove immediately, count number, or { age, count } object).
   */
  removeOnComplete?: RetentionOption;

  /**
   * Default retention policy for failed jobs (true to remove immediately, count number, or { age, count } object).
   */
  removeOnFail?: RetentionOption;

  /**
   * Optional distributed rate limiter configuration (queue-wide or keyed).
   */
  rateLimiter?: RateLimiterOptions;

  /**
   * Maximum number of log entries retained per job via `job.log()`.
   * @default 100
   */
  maxLogEntries?: number;
}

/**
 * Real-time queue metrics representing job counts across states.
 */
export interface QueueMetrics {
  /**
   * Number of jobs waiting in the main queue to be processed.
   */
  waiting: number;

  /**
   * Number of jobs currently being processed by workers.
   */
  active: number;

  /**
   * Number of delayed or retrying jobs scheduled for future execution.
   */
  delayed: number;

  /**
   * Number of failed jobs stored in the Dead-Letter Queue (DLQ).
   */
  dlq: number;
}

/**
 * Options for enqueuing a job.
 */
export interface EnqueueOptions {
  /**
   * Unique idempotency key to prevent duplicate job processing.
   */
  idempotencyKey?: string | null;

  /**
   * Time-to-live in seconds for the idempotency key in Redis.
   */
  ttlSeconds?: number | null;

  /**
   * Delay in milliseconds before the job becomes eligible for processing.
   */
  delay?: number;

  /**
   * Exact Date or Unix timestamp (in milliseconds) when the job should run.
   */
  runAt?: Date | number;

  /**
   * Optional execution timeout in milliseconds for this specific job, overriding worker and queue defaults.
   */
  jobTimeout?: number;

  /**
   * Configurable retry backoff engine options, strategy name, or custom function for this job.
   */
  backoff?: BackoffOptions | BackoffStrategy | CustomBackoffFn;

  /**
   * Per-job maximum retry attempts overriding worker and queue defaults.
   */
  maxRetries?: number;

  /**
   * Per-job base delay in milliseconds overriding worker and queue defaults.
   */
  baseDelay?: number;

  /**
   * Per-job maximum delay cap in milliseconds overriding worker and queue defaults.
   */
  maxDelay?: number;

  /**
   * Per-job backoff strategy overriding worker and queue defaults.
   */
  strategy?: BackoffStrategy;

  /**
   * Per-job jitter flag overriding worker and queue defaults.
   */
  jitter?: boolean;

  /**
   * Declarative per-attempt delay schedule in milliseconds for this job (distributed-safe).
   */
  delays?: number[];

  /**
   * Retention policy for when this job completes successfully (overrides queue default).
   */
  removeOnComplete?: RetentionOption;

  /**
   * Retention policy for when this job fails (overrides queue default).
   */
  removeOnFail?: RetentionOption;

  /**
   * Priority (number 0–9999 or named tier: "critical" | "high" | "normal" | "medium" | "low").
   */
  priority?: JobPriority;

  /**
   * Tenant or group identifier for fair round-robin multi-tenant scheduling.
   */
  group?: string;

  /**
   * Job IDs that must complete before this job is released to run.
   */
  dependsOn?: string[];

  /**
   * Fail parent if this child fails permanently.
   */
  failParentOnFailure?: boolean;

  /**
   * Smart deduplication configuration ({ key, mode, delay, ttlSeconds, unlockOnComplete }).
   */
  deduplication?: DeduplicationOptions;

  /**
   * Release idempotencyKey immediately upon job completion rather than waiting for ttlSeconds.
   */
  unlockOnComplete?: boolean;

  /**
   * Repeatable or cron schedule configuration.
   */
  repeat?: RepeatOptions;
}

/**
 * Item specification for enqueueMany.
 */
export interface EnqueueManyItem<T = any> extends EnqueueOptions {
  /**
   * The job data payload.
   */
  data: T;

  /**
   * Per-job options overriding batch defaults.
   */
  options?: EnqueueOptions;

  /**
   * Alias for options.
   */
  opts?: EnqueueOptions;
}

/**
 * Options for worker job processing.
 */
export interface ProcessOptions<T = any> {
  /**
   * Maximum number of jobs to process concurrently in this worker instance.
   * @default 1
   */
  concurrency?: number;

  /**
   * Optional worker-level execution timeout in milliseconds, overriding the queue default.
   */
  jobTimeout?: number;

  /**
   * Worker-level grace period in milliseconds to wait for cooperative cleanup after a timeout
   * before releasing the concurrency slot.
   */
  timeoutGracePeriod?: number;

  /**
   * Declarative per-attempt delay schedule in milliseconds for this worker.
   */
  delays?: number[];

  /**
   * Configurable retry backoff engine options, strategy name, or custom function for this worker.
   */
  backoff?: BackoffOptions | BackoffStrategy | CustomBackoffFn;

  /**
   * Worker-level maximum retry attempts overriding the queue default.
   */
  maxRetries?: number;

  /**
   * Worker-level base delay in milliseconds overriding the queue default.
   */
  baseDelay?: number;

  /**
   * Worker-level maximum delay cap in milliseconds overriding the queue default.
   */
  maxDelay?: number;

  /**
   * Worker-level backoff strategy overriding the queue default.
   */
  strategy?: BackoffStrategy;

  /**
   * Worker-level jitter flag overriding the queue default.
   */
  jitter?: boolean;

  /**
   * Worker-level distributed rate limiter overriding the queue default.
   */
  rateLimiter?: RateLimiterOptions<T>;
}

/**
 * Represents a failed job stored in the Dead-Letter Queue (DLQ).
 */
export interface DLQJob<T = any> extends Job<T> {
  /**
   * Unix timestamp (in milliseconds) when the job failed and was moved to DLQ.
   */
  failedAt?: number;

  /**
   * Diagnostic reason or error message describing why the job failed.
   */
  failureReason?: string;

  /**
   * Set to true if this entry was malformed or corrupted in Redis.
   */
  corrupted?: boolean;

  /**
   * Raw unparsed string if the entry could not be parsed as valid JSON.
   */
  raw?: string;

  /**
   * Parsing error message if the entry was corrupted.
   */
  error?: string;
}

/**
 * Options for querying the Dead-Letter Queue (DLQ).
 */
export interface DLQOptions {
  /**
   * Zero-based offset index to start retrieving jobs from.
   * @default 0
   */
  start?: number;

  /**
   * Maximum number of jobs to retrieve.
   * @default 50
   */
  limit?: number;

  /**
   * Sorting order: "asc" (oldest first, FIFO) or "desc" (newest first, LIFO).
   * @default "asc"
   */
  order?: "asc" | "desc";
}

/**
 * Result returned by getDLQ containing total count and paginated jobs.
 */
export interface DLQResult<T = any> {
  /**
   * Total number of jobs currently in the Dead-Letter Queue.
   */
  total: number;

  /**
   * Array of jobs retrieved for the requested page.
   */
  jobs: DLQJob<T>[];
}

/**
 * Options for bulk retrying DLQ jobs.
 */
export interface RetryAllDLQOptions {
  /**
   * Maximum number of DLQ jobs to requeue in this batch.
   * If omitted, requeues all eligible DLQ jobs.
   */
  limit?: number;
}

/**
 * Handler function invoked for each dequeued job.
 *
 * @remarks
 * Handlers and downstream external operations must be designed to be idempotent
 * or use an idempotency key. While per-dequeue fencing tokens prevent a stale worker
 * from altering Redis locks or active queue state, lease expiration cannot forcibly
 * interrupt external side-effects already in progress. Handlers can inspect `job.signal`
 * or pass it to abort-aware APIs (such as `fetch`) to be notified immediately upon lease loss.
 */
export type JobHandler<T = any> = (job: Job<T>) => Promise<any> | any;

/**
 * Batch handler function invoked with an array of dequeued jobs in `processBatch()`.
 */
export type BatchJobHandler<T = any> = (jobs: Job<T>[]) => Promise<any> | any;

/**
 * Event signatures for ResilientQueue lifecycle events.
 */
export interface ResilientQueueEvents<T = any> {
  /**
   * Emitted when a job has completed successfully.
   */
  completed: (job: Job<T>, result: any) => void;

  /**
   * Emitted when an execution attempt has failed.
   */
  failed: (job: Job<T>, error: Error) => void;

  /**
   * Emitted when a retry is scheduled with exponential backoff.
   */
  retrying: (job: Job<T>, error: Error, attempt: number, delayMs: number) => void;

  /**
   * Emitted when a job is moved to the Dead-Letter Queue (DLQ).
   */
  dlq: (job: DLQJob<T> | Job<T>, reason: Error | string) => void;

  /**
   * Emitted when a stalled job is successfully recovered.
   */
  stalled: (job: Job<T>) => void;

  /**
   * Emitted when a job's execution progress is updated.
   */
  progress: (job: Job<T>, progress: number) => void;

  /**
   * Emitted when an error is encountered in an event listener.
   */
  error: (error: Error) => void;

  /**
   * Emitted when queue consumption is paused.
   */
  paused: () => void;

  /**
   * Emitted when queue consumption is resumed.
   */
  resumed: () => void;

  /**
   * Emitted when a job appends a streaming log line via `job.log()`.
   */
  log: (job: Job<T>, message: string) => void;

  /**
   * Emitted when a job is cancelled via `queue.cancelJob()`.
   */
  cancelled: (job: Partial<Job<T>> & { id: string }) => void;

  /**
   * Emitted when consumption or a job is deferred due to distributed rate limiting.
   */
  rateLimited: (info: { scope: "queue" | "key"; waitMs: number; key?: string; job?: Job<T> }) => void;
}

/**
 * Main ResilientQueue class.
 */
export class ResilientQueue extends EventEmitter {
  /**
   * Creates a new ResilientQueue instance.
   *
   * @param options Configuration options.
   */
  constructor(options: QueueOptions);

  on<E extends keyof ResilientQueueEvents<T>, T = any>(
    event: E,
    listener: ResilientQueueEvents<T>[E]
  ): this;
  on(event: string | symbol, listener: (...args: any[]) => void): this;

  once<E extends keyof ResilientQueueEvents<T>, T = any>(
    event: E,
    listener: ResilientQueueEvents<T>[E]
  ): this;
  once(event: string | symbol, listener: (...args: any[]) => void): this;

  emit<E extends keyof ResilientQueueEvents<T>, T = any>(
    event: E,
    ...args: Parameters<ResilientQueueEvents<T>[E]>
  ): boolean;
  emit(event: string | symbol, ...args: any[]): boolean;

  addListener<E extends keyof ResilientQueueEvents<T>, T = any>(
    event: E,
    listener: ResilientQueueEvents<T>[E]
  ): this;
  addListener(event: string | symbol, listener: (...args: any[]) => void): this;

  removeListener<E extends keyof ResilientQueueEvents<T>, T = any>(
    event: E,
    listener: ResilientQueueEvents<T>[E]
  ): this;
  removeListener(event: string | symbol, listener: (...args: any[]) => void): this;

  off<E extends keyof ResilientQueueEvents<T>, T = any>(
    event: E,
    listener: ResilientQueueEvents<T>[E]
  ): this;
  off(event: string | symbol, listener: (...args: any[]) => void): this;

  /**
   * Enqueues a new job.
   *
   * @param data Any JSON-serializable job payload.
   * @param options Optional enqueue settings (idempotency key, TTL, delay, and runAt).
   * @returns Resolves to the unique UUID v4 generated for the job, or existing job ID if idempotencyKey was already registered.
   */
  enqueue<T = any>(data: T, options?: EnqueueOptions): Promise<string>;

  /**
   * Enqueues multiple jobs in a single Redis network round-trip using an ioredis pipeline.
   *
   * @param jobs Array of job specifications ({ data, ...options } or plain data payloads).
   * @param defaultOptions Optional default enqueue settings applied to each job in the batch.
   * @returns Resolves to an array of job UUIDs in the same order as input jobs.
   */
  enqueueMany<T = any>(
    jobs: (EnqueueManyItem<T> | T)[],
    defaultOptions?: EnqueueOptions
  ): Promise<string[]>;

  /**
   * Starts processing jobs using the provided worker handler function.
   *
   * @param handler Async function to process each job.
   * @param options Processing configuration including concurrency.
   */
  process<T = any>(handler: JobHandler<T>, options?: ProcessOptions<T>): Promise<void>;

  /**
   * Starts batch worker processing, delivering arrays of up to `batchSize` jobs
   * to the handler, waiting up to `maxWaitMs` to fill partial batches.
   */
  processBatch<T = any>(handler: BatchJobHandler<T>, options?: ProcessBatchOptions<T>): Promise<void>;

  /**
   * Atomically enqueues a parent-child DAG flow where parents wait in "waiting-children"
   * until all their children complete.
   */
  enqueueFlow<T = any>(flowSpec: FlowJobSpec<T>): Promise<FlowJobResult>;

  /**
   * Stops the worker polling loop and waits for active jobs up to `timeoutMs` (default 10000ms).
   */
  stop(options?: ShutdownOptions): Promise<void>;

  /**
   * Stops worker processing and gracefully closes Redis connections within `timeoutMs`.
   */
  close(options?: ShutdownOptions): Promise<void>;

  /**
   * Cancels a waiting, delayed, waiting-children, or active job.
   */
  cancelJob(id: string, reason?: string): Promise<boolean>;

  /**
   * Retrieves bounded streaming log entries for a job.
   */
  getJobLogs(id: string, options?: GetJobLogsOptions): Promise<string[]>;

  /**
   * Retrieves completed child results map for a parent flow job.
   */
  getChildrenValues(id: string): Promise<Record<string, any>>;

  /**
   * Returns all registered repeatable/cron job schedules.
   */
  getRepeatableJobs(): Promise<any[]>;

  /**
   * Unregisters a repeatable/cron job schedule by repeatKey.
   */
  removeRepeatable(repeatKey: string): Promise<boolean>;

  /**
   * Retrieves a paginated list of failed jobs from the Dead-Letter Queue (DLQ).
   * Safely handles corrupted JSON entries and supports ascending/descending order.
   *
   * @param options Pagination and ordering options.
   * @returns Object containing the total DLQ count and array of jobs.
   */
  getDLQ<T = any>(options?: DLQOptions): Promise<DLQResult<T>>;

  /**
   * Returns the exact number of jobs currently waiting in the Dead-Letter Queue (DLQ).
   */
  getDLQCount(): Promise<number>;

  /**
   * Atomically moves a matching job from the DLQ back to the main queue for reprocessing,
   * resetting retry and failure metadata.
   *
   * @param jobId UUID of the job to retry.
   * @returns True if the job was found and retried, false otherwise.
   */
  retryDLQJob(jobId: string): Promise<boolean>;

  /**
   * Atomically moves jobs from the DLQ back to the main queue in controlled batches,
   * resetting retry and failure metadata.
   *
   * @param options Batch size options.
   * @returns Number of jobs successfully requeued.
   */
  retryAllDLQ(options?: RetryAllDLQOptions): Promise<number>;

  /**
   * Removes a specific failed job from the DLQ and cleans up associated metadata.
   *
   * @param jobId UUID of the job to remove.
   * @returns True if the job was found and removed, false otherwise.
   */
  removeDLQJob(jobId: string): Promise<boolean>;

  /**
   * Purges all jobs from the Dead-Letter Queue (DLQ) and cleans up associated metadata.
   *
   * @returns Total number of jobs purged.
   */
  purgeDLQ(): Promise<number>;

  /**
   * Manually promotes due delayed and retry jobs from the delayed sorted set to the main queue.
   *
   * @returns Number of jobs promoted to the main queue.
   */
  promoteDelayedJobs(): Promise<number>;

  /**
   * Retrieves real-time job counts across waiting, active, delayed, and dead-letter states.
   *
   * @returns Resolves to an object with counts for waiting, active, delayed, and dlq jobs.
   */
  getMetrics(): Promise<QueueMetrics>;

  /**
   * Pauses queue job consumption. Active jobs finish normally, but no new jobs are dequeued.
   * Idempotent and coordinates across distributed workers using Redis.
   */
  pause(): Promise<void>;

  /**
   * Resumes queue job consumption.
   * Idempotent and coordinates across distributed workers using Redis.
   */
  resume(): Promise<void>;

  /**
   * Returns whether the queue is currently paused.
   *
   * @param options Optional options or boolean indicating whether to only check local state.
   * @returns True if the queue is paused, false otherwise.
   */
  isPaused(options?: { localOnly?: boolean } | boolean): Promise<boolean>;

  /**
   * Retrieves persisted job details from Redis by ID.
   * Returns null when the job is missing or expired according to retention policy.
   *
   * @param id Unique identifier of the job.
   * @returns Resolves to the Job descriptor or null if not found.
   */
  getJob<T = any>(id: string): Promise<Job<T> | null>;
}

/**
 * Error indicating that a failure is transient and the job should be retried with exponential backoff.
 */
export class RetryableError extends Error {
  constructor(message?: string);
}

/**
 * Error indicating that a failure is permanent. Bypasses retries and moves the job directly to the DLQ.
 */
export class FatalError extends Error {
  constructor(message?: string);
}

/**
 * Error indicating that a job execution timed out.
 * Extends RetryableError so timeout failures can be retried up to maxRetries before routing to DLQ.
 */
export class JobTimeoutError extends RetryableError {
  /**
   * The timeout threshold in milliseconds that was exceeded.
   */
  timeoutMs?: number | null;

  constructor(message?: string, timeoutMs?: number | null);
}

/**
 * Error indicating that a job was cancelled via `queue.cancelJob()`.
 */
export class JobCancelledError extends Error {
  constructor(message?: string);
}
