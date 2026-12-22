import { AsyncLocalStorage } from 'node:async_hooks';
// Records this copy of the package, so the provider can refuse to boot with two of them loaded.
import './copy-guard.js';
import { type AdmissionBackend, InMemoryAdmissionBackend } from './admission.js';
import { backoffDelay, MAX_BACKOFF_MS } from './backoff.js';
import { BoundedRunner } from './bounded-runner.js';
import {
  CHILD_TOKEN_PREFIX,
  childCompletionNeedsBuffer,
  unneededChildSignals,
} from './buffered-child-signals.js';
import { instantCheckpoint, lostStepEvent, stepCheckpoint } from './checkpoints.js';
import { CHILD_DELIVERED_TAG, markChildDelivered } from './child-delivery.js';
import {
  type Completion,
  completionError,
  failedCompletion,
  isFailedCompletion,
} from './completion.js';
import {
  assertConcurrency,
  type ConcurrencyConfig,
  type ConcurrencyQuota,
  concurrencyTag,
  countRuns,
  resolveConcurrency,
} from './concurrency.js';
import type { DurableConfig } from './define_config.js';
import { DISPATCH_KEY, dispatchKey, type KeyedTask } from './dispatch-key.js';
import {
  type BlockedDispatch,
  controlPlaneDescriptor,
  type DispatchPlan,
  planDispatch,
  WorkflowBlocked,
} from './dispatch-routing.js';
import { parseDuration } from './duration.js';
import { Entities, type EntityConfig } from './entities.js';
import {
  ContinueAsNew,
  type FanJoin,
  GatherError,
  type GatherItemFailure,
  NonDeterminismError,
  RemoteStepTimeout,
  RemoteWorkflowTimeout,
  type StepFanRange,
  WorkflowSuspended,
} from './errors.js';
import {
  accumulatorRunId,
  EventAccumulators,
  type EventBatchConfig,
} from './event-accumulators.js';
import {
  acceptingSubscription,
  type EventSubscription,
  eventMatches,
  eventMatchOf,
  eventPrefix,
  type OnEventEntry,
  toEventSubscription,
} from './events.js';
import { fanOfWaiter, parentRunIdOf, parseStepFanGroup, stepFanGroup } from './fan-join.js';
import {
  type AnnouncedWorkflow,
  aggregateAnnouncements,
  announcementsOf,
} from './handshake/announced.js';
import type { WorkerDescriptor } from './handshake/descriptor.js';
import { buildWorkflowDirectory, type WorkflowDirectory } from './handshake/directory.js';
import type {
  BufferedSignalRow,
  ControlMessage,
  ControlPlane,
  ControlPublishTarget,
  DeadLetter,
  EngineEvent,
  EngineListener,
  GroupHealth,
  Heartbeat,
  HistoryEvent,
  NamedTransport,
  OnDemandTransports,
  RemoteTask,
  RunDispatch,
  RunDispatcher,
  RunFacetQuery,
  RunFacetRow,
  RunQuery,
  RunResult,
  RunScope,
  RunStatus,
  RunValueAxis,
  RunValueFacetOptions,
  RunValueFacetRow,
  ScopedRetentionPolicy,
  SearchAttributes,
  SearchAttributesSchema,
  Settled,
  SettledStepResult,
  SettleLease,
  SettleTurnOptions,
  SignalWaiter,
  StateStore,
  StepCheckpoint,
  StepDef,
  StepError,
  StepEvent,
  StepInterceptor,
  StepInvocation,
  StepKind,
  StepResult,
  StepResultSettlement,
  StepSettlement,
  TerminalRunStatus,
  Transport,
  TurnSettle,
  UpdateResult,
  UpdateValidator,
  WakeBus,
  WorkflowCommand,
  WorkflowCtx,
  WorkflowDecision,
  WorkflowExecutor,
  WorkflowRun,
  WorkflowStepEvent,
} from './interfaces.js';
import { isNonEmptyRunScope, TERMINAL_RUN_STATUSES, turnStartKey } from './interfaces.js';
import {
  chainPredecessorsOf,
  coalescedSubscribersOf,
  deliveredSubscribersOf,
  LIFECYCLE_HEAL_WINDOW_MS,
  LIFECYCLE_ORPHAN_MS,
  LIFECYCLE_OWED_TAG_PREFIX,
  LIFECYCLE_PENDING_TAG,
  LIFECYCLE_REGISTRY_HEARTBEAT_MS,
  LIFECYCLE_REGISTRY_STALE_MS,
  LIFECYCLE_REGISTRY_TAG,
  LIFECYCLE_REGISTRY_TTL_MS,
  LIFECYCLE_REGISTRY_WORKFLOW,
  LIFECYCLE_TRACE_TAG_PREFIX,
  LIFECYCLE_TRIGGER_FAILED_TAG_PREFIX,
  LIFECYCLE_TRIGGERED_TAG_PREFIX,
  type LifecycleDelivery,
  type LifecycleKind,
  type LifecycleRegistryEntry,
  type LifecycleSubscriptionLink,
  lastRunOfChain,
  lifecycleCoalescedTag,
  lifecycleDeliveriesOf,
  lifecycleEventName,
  lifecycleEventOf,
  lifecycleKindOf,
  lifecycleOwedTag,
  lifecycleRegistryNamespace,
  lifecycleRegistryRunId,
  lifecycleRegistrySubscriptions,
  lifecycleRunId,
  lifecycleSourceOf,
  lifecycleTraceparentOf,
  lifecycleTriggerFailedTag,
  nextContinuationId,
  owedSubscribersOf,
  parseLifecycleEvent,
  type RepublishLifecycleResult,
  type RepublishLifecycleTarget,
  RUN_WAIT_TOKEN_PREFIX,
  type RunWaitLink,
  retentionKeeps,
  runWaitPrefix,
  runWaitTargetOf,
  triggeredRunsOf,
  type WorkflowLifecycleEvent,
  type WorkflowLifecycleLinks,
} from './lifecycle-events.js';
import { DEFAULT_NAMESPACE, normalizeNamespace } from './namespaces.js';
import { asHeartbeat } from './observability-scope.js';
import {
  assertRoutes,
  codeAndDetails,
  HANDOFF_SEQ_BASE,
  handoffHandlerId,
  handoffName,
  liveHandoff,
  type OnErrorRoute,
  onErrorRunId,
  retiredHandoffName,
  routeFor,
} from './on-error.js';
import { ORIGIN_RESOLVED, originOfCaller } from './origin.js';
import {
  type AppProtection,
  type MessagesProtection,
  sealerProtection,
  storeProtectionOf,
} from './protection.js';
import { breakpointToken, PICKUP_BEAT_GRACE_MS, type StepHandler, stepId } from './protocol.js';
import type { QueueConfig } from './queue.js';
import { markRemoteEvent } from './remote-event.js';
import { RemoteWorkflowExecutor } from './remote-workflow-executor.js';
import {
  etagMatches,
  extendEtag,
  type FanPage,
  type FanPageQuery,
  loadFanMembers,
  loadRunDetail,
  type RunDetail,
  type RunDetailOptions,
  type RunDetailSource,
} from './run-detail-summary.js';
import { runFacetsOf } from './run-facets.js';
import { scanRunValueFacets } from './run-value-facets.js';
import { getRunsByIds, listSignalWaitersOfRuns } from './run-waiting.js';
import { resolveSchedule, type ScheduledWorkflow, scheduleWindow } from './scheduler.js';
import { ScheduleClient } from './schedules.js';
import {
  SINGLETON_RESERVED_TAGS,
  SINGLETON_TRACKED_TAG,
  withoutAdmission,
  withSingletonTracked,
} from './singleton-admission.js';
import { SingletonGate } from './singleton-gate.js';
import {
  type StandardSchemaV1,
  validateStandard,
  validateStandardSync,
} from './standard-schema.js';
import { StickyCache, StickyContinuation } from './sticky-continuation.js';
import { runChildrenFromStore, withoutBookkeepingRuns } from './store-reads.js';
import {
  type EngineTenancy,
  intersectTenantIds,
  type RunTenant,
  type RunTenantFilter,
  runTenantOf,
  runVisible,
  tenantScopeIds,
} from './tenancy.js';
import { sanitizeQueueToken, tenantGroup } from './tenant-group.js';
import { TransportPool } from './transport-pool.js';
import { workflowAls } from './workflow-als.js';
import {
  type Compensation,
  type CtxHost,
  createWorkflowCtx,
  HistoryFrontier,
  type StepRecord,
} from './workflow-ctx.js';
import type { NormalizedEventTrigger } from './workflow-events.js';
import {
  type WorkflowClass,
  type WorkflowInputOf,
  type WorkflowRef,
  workflowName,
} from './workflow-ref.js';

type WorkflowFn = (ctx: WorkflowCtx, input: unknown) => Promise<unknown>;

/** Options for {@link WorkflowEngine.start}. */
export interface StartOptions {
  /**
   * Pin the run to this registered version of the workflow instead of the newest one. Resolved
   * against the name@version registry ({@link WorkflowEngine.register}, `registerRemote`,
   * {@link WorkflowEngine.remote}); a version that is not registered throws before any run row is
   * created and never falls back to the newest (a caller that asked for `name@3` and silently got
   * `name@4` could not tell). Not honoured by convention routing (an unregistered name routed to a
   * live worker group), which invents its version: a pinned start there throws instead. Absent →
   * the newest registered version, as before.
   */
  version?: string | undefined;
  /** Run-scoped tags, merged with the workflow's static `workflow` config `tags` onto the run. */
  tags?: string[] | undefined;
  /** Typed, queryable run data stamped on the run (e.g. `{ amount: 200, tier: 'pro' }`). */
  searchAttributes?: SearchAttributes | undefined;
  /**
   * Dispatch priority for a remote run — stamped on the run and carried onto every {@link WorkflowTask}
   * the engine dispatches to advance it. Higher wins; absent = unprioritised. See {@link WorkflowRun.priority}.
   */
  priority?: number | undefined;
  /**
   * Worker-pool partition to stamp on THIS run, overriding the engine's own `namespace` for it — the
   * operator hook: a control-plane engine (its own namespace `undefined`/`default`) can route a run
   * to a specific tenant's pool by passing that tenant here. Absent → the engine's namespace. Once
   * stamped, the run is only picked up / resumed by an engine in the same namespace.
   */
  namespace?: string | undefined;
  /**
   * Delay execution until this instant (epoch ms or Date): the run is created durably NOW but parked
   * `suspended` with its wake timer set, and the ordinary timer poller starts it when due — no
   * `ctx.sleep` polluting the workflow body or its history. A past/absent instant starts immediately.
   * (A delayed run skips the `run.started` lifecycle event's `pending → running` hop; it goes
   * `suspended → …` when it fires.)
   */
  startAt?: number | Date | undefined;
  /**
   * Package attribution to stamp on THIS run, overriding the registration's `origin`. Rarely needed
   * — the registration-level origin covers "which package's code produced this run"; pass it here
   * when one shared workflow is started on behalf of another package.
   */
  origin?: string | undefined;
  /**
   * A start-time concurrency quota for this start — at most `limit` runs sharing `key` in flight;
   * over it, `start` throws {@link ConcurrencyLimitError} and creates nothing. Overrides the
   * workflow's registered `concurrency`. See {@link ConcurrencyQuota}.
   */
  concurrency?: ConcurrencyQuota | undefined;
  /**
   * The tenant (customer) this run belongs to. Omit to take the active tenant when tenancy is on
   * (`config/context.ts`), or none; `null` starts it with no tenant whatever the context says.
   */
  tenantId?: string | null | undefined;
  /** The kind of {@link tenantId} (`'organization'`, `'clinic'`, …). */
  tenantKind?: string | undefined;
}

/** One row of {@link WorkflowEngine.listSchedules} — a schedule with its live control state. */
export interface ScheduleInfo {
  key: string;
  workflow: string;
  cron?: string | undefined;
  everyMs?: number | undefined;
  timezone?: string | undefined;
  overlap?: 'allow' | 'skip' | undefined;
  namespace?: string | undefined;
  /** Effective pause state: the runtime override when one was issued, else the config's `paused`. */
  paused: boolean;
  /** Whether the current pause state came from a runtime (console) override. */
  pausedAtRuntime: boolean;
  /** Epoch ms the current window fired (its deterministic bucket). */
  lastFireAt: number;
  /** Epoch ms of the next fire. */
  nextFireAt: number;
  /** The current window's deterministic run id (what `triggerSchedule` would start). */
  currentWindowRunId: string;
  /** The current window's run status, when that run exists. */
  lastRunStatus?: RunStatus | undefined;
}

/** What an {@link WorkflowEngine.onStalled} listener receives — a stranded run and why it looks stranded. */
export interface StalledRunInfo {
  run: WorkflowRun;
  /** Milliseconds since the run's last activity (`updatedAt`). */
  ageMs: number;
  /** Suspended with NO wake timer — nothing will re-drive it (the `reconcileMs: 0` hazard). */
  wakeForever: boolean;
  /** The oldest silent pending remote step, when that is the stranding signature. */
  stalePending: {
    seq: number;
    name: string;
    attempts: number;
    ageMs: number;
    heartbeatAgeMs: number | null;
  } | null;
}

/**
 * Serialize runs of a workflow that share a key — a durable, FIFO mutex (e.g. one pipeline per base).
 * Excess runs are admitted in creation order, `limit` at a time; the rest wait (suspended) and retry
 * admission on a timer until a slot frees. The store claims slots atomically
 * ({@link StateStore.tryAdmitSingleton}) and records them durably on the run, so concurrent
 * replicas can't over-admit and a later (or same-millisecond) start can't displace a holder.
 */
/**
 * A dynamic {@link SingletonConfig.limit} or {@link SingletonConfig.maxQueueDepth}: a number for
 * `key` now, from the key and the run's input.
 */
export type SingletonLimit = (key: string, input: unknown) => number | Promise<number>;

/**
 * A dispatched step whose `pending` row waits to be written with its turn's suspend (see
 * {@link StateStore.foldsTurnWrites}).
 */
interface HeldStep {
  checkpoint: StepCheckpoint;
  /** Send the task, only once its row is durable: whether the transport took it. Never rejects. */
  send: () => Promise<boolean>;
}

/** Most `pending` rows one suspend carries. */
const HELD_STEPS_MAX = 8;

export interface SingletonConfig {
  /** Derive the serialization key from the workflow input. */
  key: (input: unknown) => string;
  /**
   * Max concurrent runs sharing the key. Default 1 (a mutex). A function is a dynamic limit: it is
   * resolved on every admission attempt (each gated run's retry, each start's back-pressure check,
   * each release's wake), from the key and the run's input, so the queue drains faster or slower as
   * whatever it measures changes (the capacity of a pool of machines, a tenant's plan) with no
   * restart. It answers the key's TOTAL capacity: runs already holding a slot count against it. It
   * must be a non-negative integer; `0` admits no new run (holders keep their slots) until it grows.
   */
  limit?: number | SingletonLimit;
  /**
   * Max GATED (waiting-for-admission) runs allowed to queue behind the `limit` in-flight ones. When
   * set, `start` rejects with {@link SingletonQueueFullError} once in-flight + gated reaches
   * `limit + maxQueueDepth` — back-pressure against an unbounded same-key backlog. Omit for the
   * default unbounded queue, where every start is accepted and waits its turn. Counts
   * `pending`/`running`/`suspended`/`blocked` runs sharing the key. A function is resolved on each
   * start from the key and the input, like a dynamic `limit`; it must answer a non-negative integer.
   */
  maxQueueDepth?: number | SingletonLimit;
}

/**
 * The queue of one singleton key at a moment, from {@link WorkflowEngine.singletonQueue}: how many
 * runs hold a slot, how many wait for one, and how long the oldest has waited.
 */
export interface SingletonQueueSnapshot {
  workflow: string;
  key: string;
  /**
   * The limit now. A dynamic limit is resolved with the input of the key's oldest active run, and is
   * absent when the key has none or the function throws.
   */
  limit?: number | undefined;
  /** Runs holding a slot (admitted, not yet terminal). */
  holders: number;
  /** Runs waiting for a slot, `pending` ones included. */
  waiting: number;
  /** The oldest waiter, first in line. */
  oldestWaiting?: { runId: string; since: Date; waitedMs: number } | undefined;
}

/** Union of a workflow's static tags and a run's start-time tags, de-duplicated, or undefined if none. */
function mergeTags(staticTags?: string[], runTags?: string[]): string[] | undefined {
  if (!staticTags?.length && !runTags?.length) return undefined;
  return [...new Set([...(staticTags ?? []), ...(runTags ?? [])])];
}

/** A breakpoint checkpoint's `name` is `breakpoint` (or `breakpoint:<label>`). This name — not the
 *  reused `signal` kind — is the explicit marker the dashboard and `continue()` detect it by. */
const BREAKPOINT = 'breakpoint';
/** Default {@link WorkflowEngineDeps.remoteResultPollMs}. */
const DEFAULT_REMOTE_RESULT_POLL_MS = 1_000;

/** Default size of the sticky continuation cache (see {@link WorkflowEngineDeps.stickyRuns}). */
const DEFAULT_STICKY_RUNS = 2000;
/** Default idle limit of a parked body in the sticky cache. */
const DEFAULT_STICKY_IDLE_MS = 300_000;
const isBreakpoint = (cp: { status: string; name: string }): boolean =>
  cp.status === 'pending' && cp.name.startsWith(BREAKPOINT);

/**
 * Every `RunStatus` from which a turn's outcome (`completed` / `failed` / `suspended` / `blocked`) is a
 * LEGITIMATE transition — i.e. every status EXCEPT the three `resume()` itself refuses to re-execute
 * (`cancelled`, `completed`, `dead` — see its own admission guard and comment). `failed` is
 * deliberately included even though it reads as terminal: `resume()`'s comment is explicit that
 * "`failed` is intentionally NOT terminal here: retry resumes a failed run", so a retried turn starts
 * from a persisted `failed` status and can legitimately land on any of these outcomes again. `pending`
 * and `running`/`suspended`/`blocked` cover the normal first-turn and every resumed-turn starting
 * point (the pending→running flip always lands before a turn runs, so `pending` is never actually
 * observed here, but it is harmless to include since it isn't one of the three genuinely-final
 * statuses either).
 *
 * This is the expected-status set for every `updateRunIf` call this engine makes on a turn's outcome:
 * the write is legitimate precisely when the run has not ALREADY reached `cancelled`/`completed`/`dead`
 * through some other path (an operator's cancel, a timeout sweep, a dead-letter) while this turn's
 * outcome was being computed from a possibly-stale snapshot.
 */
/** Statuses a wake refused by a held lease may stamp a request for another turn on. */
const WAKEABLE_RUN_STATUSES: RunStatus[] = ['running', 'suspended', 'blocked', 'cancelling'];

/**
 * Statuses a wake that finds the lease free re-drives: parked runs, and a `cancelling` run whose
 * undo is not executing (its turn unwinds the saga).
 */
const PARKED_RUN_STATUSES: readonly RunStatus[] = ['suspended', 'blocked', 'cancelling'];

const SETTLE_ELIGIBLE_STATUSES: RunStatus[] = [
  'pending',
  'running',
  'suspended',
  'blocked',
  'failed',
];

/** How long a read of the onError routes a fleet announces is reused. */
const ANNOUNCED_ROUTES_TTL_MS = 5_000;

/** What a run that handed its failure to an onError handler settles as, or that it keeps waiting. */
type HandoffOutcome =
  | { kind: 'completed'; output: unknown }
  | { kind: 'suspended' }
  | { kind: 'failed'; error: StepError };

/** The name of the checkpoint a run waits on its onError handler under. */

interface RegisteredWorkflow {
  name: string;
  version: string;
  fn: WorkflowFn;
  /** Where a failed run of this workflow is routed instead of failing. See {@link OnErrorRoute}. */
  onError?: OnErrorRoute[] | undefined;
  /** The workflow a `dead` run of this one is handed to (name). Overrides the engine's default. */
  deadLetterWorkflow?: string | undefined;
  /** Made by {@link WorkflowEngine.ensureConventionWorkflow}: its onError routes are the ones its live
   *  workers announce, read when a run fails. */
  convention?: true | undefined;
  /** Static `workflow` config `tags` — merged with per-run tags onto each run at start. */
  tags?: string[] | undefined;
  /** Package attribution stamped on every run this registration starts (see WorkflowRun.origin). */
  origin?: string | undefined;
  /** Per-key serialization (a durable mutex). See {@link SingletonConfig}. */
  singleton?: SingletonConfig | undefined;
  /** Start-time concurrency quota (reject over the limit). See {@link ConcurrencyConfig}. */
  concurrency?: ConcurrencyConfig | undefined;
  /** Max wall-clock lifetime (ms) before a run is cancelled by `sweepTimeouts`. */
  executionTimeoutMs?: number | undefined;
  /** Validate the input at start; throw to reject before a run is created. Validator-agnostic. */
  validateInput?: ((input: unknown) => void | Promise<void>) | undefined;
  /** Standard Schema (zod / valibot / arktype / …) the input is validated against at start, BEFORE
   *  `validateInput`; a failure throws a `SchemaValidationError` and no run is created. The run
   *  stores the input AS SENT; the body receives the schema's OUTPUT, re-parsed from the stored
   *  input before every turn (see {@link WorkflowEngine.turnInput}). */
  inputSchema?: StandardSchemaV1 | undefined;
  /** Typed search-attributes shape: `ctx.upsertSearchAttributes` validates the MERGED attributes
   *  against it and rejects a non-conforming write. See {@link SearchAttributesSchema}. */
  searchAttributesSchema?: SearchAttributesSchema | undefined;
  /** Events that start a fresh run of this workflow when published. See `publishEvent`. */
  onEvent?: OnEventEntry[] | undefined;
  /** Coalesce `onEvent` triggers: debounce (fire once it's quiet) or batch (fire on size/window). */
  eventBatch?: EventBatchConfig | undefined;
  /** Set for a workflow authored in another SDK (e.g. Python): the engine advances it by dispatching
   *  workflow tasks to `executor` instead of running `fn` in-process. See {@link WorkflowExecutor}. */
  remote?: { group: string; executor: WorkflowExecutor };
  /** Capabilities a live worker must advertise to run this workflow's dispatched turns (design §7.5).
   *  Enforced for a `remote` workflow before each turn's dispatch to its group; a run parks `blocked`
   *  when no capable+compatible worker is live. Absent/empty = no requirement. */
  requires?: string[] | undefined;
}

/** Why an idle worker loop is woken: see {@link WorkflowEngine.onIdleWake}. */
export type IdleWakeReason = 'work' | 'activity';

const versionKey = (name: string, version: string): string => `${name}@${version}`;

/**
 * The {@link RunDispatch.key} of a run put back to `pending` (a retry, a recovery): a new pending
 * state, so it must never match the key of the run's earlier start, even within the same millisecond.
 */
const pendingKey = (at: Date): string =>
  `${at.getTime()}-${globalThis.crypto.randomUUID().slice(0, 8)}`;

/** A step fan's barrier opening: the fan's first seq, and the highest seq of the batch that opened it. */
interface FanWake {
  first: number;
  seq: number;
}

/** Why a run is being woken: a step fan's barrier opening (`fans`: first seq -> seq), or anything else. */
interface WakeReason {
  generic: boolean;
  fans: Map<number, number>;
}

/** The buffered-event name under which the reasons of a run's refused wakes are kept (see `requestWake`). */
const wakeRequestName = (runId: string): string => `durable:wake-request:${runId}`;

/** The most kept wake reasons of one run read at once. */
const WAKE_REQUEST_SCAN = 100;

/** The fan wake a settled step result brings: none for a step outside a fan, or a failure. */
function fanWakeOf(cp: StepCheckpoint, result: StepResult): FanWake | undefined {
  const fan = parseStepFanGroup(cp.parallelGroup);
  if (!fan || result.status === 'failed') return undefined;
  return { first: fan.firstSeq, seq: cp.seq };
}

/**
 * Whether a kept wake reason (`payload` of a wake-request event) was already seen by a turn that read
 * the fans in `settledFans` (first seq -> the highest seq it read with nothing in flight): a fan
 * wake the turn read settled at least that far. A generic reason (`null`) is never seen.
 */
function wakeReasonSeen(payload: unknown, settledFans: ReadonlyMap<number, number>): boolean {
  const fans = (payload as { fans?: unknown } | null)?.fans;
  if (!Array.isArray(fans) || fans.length === 0) return false;
  return fans.every(
    (pair) =>
      Array.isArray(pair) &&
      typeof pair[0] === 'number' &&
      typeof pair[1] === 'number' &&
      (settledFans.get(pair[0]) ?? -1) >= pair[1],
  );
}

/**
 * The control-plane target of a message about a run in `namespace`: the run's namespace, so the
 * instances serving it hear it wherever the publisher is. Unknown → the publisher's own channel.
 */
const runTarget = (namespace: string | undefined): ControlPublishTarget | undefined =>
  namespace === undefined ? undefined : { namespace };

/** Whether `status` is one a run never leaves on its own. */
const isTerminalRun = (status: RunStatus): boolean =>
  TERMINAL_RUN_STATUSES.includes(status as TerminalRunStatus);

/**
 * First checkpoint seq reserved for saga compensations: compensation `idx` (registration order)
 * persists at `COMPENSATION_SEQ_BASE - idx` (-2, -3, …). Negative so it can never collide with the
 * positional replay's `>= 0` seqs, and starting at -2 so it also never collides with the legacy
 * un-checkpointed `-1` undo dispatches of older engine versions.
 */
const COMPENSATION_SEQ_BASE = -2;

/** How many checkpoint writes / dispatches a step fan sends at once. */
const STEP_FAN_CHUNK = 200;
/**
 * Most steps of a fan one write-then-dispatch round of {@link WorkflowEngine.sendStepFan} carries.
 * Workers start on a round's steps while the next round's checkpoints are written, instead of
 * waiting for every checkpoint of a wide fan to commit.
 */
const STEP_FAN_SEND_ROUND = 2000;
/** Most step events one control-plane message carries (see {@link WorkflowEngine.broadcastEvents}). */
const STEP_EVENTS_PER_BROADCAST = 500;

const isStepEvent = (event: EngineEvent): boolean => event.type.startsWith('step.');

/** The default {@link WorkflowEngineDeps.timerBatchSize}. */
const DEFAULT_TIMER_BATCH = 500;

/** The default {@link WorkflowEngineDeps.waitForRunPollMs}. */
const DEFAULT_WAIT_FOR_RUN_POLL_MS = 250;

/** A `waitForRun` read interval: a finite value `>= 0` (`0` = no reads), else `undefined`. */
function validPollMs(ms: number | undefined): number | undefined {
  return ms !== undefined && Number.isFinite(ms) && ms >= 0 ? ms : undefined;
}

/** {@link WorkflowEngine.sweepBufferedSignals}: rows read per page. */
const BUFFERED_SWEEP_PAGE = 500;
/** {@link WorkflowEngine.sweepBufferedSignals}: pages per call, so one tick stays short. */
const BUFFERED_SWEEP_PAGES_PER_CALL = 4;
/**
 * {@link WorkflowEngine.sweepBufferedSignals}: wall-clock budget of one call. Past it the sweep
 * starts no further page or parent read, and the next call resumes where this one stopped.
 */
const BUFFERED_SWEEP_BUDGET_MS = 250;
/** {@link WorkflowEngine.sweepBufferedSignals}: rest between two full passes over the table. */
const BUFFERED_SWEEP_REST_MS = 10 * 60_000;

/** The most results of one run settled by one batched write (see `completeRemoteResult`). */
const RESULT_BATCH_MAX = 256;

/** The most runs one owed-resume write marks (see `WorkflowEngine.markResumeOwed`). */
const OWED_RESUME_BATCH_MAX = 500;

/**
 * How long a settled step result's acknowledgement waits for the run's resume before it marks the
 * run as owed one instead (see `WorkflowEngine.resumeOwed`). A turn that ends within it needs no mark.
 */
const OWED_RESUME_GRACE_MS = 3_000;

/** How a refused wake's durable request went (see `WorkflowEngine.stampWakeRequest`). */
type WakeStamp = 'stamped' | 'gone' | 'failed';

/**
 * The results `execute` returns when another instance holds the run's lease — no turn ran here, so the
 * wake that asked for it is not served yet — each with the durable request that wake made instead
 * (see `WorkflowEngine.resumeOwed`). By identity, so the result keeps the shape every caller sees.
 */
const leaseRefused = new WeakMap<RunResult, Promise<WakeStamp>>();

/**
 * How many runs this instance executes in-process at once when it runs them itself (the default
 * dispatcher without a run queue, deferred child starts): past it, run ids wait in memory in arrival
 * order. The runs are already persisted, so a dropped id is recovered by the pending-run poll or the
 * parent's next turn.
 */
const LOCAL_RUN_CONCURRENCY = 256;
/** Pending runs one {@link WorkflowEngine.runPending} poll takes at most. */
const PENDING_POLL_BATCH = 100;
/** How many dispatched runs this instance takes from the transport's run queue at once. */
const RUN_CONSUMER_CONCURRENCY = 64;
/** The most runs handed to {@link Transport.dispatchRuns} in one call. */
const RUN_DISPATCH_BATCH = 500;

/** Tries, and the first backoff, for telling a parent that its child finished (see `deliverToParent`). */
const PARENT_NOTIFY_ATTEMPTS = 4;
const PARENT_NOTIFY_BACKOFF_MS = 250;

/** What a lifecycle publish's run lease owner carries: `<instanceId>#lifecycle#<uuid>`. */
const LIFECYCLE_LEASE_MARK = '#lifecycle#';
/** Statuses a turn never begins on: finished for good. */
const FINISHED_STATUSES: readonly RunStatus[] = ['completed', 'cancelled', 'dead'];
/** {@link FINISHED_STATUSES} plus `failed`, for a turn that is not an explicit retry. */
const FINISHED_OR_FAILED: readonly RunStatus[] = [...FINISHED_STATUSES, 'failed'];

/**
 * The token prefix of every `ctx.waitForRun` waiter on `runId` or on the earlier runs of its
 * continue-as-new chain (every run of a chain shares the first one's id as a prefix).
 */
function runWaitChainPrefix(runId: string): string {
  const first = chainPredecessorsOf(runId)[0];
  return first !== undefined ? `${RUN_WAIT_TOKEN_PREFIX}${first}` : runWaitPrefix(runId);
}

/**
 * When a local step's `running` checkpoint is written (see {@link WorkflowEngineDeps.trackStepStart}):
 * before the body (`true`), never (`false`), or once the body has run for `afterMs`.
 */
export type TrackStepStart = boolean | { afterMs: number };

function normalizeTrackStepStart(value: TrackStepStart | undefined): boolean | { afterMs: number } {
  if (value === undefined) return true;
  if (typeof value === 'boolean') return value;
  const afterMs = Number(value.afterMs);
  if (!Number.isFinite(afterMs) || afterMs < 0) {
    throw new TypeError(
      `trackStepStart.afterMs must be a non-negative number, got ${value.afterMs}`,
    );
  }
  return afterMs === 0 ? true : { afterMs };
}
/** Default of {@link WorkflowEngineDeps.timerWakeHorizonMs}: timers due within 5 minutes. */
export const DEFAULT_TIMER_WAKE_HORIZON_MS = 5 * 60_000;
/** Bound of `WorkflowEngine.unresolvedSettles` (entries of writes that did not apply never leave). */
const UNRESOLVED_SETTLES_MAX = 10_000;

function timerWakeHorizonOf(value: number | undefined): number {
  return value !== undefined && Number.isFinite(value)
    ? Math.max(0, value)
    : DEFAULT_TIMER_WAKE_HORIZON_MS;
}

/** How often, at most, and how many times a wake dropped on a held lease looks again (see `recheckAfterLease`). */
const LEASE_RECHECK_MAX_MS = 2_000;
const LEASE_RECHECK_SLACK_MS = 100;

/**
 * How soon (ms) orphan recovery re-drives a REMOTE workflow run found `running` with a call in flight:
 * its turn was lost (an inline advance timed out, or the replica applying a decision died), so it is
 * parked on this short wake rather than the whole `reconcileMs` window. Re-driving dispatches a fresh
 * turn; the calls already in flight are not re-dispatched (their pending checkpoints dedupe them).
 */
const REMOTE_TURN_REDRIVE_MS = 1_000;

/**
 * The shortest step silence window under which a single dispatched step still asks for a lazy pickup
 * beat (see `WorkflowEngine.lazyPickupBeat`): ten times the beat's grace period.
 */
const LAZY_PICKUP_MIN_WINDOW_MS = 10 * PICKUP_BEAT_GRACE_MS;

/** Default {@link WorkflowEngineDeps.lostStepRecoveryMs}: 10 minutes of silence. */
export const DEFAULT_LOST_STEP_RECOVERY_MS = 600_000;

/**
 * How long after boot an engine waits before its lost-step recovery acts, at most (capped at the
 * window): a step that finished while every engine was down has its result waiting on the results
 * queue, and its job is already gone (removed on completion), so it must be consumed first.
 */
const LOST_STEP_BOOT_GRACE_MS = 120_000;

/** The slowest automatic liveness beat the engine asks a worker for (see {@link livenessBeatInterval}). */
const MAX_LIVENESS_BEAT_MS = 15_000;

/** The longest gap between two persisted pure-liveness beats of one step (see `persistHeartbeat`). */
const MAX_LIVENESS_PERSIST_MS = 60_000;

/**
 * The automatic liveness beat interval for a silence window: a fortieth of it, between 1 s and
 * {@link MAX_LIVENESS_BEAT_MS} (15 s for the 10-minute default), so a running step beats dozens of
 * times per window and one lost beat never matters.
 */
function livenessBeatInterval(windowMs: number): number {
  return Math.min(MAX_LIVENESS_BEAT_MS, Math.max(1_000, Math.round(windowMs / 40)));
}

/** `ms` as a short human duration for a log line (`42s`, `12m`, `3h`). */
function shortDuration(ms: number): string {
  if (ms < 120_000) return `${Math.round(ms / 1000)}s`;
  if (ms < 7_200_000) return `${Math.round(ms / 60_000)}m`;
  return `${Math.round(ms / 3_600_000)}h`;
}

/**
 * The most entries a per-step in-memory throttle/fallback map keeps (heartbeat writes, lease
 * re-arms, admitted queues). Each entry is a few dozen bytes; the cap is there so a long-lived pod
 * that hears the whole fleet's beats cannot grow without bound, while staying well above the number
 * of steps a fleet keeps in flight, so the throttles keep working at scale.
 */
const THROTTLE_MAP_CAP = 16_384;

/** `map.set(key, value)` keeping insertion order as recency, evicting the oldest past {@link THROTTLE_MAP_CAP}. */
function setBounded<K, V>(map: Map<K, V>, key: K, value: V): void {
  map.delete(key);
  map.set(key, value);
  while (map.size > THROTTLE_MAP_CAP) {
    const oldest = map.keys().next();
    if (oldest.done) break;
    map.delete(oldest.value);
  }
}

/** A step result waiting for its run's next batched settle. */
interface QueuedResult {
  result: StepResult;
  resolve: () => void;
  reject: (err: unknown) => void;
}

/** Fisher–Yates, in place. */
function shuffle<T>(items: T[]): T[] {
  for (let i = items.length - 1; i > 0; i -= 1) {
    const j = Math.floor(Math.random() * (i + 1));
    [items[i], items[j]] = [items[j] as T, items[i] as T];
  }
  return items;
}

/**
 * The routing token a dispatched step lands on: the step's own (broker-safe) name, suffixed by the
 * tenant the RUN belongs to. `runNamespace` — not the executing engine's namespace — is the tenant
 * axis, because an operator (namespace unset) drives runs of EVERY tenant: deriving the token from
 * the engine would send a tenant's work to the operator's own bare pool.
 *
 * An explicit {@link StepDef.partition} still wins, so a step pinned to a dedicated pool stays pinned.
 * `tenantGroup` maps `undefined`/`''`/`'default'` to the BARE token, so a single-pool deployment (and
 * every `default`-namespace run) keeps byte-identical wire names.
 */
function stepGroup(
  step: { name: string; partition?: string | undefined },
  runNamespace?: string | undefined,
): string {
  return tenantGroup(sanitizeQueueToken(step.name), step.partition ?? runNamespace);
}

/** True when version `a` is newer than `b` (numeric when both parse as numbers, else natural sort). */
function isNewerVersion(a: string, b: string): boolean {
  const na = Number(a);
  const nb = Number(b);
  if (!Number.isNaN(na) && !Number.isNaN(nb)) return na > nb;
  return a.localeCompare(b, undefined, { numeric: true }) > 0;
}

/** What a remote worker hands back: the output plus when it actually began (for queue-wait timing). */
interface RemoteResolution {
  output: unknown;
  startedAt?: number | undefined;
  events?: StepEvent[] | undefined;
  /** Read from a checkpoint another instance already settled (and announced): not written again. */
  settledElsewhere?: boolean | undefined;
}

interface PendingRemote {
  resolve: (result: RemoteResolution) => void;
  reject: (error: Error) => void;
}

/** A terminal/suspended transition handed to {@link WorkflowEngine.settleRun}. */
type RunOutcome =
  | { kind: 'completed'; output: unknown }
  | { kind: 'failed'; error: StepError }
  | { kind: 'suspended'; wakeAt?: number | undefined };

export interface WorkflowEngineDeps {
  store: StateStore;
  /** A single task transport. Shorthand for a one-entry `transports` pool (id `default`). */
  transport?: Transport | undefined;
  /**
   * An ordered pool of named transports. The engine dispatches on the first and fails over to the
   * next on a dispatch error; a step pins one via `ctx.step(step, input, { transport: id })`. Use
   * this instead of `transport` for failover / multi-broker setups.
   */
  transports?: NamedTransport[] | undefined;
  /**
   * Transports to build the first time a step pins one, instead of at construction (see
   * {@link OnDemandTransports}). A built one joins the pool after `transport(s)`, so unpinned steps
   * keep their failover order. A step pinned to one records it on its `pending` checkpoint, and
   * {@link WorkflowEngine.buildPendingTransports} builds the ones such steps still name after a
   * restart. The AdonisJS provider passes the keys of `config.transports` it did not build at boot.
   */
  onDemandTransports?: OnDemandTransports | undefined;
  /**
   * Cross-instance broadcast pub/sub for lifecycle events + cancellation (see {@link ControlPlane}).
   * Separate from the task `transport`; omit for a single-instance / local-only setup. A transport
   * that can also broadcast may be passed here as well.
   */
  controlPlane?: ControlPlane | undefined;
  /**
   * A turn that suspends on a timer due within this many ms (a `ctx.sleep`, a deadline) arms an
   * in-process wake for it on this instance, so the run resumes when the timer is due instead of on
   * the next timer poll (through the run queue when the engine has one). A hint: the lease
   * arbitrates, and the poll still resumes the run (on any instance) if this process goes away. Not
   * armed under a custom `clock`; `drain()` and the run's terminal write disarm it. `0` turns it off.
   * Default 5 minutes.
   */
  timerWakeHorizonMs?: number | undefined;
  /**
   * A push channel for "there is work" between instances (see {@link WakeBus}; Postgres
   * `LISTEN/NOTIFY` via `LucidStateStore.createWakeBus()`). Opt-in (the provider builds one with
   * `wakeups: 'push'`). A start this instance will not run itself (a custom `runDispatcher`, e.g. a
   * web pod that only enqueues) is published on it, and a message received wakes an idle worker loop
   * at once. Hints only: the pending-run poll still finds every run. Not needed beside a control
   * plane, whose `enqueued` message does the same. The caller owns and closes it.
   */
  wakeBus?: WakeBus | undefined;
  /** Epoch-ms clock; injectable for tests. Defaults to `Date.now`. */
  clock?: (() => number) | undefined;
  /**
   * Unique id for this engine instance, used for recovery leases. Defaults to a random id. Must be
   * unique per process: the lease fences instances by this id, so two processes sharing one would
   * share the lease and could execute the same run at once.
   */
  instanceId?: string | undefined;
  /**
   * Worker-pool partition for this engine. Stamped on every run it creates; the poll paths
   * (`runPending` / `recoverIncomplete` / `resumeDueTimers` / `sweepTimeouts`) only act on runs in
   * this namespace, and `resume` of a foreign run throws {@link NamespaceMismatch}.
   *
   * **`undefined` here makes this engine an operator**: it drives, recovers and resumes runs of EVERY
   * namespace (the store's poll filters no-op on `undefined`) and leaves its transports on their bare
   * prefix. That is what lets one control plane serve many tenant pools — the queue a step lands on
   * is derived from the RUN's namespace, not this engine's. Set a value to scope the instance to one
   * pool instead, so ONE state store can be shared across non-interchangeable pools (e.g. local dev
   * vs a cluster). `'default'` and `''` are the bare pool, byte-identical to a single-pool deployment.
   *
   * The AdonisJS provider maps `config/durable.ts` onto this: an absent `namespace` is `'default'` on
   * a `standalone` engine (it drives only the default pool, legacy rows included), and stays
   * `undefined` — the operator — only on a `topology: 'control-plane'` engine. Constructing the engine by
   * hand keeps the raw meaning above.
   */
  namespace?: string | undefined;
  /** Recovery lease duration in ms — how long this instance owns a run it picked up. Default 30s. */
  leaseMs?: number | undefined;
  /**
   * Flow-control admission backend for `ctx.step(step, input, { queue })`. Defaults to an in-process
   * {@link InMemoryAdmissionBackend} (per-instance caps). Inject a store/Redis-backed backend to make
   * the concurrency/rate/ordering caps GLOBAL across engine replicas.
   */
  admission?: AdmissionBackend | undefined;
  /**
   * Cap how many times crash-recovery may pick up the same still-`running` run before giving up and
   * moving it to the `dead` dead-letter state (a poison pill that crashes the process every boot).
   * Omit for unlimited (the default — recovery always retries).
   */
  maxRecoveryAttempts?: number | undefined;
  /**
   * How long (ms) a run may stay due while NO instance can resume it because its workflow version is
   * not registered anywhere, before it is moved to `dead` (code `workflow_not_registered`). A rolling
   * deploy skips such a run on purpose (skew protection): the pod still on the prior version picks it
   * up within seconds. A run that stays unresumable far past that — its workflow was renamed or
   * deleted — would otherwise be retried and logged on every tick forever. The clock starts when the
   * run became due (its `wakeAt` for a parked run, its last update otherwise), so a long sleep is not
   * counted. Default 24h; `0` disables (skip forever). A non-finite or negative value falls back to
   * the default.
   */
  unregisteredWorkflowGraceMs?: number | undefined;
  /**
   * Fallback re-drive window (ms) for a run that SUSPENDS with no natural timer — i.e. it's waiting on
   * an EVENT to wake it (a child's completion, a signal, a remote step with no `timeoutMs`) rather than
   * a `ctx.sleep`. Those events re-drive the run directly; but if the wake is LOST (the delivering pod
   * crashed / rolled mid-handoff), the run would otherwise sit `suspended` forever with `wakeAt: null` —
   * invisible to both the timer poller (no `wakeAt`) and crash-recovery (no lease). This stamps a
   * fallback `wakeAt` so {@link resumeDueTimers} re-drives it after the window; the re-drive is an
   * idempotent replay (a still-pending dependency re-suspends via the checkpoint guard, a settled one
   * advances), so it's a safe self-heal, not a retry that can double-dispatch. The primary event path
   * still wins first for a healthy run (it re-drives long before this fires), so this only ever fires
   * for a genuinely-orphaned run. Default 5min; set `0` to disable (the prior wake-forever behavior).
   * A non-finite or negative value falls back to the default.
   */
  reconcileMs?: number | undefined;
  /**
   * The most due timers one {@link WorkflowEngine.resumeDueTimers} pass loads and drives, most
   * overdue first. Every driving instance runs that pass each tick, so a wave of thousands of due
   * runs (a recovery after an outage, a fan's children waking together) is worked through in
   * batches instead of every instance loading and walking all of it. A non-finite or sub-1 value
   * falls back to the default. Default 500.
   */
  timerBatchSize?: number | undefined;
  /**
   * How long (ms) a BUFFERED event that no `waitForEvent` claimed is kept (see
   * {@link WorkflowEngine.publishEvent}'s buffering). Default `undefined`: kept until consumed, like a
   * buffered signal. When set, a `waitForEvent` skips (and removes) a candidate older than this, and
   * the worker tick's retention phase deletes expired rows across every name in bounded batches
   * (through {@link StateStore.pruneBufferedEvents}, when the store has it).
   */
  eventBufferTtlMs?: number | undefined;
  /**
   * Opt-in self-heal window (ms) for a remote step with NO `timeoutMs` whose dispatched job was LOST —
   * the worker crashed mid-step leaving no result, or the transport dropped the job (a Redis
   * flush/eviction, or a broker moving a stalled job to `failed` and removing it). The `pending`
   * checkpoint then has no result to resume on, and — BY DESIGN (see {@link reconcileMs}) — the
   * reconcile re-drive re-suspends a still-pending step rather than re-dispatching, so a slow-but-live
   * worker is never double-run. That safety means a genuinely-lost dispatch would otherwise hang
   * forever. When set, a reconcile re-drive that finds a remote step still `pending` PAST this window
   * re-dispatches it (bumping `attempts`, bounded by {@link remoteRedispatchMax}). Off by default:
   * re-dispatch can double-run a step whose original job is merely slow, so the window MUST exceed the
   * longest such step and the step MUST be idempotent. Prefer a per-step `timeoutMs` (tighter,
   * heartbeat-aware) where you can; this is the store-driven net for no-timeout steps that must
   * survive a lost dispatch. {@link WorkflowEngine.redispatchPending} is the manual counterpart.
   * When set it REPLACES the evidence-gated {@link lostStepRecoveryMs} (silence alone re-dispatches);
   * a worker's automatic liveness beats renew its lease, so a running step of a current worker is
   * never re-dispatched under it either.
   */
  remoteRedispatchMs?: number | undefined;
  /**
   * Minimum gap (ms) between two persisted heartbeats of one step (see `persistHeartbeat`). Default
   * 10s: beats can arrive every few seconds from a hot loop, and liveness observability must not
   * become a per-item UPDATE storm. It is also how stale a beat persisted by ANOTHER instance can be
   * when a step's dispatcher reads it, so the dispatcher allows this much extra silence once it sees
   * beats landing elsewhere. Mostly a testing knob.
   */
  heartbeatPersistThrottleMs?: number | undefined;
  /**
   * How often (ms) a remote step with a liveness `timeoutMs`, awaited in memory, re-reads its
   * checkpoint while it waits. With several engine instances sharing the results queue, the result
   * can be consumed by an instance other than the one awaiting it: that instance settles the
   * checkpoint, and its `step.completed` broadcast on the control plane ends the wait at once. This
   * poll ends it with no control plane, or when the broadcast is lost. Default 1000; `0` turns it
   * off (the wait then ends with the broadcast, or when `timeoutMs` runs out).
   */
  remoteResultPollMs?: number | undefined;
  /**
   * Max times {@link remoteRedispatchMs} re-dispatches one lost remote step before giving up and
   * failing it as a {@link RemoteStepError} (`code: 'remote_step_lost'`), so the run fails / dead-letters
   * instead of re-dispatching forever. Default 10. Ignored when `remoteRedispatchMs` is unset.
   */
  remoteRedispatchMax?: number | undefined;
  /**
   * Window (ms) of the evidence-gated LOST-STEP RECOVERY for a remote step with no `timeoutMs`
   * (durably suspended on its result). Default 600 000 (10 min); `0` turns it off. A `pending` step
   * is re-dispatched (same `stepId`, `attempts + 1`, at-least-once like any re-delivery, bounded by
   * {@link remoteRedispatchMax}) only when BOTH hold:
   *  - it has been silent for this window: no heartbeat since its dispatch, while the engine asks
   *    every such step's worker for automatic liveness beats ({@link RemoteTask.livenessBeatMs}), so
   *    a step that is still running keeps beating however long it runs and whatever its code does;
   *  - there is positive evidence nobody runs it: every live worker of its group sends liveness
   *    beats (its silence then means "not running", not "an older worker that never beats"), and the
   *    broker no longer holds the job ({@link Transport.inspectDispatch} says `gone`: evicted,
   *    removed, or finished with no result recorded).
   * When the evidence cannot be had (a transport that cannot inspect its jobs, an older or Python
   * worker live on the group) nothing is re-dispatched: the step stays `pending` and is reported by
   * `durable:runs --stale` / {@link WorkflowEngine.onStalled}, as before. The recovery runs inside the
   * run's own replay (the `reconcileMs` re-drive, under the run lease), so two replicas never
   * re-dispatch the same step, and a late result of the lost attempt finds the step settled and is
   * dropped. {@link remoteRedispatchMs}, when set, replaces it with its silence-only lease, and a
   * step with `timeoutMs` keeps its own in-memory liveness window.
   */
  lostStepRecoveryMs?: number | undefined;
  /**
   * Opt-in liveness window (ms) for a remote workflow TURN. A dispatched turn whose decision has not
   * landed, and whose worker has sent no run-scoped {@link Heartbeat}, within this window is presumed
   * lost: the timer poller re-drives the run by dispatching a fresh turn (new `taskId`, same history —
   * the worker's replay is deterministic), and a late decision for the old turn is dropped. Each
   * run-scoped beat pushes the deadline forward (throttled to one write per half window), so a worker
   * still replaying a long turn is never re-driven. For an INLINE executor (one that returns its
   * decision in-process) a lapsed window releases the run lease and leaves the run to crash recovery
   * instead of failing it. A `RemoteWorkflowExecutor`'s own `timeoutMs` is the per-workflow version of
   * this window; when both are set the shorter wins. Unset (the default) waits for the decision with
   * no deadline.
   */
  remoteAdvanceSilenceMs?: number | undefined;
  /**
   * How often (ms) `waitForRun` re-reads the run while it waits. Lifecycle events wake a wait at once,
   * but they only reach this instance for runs it executes (or through a control plane, best-effort),
   * so a run that settles on another pod is seen on the next read. Default 250. `0` turns the read
   * off and leaves the wait on events alone. Per-call `waitForRun(id, { pollMs })` overrides it.
   */
  waitForRunPollMs?: number | undefined;
  /**
   * Build the public callback URL for a `ctx.webhook()` token (e.g.
   * ``(t) => `https://api.example.com/durable/webhooks/${t}` ``). Populates
   * {@link DurableWebhook.url}. Omit if you build URLs yourself from the token.
   */
  webhookUrl?: ((token: string) => string) | undefined;
  /**
   * Provide the current W3C `traceparent` to stamp on each dispatched {@link RemoteTask}, so a
   * worker (including the Python SDK) continues the distributed trace. Keep core OTel-free: supply
   * `otelTraceparent` from `@dudousxd/nestjs-durable-otel`, or your own context reader. Omit to send none.
   */
  traceparent?: (() => string | undefined) | undefined;
  /**
   * Provide an opaque context carrier (tenant / user / correlation ids) to attach to each dispatched
   * {@link RemoteTask} as its `context`, so a worker (including the Python SDK) re-exposes it to the
   * step handler — cross-process propagation alongside the {@link traceparent}. Keep core dependency-free:
   * supply this from `@dudousxd/nestjs-context` or your own request-scoped reader. The engine never
   * inspects the returned object's shape. Omit to send none.
   *
   * Re-evaluated at each (re)dispatch — including a retry or a resume that the engine drives AFTER a
   * crash/scale-down, which runs OUTSIDE the originating request scope. On such a path this provider
   * may return empty or stale values (the request-scoped tenant/user is gone). Treat the carrier as
   * best-effort correlation/propagation metadata only — do NOT treat it as an authorization boundary.
   */
  context?: (() => Record<string, unknown> | undefined) | undefined;
  /**
   * Re-hydrate the originating context around a LOCAL step body, so a `@DurableStep` reader sees the
   * tenant / user / correlation ids that were live when the run was started — even on a path the
   * engine drives outside the originating request scope (a resume after crash/scale-down, a timer).
   * Given the carrier produced by {@link context} (may be empty/undefined) and the step body `fn`, it
   * runs `fn` with that context ambiently established (e.g. inside `@dudousxd/nestjs-context`'s ALS)
   * and returns its result. Keep core dependency-free: supply this from the nestjs wiring (which owns
   * nestjs-context) or your own ALS bridge. The handler signature is unchanged — re-hydration is
   * ambient. Default: passthrough (`(_, fn) => fn()`), so behavior is byte-identical when unset.
   */
  rehydrate?: (<T>(carrier: Record<string, unknown> | undefined, fn: () => T) => T) | undefined;
  /**
   * Tenancy: which customer's runs an app-facing call may see, and how a resumed run gets its tenant
   * back. The AdonisJS provider builds it from `@adonis-agora/context`; omit for no tenancy (every
   * call sees every run, as without it).
   */
  tenancy?: EngineTenancy | undefined;
  /**
   * Attempts for each saga compensation when the run fails (a transient undo — e.g. a refund API
   * hiccup — gets another try). Default 1 (no retry). Compensations must be idempotent.
   */
  compensationRetries?: number | undefined;
  /**
   * Upper bound (ms) on awaiting ONE dispatched saga compensation's worker result when its step def
   * carries no liveness `timeoutMs` of its own. Without a bound, a lost undo result held the failing
   * run's unwind open FOREVER — `running`, lease renewed, invisible to recovery and the DLQ. On
   * timeout the attempt fails like any other undo failure (retried up to `compensationRetries`,
   * then skipped loudly). Default 300 000 (5 min).
   */
  compensationTimeoutMs?: number | undefined;
  /**
   * Retention policy: hard-delete terminal runs (and their subtrees/checkpoints/waiters) once their
   * LAST activity (`updatedAt`) is older than the given age in ms, per terminal status. Swept by the
   * worker tick's `sweepRetention` phase (self-throttled to once a minute). Absent (default) keeps
   * everything forever — the pre-retention behavior. Register an {@link WorkflowEngine.onEvict}
   * listener to archive a run before it is deleted; a listener that THROWS skips that run's
   * deletion (archival failure must never lose data).
   */
  retention?: Partial<Record<'completed' | 'failed' | 'cancelled' | 'dead', number>> | undefined;
  /**
   * Scoped retention rules, swept alongside {@link retention} by the same throttled
   * `sweepRetention`: each deletes terminal runs in its `statuses` that match its `scope` (a tenant's
   * `namespace`, `tags`, `workflows`, search `attributes`) once older than `maxAgeMs`. The strictest
   * rule matching a run wins, since every rule is applied.
   */
  retentionPolicies?: ScopedRetentionPolicy[] | undefined;
  /**
   * The fleet-default dead-letter workflow: a run that goes `dead` (past `maxRecoveryAttempts`) is
   * handed to it — started with a {@link DeadLetter} input under the run id `dlq:<deadRunId>`, in the
   * dead run's namespace. A workflow's own `deadLetterWorkflow` (register option / static config)
   * wins. Idempotent by that run id, so a run dead-lettered twice is handled once. A handler run
   * (`dlq:…`) that itself goes dead is not routed again.
   */
  deadLetterWorkflow?: WorkflowRef | undefined;
  /**
   * How long an in-flight run must sit untouched — with the stranded signature (a wake-forever
   * suspension, or an old pending remote step whose worker heartbeat is silent) — before the
   * {@link WorkflowEngine.onStalled} listeners are notified. Default 900 000 (15 min, matching the
   * CLI's `--stale`). The sweep only runs when a listener is registered.
   */
  stalledAfterMs?: number | undefined;
  /**
   * Persist a `running` checkpoint when a local step's body begins, so an in-flight step shows up
   * in the dashboard (and a fresh page load / REST query) the moment it starts — not only once it
   * completes. The `step.started` lifecycle event is emitted either way (the live SSE view always
   * sees the start); this flag only controls the extra checkpoint write.
   *
   * - `true` (default): write it before the body starts, on every step.
   * - `{ afterMs }`: write it only once the body has been running for `afterMs` (as an
   *   insert-if-absent, so it never overwrites the settled row). A step that finishes sooner writes
   *   one checkpoint (`completed`), not two; a slow one still shows as `running` after `afterMs`.
   *   `afterMs: 0` is the same as `true`.
   * - `false`: never write it — you keep the live event but lose reload-survivable in-flight
   *   visibility.
   */
  trackStepStart?: TrackStepStart | undefined;
  /**
   * Where a freshly-`start`ed run executes (see {@link RunDispatcher}). Defaults to in-process: the
   * run executes on this instance asynchronously (a microtask), so `start` returns without blocking.
   * Pass a no-op dispatcher on a caller that must NOT run workflows (e.g. an API/dashboard pod), and
   * run `runPending` on a worker pod to pick those up; or a broker-backed one for a worker pool.
   */
  runDispatcher?: RunDispatcher | undefined;
  /**
   * How many parked workflow bodies this instance keeps in memory between turns (the sticky
   * continuation cache, see `sticky-continuation.ts`). A run whose body parked here on dispatched
   * `ctx.step` calls continues from where it stopped when its next turn runs on this instance,
   * instead of replaying from the top over its whole history: the turn re-reads only the steps it
   * parked on. Least recently used out first; an evicted run just replays. Default 2000. `0` turns
   * the cache off (every turn replays).
   */
  stickyRuns?: number | undefined;
  /** How long a parked body may sit idle in the sticky cache before it is dropped. Default 5 min. */
  stickyIdleMs?: number | undefined;
  /**
   * Ask the transports that can ({@link Transport.consumeRepliesFor}, e.g. BullMQ) to send the result
   * of a dispatched `ctx.step` back to this instance, which holds the body parked on it, rather than
   * to whichever engine instance takes it off the shared results. With several engine instances,
   * that is what keeps the sticky continuation hitting. A result whose instance is gone goes to the
   * shared results and replays elsewhere. Default `true` while the sticky cache is on.
   */
  routeReplies?: boolean | undefined;
  /**
   * Capabilities the control-plane itself advertises in its handshake descriptor (design §7.3). The
   * CP is a router, not an executor, so this is rarely needed — leave empty. Never gates which workers
   * are dispatchable (that's the worker descriptors); it only shapes the `missingOnLocal` delta.
   */
  controlPlaneCapabilities?: string[] | undefined;
  /**
   * The wire-protocol band the control-plane speaks, negotiated against each worker (design §7.4).
   * Defaults to the current single-major band. Widen the `range` when this CP can talk to workers on
   * an older/newer major; a worker whose band doesn't overlap this one is flagged
   * `protocol.incompatible` and its runs park `blocked` instead of dispatching into the void.
   */
  controlPlaneProtocol?: { version: number; range: [number, number] } | undefined;
  /**
   * How long (ms) a run parked `blocked` (no capable/compatible worker, design §7.5) waits before the
   * blocked-recovery poll re-drives it to re-check the live fleet. Default 5000. The run proceeds the
   * moment a capable+compatible worker appears on the next poll; a lower value trades broker SCANs for
   * faster pickup. A non-finite or sub-1 value falls back to the default.
   */
  blockedPollMs?: number | undefined;
  /**
   * Fire the PERSISTED schedules managed at runtime through {@link WorkflowEngine.schedules} on every
   * worker tick (`durable:work` / the embedded worker). Off by default, so a deployment that never
   * uses them doesn't need the `durable_schedules` table touched.
   */
  persistedSchedules?: boolean | undefined;
}

/** The statuses a run can be skipped in for an unregistered workflow — every non-terminal one. */
const UNREGISTERED_DEAD_LETTER_FROM: RunStatus[] = [
  'pending',
  'running',
  'suspended',
  'blocked',
  'cancelling',
];

/** Thrown by {@link WorkflowEngine.resume} when the run belongs to a different namespace. */
export class NamespaceMismatch extends Error {
  constructor() {
    super('namespace-mismatch');
    this.name = 'NamespaceMismatch';
  }
}

/**
 * Thrown by {@link WorkflowEngine.resume} when no workflow registered here (nor a live worker group)
 * can run the run's pinned `workflow@version`.
 */
export class WorkflowNotRegistered extends Error {
  constructor(workflow: string, version: string) {
    super(
      `workflow ${workflow}@${version} is not registered — keep the prior version deployed so in-flight runs can drain (skew protection)`,
    );
    this.name = 'WorkflowNotRegistered';
  }
}

/** See `WorkflowEngine.runGates`. */
interface RunGate {
  /** The last execution chained for the run in this process — the one running, or the queued one. */
  tail: Promise<RunResult>;
  /** The resume waiting for `tail`'s predecessor; later resumes coalesce into it until it starts. */
  queued?: { allowFailed: boolean; result: Promise<RunResult> } | undefined;
}

/**
 * A turn's ask that its suspend let go of the lease in the same write (see
 * `StateStore.settleTurn`): the positions it waits on, and what the write did, when it
 * did it.
 */
interface SuspendReleaseAsk {
  waitSeqs: number[];
  done?: TurnSettle;
}

/** A turn's ask that its terminal write let go of the lease too; `released` once it did. */
interface TerminalReleaseAsk {
  released?: boolean;
}

/**
 * The orchestrator. Owns workflow state and replays runs deterministically: each step's
 * result is checkpointed, so on resume a completed step returns its saved output instead of
 * re-executing. Remote steps are dispatched over the Transport; their results checkpoint the
 * same way local steps do.
 */
export class WorkflowEngine {
  private store: StateStore;
  /** Ordered transport pool (dispatch + failover). Empty = no remote steps. */
  private pool: TransportPool;
  /** The primary task transport (first of the pool), used to build an on-the-fly remote-workflow
   *  executor for convention dispatch. Undefined when no transport is wired. */
  private primaryTransport?: Transport | undefined;
  private controlPlane?: ControlPlane | undefined;
  private readonly clock: () => number;
  private readonly instanceId: string;
  /** Worker-pool partition stamped on created runs and used to scope the poll/resume paths.
   *  `undefined` is the OPERATOR: it scopes nothing and belongs to every namespace. */
  private readonly namespace: string | undefined;
  /**
   * Persisted, runtime-managed schedules: create/upsert/pause/resume/delete/list/trigger them, and
   * `tick()` fires the due ones (the worker tick does it when `persistedSchedules` is on). Needs a
   * store that persists schedules — the Lucid and in-memory stores do. See {@link ScheduleClient}.
   */
  readonly schedules: ScheduleClient;
  /** Whether the worker tick fires {@link schedules} (the `persistedSchedules` option). */
  persistedSchedulesEnabled: boolean;
  private leaseMs: number;
  /**
   * The engine clock when this instance was constructed. Every lease THIS incarnation writes ends at
   * or after `bootedAt + leaseMs`; a lease held under {@link instanceId} that ends before that was
   * written by a previous process that ran under the same id (a pod restarted after a crash) — see
   * {@link selfReclaimable}.
   */
  private readonly bootedAt: number;
  private maxRecoveryAttempts?: number | undefined;
  private unregisteredWorkflowGraceMs: number;
  private reconcileMs: number | undefined;
  /** Parked workflow bodies kept between turns (see {@link WorkflowEngineDeps.stickyRuns}). */
  private sticky: StickyCache;
  /** Pending runs claimed by {@link runPending} for the turn about to run them, as read by the claim. */
  private readonly claimedRuns = new Map<string, WorkflowRun>();
  /**
   * Steps sent after their run parked (see {@link holdStep}) whose row still says the send may not have
   * happened: by `runId:seq`, that row's deadline and when it was sent (real time).
   */
  private readonly unconfirmedSends = new Map<
    string,
    { runId: string; seq: number; deadline: number; at: number }
  >();
  private confirmTimer: ReturnType<typeof setTimeout> | undefined;
  /** The steps each turn in flight holds back for its suspend, and the ones being written ahead of it. */
  private readonly heldSteps = new Map<
    string,
    { held: HeldStep[]; writing: Set<Promise<void>>; error?: { cause: unknown } }
  >();
  /** Runs whose turn here has not written its outcome yet: it can carry a step's row. */
  private readonly carryingTurns = new Set<string>();
  /** The continuation each turn executing here runs in, by run id, while the turn runs. */
  private readonly turnContinuations = new Map<string, StickyContinuation>();
  /** Whether a transport routes this instance's step results back to it (see `routeReplies`). */
  private repliesRouted = false;
  /** The run row stamp (`updatedAt`, epoch ms) a turn here wrote when it settled `suspended`. */
  private readonly suspendStamps = new Map<string, number>();
  private heartbeatPersistThrottleMs: number;
  private timerBatchSize: number;
  private eventBufferTtlMs: number | undefined;
  private remoteRedispatchMs: number | undefined;
  private remoteResultPollMs: number;
  private remoteRedispatchMax: number;
  /** The lost-step recovery window (see {@link WorkflowEngineDeps.lostStepRecoveryMs}); `undefined` = off. */
  private lostStepRecoveryMs: number | undefined;
  /** `stepId|attempts` of the silent steps the recovery already logged it would not re-dispatch. */
  private readonly lostStepSkipsLogged = new Map<string, true>();
  private remoteAdvanceSilenceMs: number | undefined;
  private waitForRunPollMs: number;
  private webhookUrl?: ((token: string) => string) | undefined;
  private traceparent?: (() => string | undefined) | undefined;
  private context?: (() => Record<string, unknown> | undefined) | undefined;
  /** Establish the originating context ambiently around a local step body (see {@link WorkflowEngineDeps.rehydrate}). Default passthrough. */
  private rehydrate: <T>(carrier: Record<string, unknown> | undefined, fn: () => T) => T;
  private tenancy: EngineTenancy | undefined;
  private compensationRetries: number;
  private compensationTimeoutMs: number;
  private retention:
    | Partial<Record<'completed' | 'failed' | 'cancelled' | 'dead', number>>
    | undefined;
  private retentionPolicies: ScopedRetentionPolicy[];
  // -Infinity so the FIRST sweep always runs (a fake/test clock may start near 0).
  #lastRetentionSweepAt = Number.NEGATIVE_INFINITY;
  /** Archival hooks run (awaited, in order) before a retention eviction deletes a run. */
  private readonly evictListeners = new Set<
    (run: WorkflowRun, checkpoints: StepCheckpoint[]) => void | Promise<void>
  >();
  private stalledAfterMs: number;
  /** Pager hooks for the stranded-run signature (see {@link onStalled}). */
  private readonly stalledListeners = new Set<(info: StalledRunInfo) => void>();
  /** `runId → run.updatedAt ms` at last stalled notification, so one episode pages once. */
  readonly #notifiedStalled = new Map<string, number>();
  #lastStalledSweepAt = Number.NEGATIVE_INFINITY;
  /** Persist a `running` checkpoint at the start of a local step body (see {@link WorkflowEngineDeps.trackStepStart}). */
  private trackStepStart: boolean | { afterMs: number };
  /** Deferred `running` markers of local steps in flight, by run then seq (see {@link startStep}). */
  private readonly runningMarkers = new Map<
    string,
    Map<
      number,
      { timer: ReturnType<typeof setTimeout> | undefined; write: Promise<unknown> | undefined }
    >
  >();
  /** Where a freshly-started run executes — in-process by default (see {@link RunDispatcher}). */
  private runDispatcher: RunDispatcher;
  /**
   * True when NO custom `runDispatcher` was supplied — i.e. runs execute in-process via the default
   * fire-and-forget dispatcher. Only then does an internal handoff (continue-as-new, a deferred child)
   * own the run's pickup itself (a tracked {@link runOne}) so {@link drain} spans it end to end; with a
   * custom (no-op / broker) dispatcher the run executes off this instance, so the handoff guarantees
   * only the durable persist (the in-process rolled-back-transaction hazard doesn't apply there).
   */
  private usesInProcessDispatch: boolean;
  /** The control-plane's OWN handshake descriptor — negotiated against each worker's descriptor to
   *  detect protocol incompatibility before dispatch (design §7.3/§7.4). Built once at construction. */
  private readonly cpDescriptor: WorkerDescriptor;
  /** How long a `blocked` run waits before the recovery poll re-checks the live fleet (design §7.5). */
  private blockedPollMs: number;

  /** Per-key serialization for singleton workflows (admission, back-pressure, notify-on-release). */
  private readonly singletons: SingletonGate;
  /** Every registered workflow, keyed by `name@version` — so old versions stay runnable. */
  private readonly workflows = new Map<string, RegisteredWorkflow>();
  /** The newest registered version per workflow name — used to `start` new runs. */
  private readonly latest = new Map<string, RegisteredWorkflow>();
  /** Event name → subscribing workflow name → that workflow's subscriptions to it. See `onEvent`. */
  private readonly eventTriggers = new Map<string, Map<string, EventSubscription[]>>();
  /** Durable-entity subsystem (registers the `__entity` runner; see `registerEntity`). */
  private readonly entities: Entities;
  /** Colocated schedules (from `static schedule`) collected during auto-discovery; see `registerSchedules`. */
  readonly #discoveredSchedules: ScheduledWorkflow<string>[] = [];
  /** Event debounce/batch accumulators (register the `__evt_*` runners; see `accumulators.route`). */
  private readonly accumulators: EventAccumulators;
  /** In-flight remote steps awaiting a worker result, keyed by stepId. */
  private readonly pending = new Map<string, PendingRemote>();
  /** Each run's step results waiting to be settled on this instance — see {@link completeRemoteResult}. */
  private readonly resultQueues = new Map<string, QueuedResult[]>();
  /** Runs waiting to be marked as owed a resume by the next batched write — see {@link markResumeOwed}. */
  private readonly owedResumes: Array<{ runId: string; served: () => boolean; done: () => void }> =
    [];
  /** Whether an owed-resume write is in flight (the runs marked meanwhile go out in the next). */
  private markingOwedResumes = false;
  /** Per-step "reset the liveness timer" callbacks, called with the beat's worker timestamp when a
   *  heartbeat arrives. */
  private readonly heartbeatResets = new Map<string, (at: number | undefined) => void>();
  private readonly listeners = new Set<EngineListener>();
  /** Step interceptors (onion middleware around real local-step execution), first = outermost. */
  private readonly interceptors: StepInterceptor[] = [];
  /** Callbacks notified (on any instance) when a run is cancelled — for cooperative cancellation. */
  private readonly cancelListeners = new Set<(runId: string) => void>();
  /** Callbacks notified when a run is enqueued elsewhere — for low-latency cross-pod dispatch. */
  private readonly enqueuedListeners = new Set<(runId: string) => void>();
  /** The worker loop's wake-ups while it waits idle; see {@link onIdleWake}. */
  private readonly idleWakeListeners = new Set<(reason: IdleWakeReason) => void>();
  /** Notified when a run is dead-lettered (moved to `dead`) — a hook for a DLQ handler. */
  private readonly deadListeners = new Set<(run: WorkflowRun) => void>();
  /** The fleet-default dead-letter workflow's name — see {@link WorkflowEngineDeps.deadLetterWorkflow}. */
  private deadLetterWorkflow: string | undefined;
  /** Validators gating `engine.update`, keyed by `<workflow>:<updateName>`. */
  private readonly updateValidators = new Map<string, UpdateValidator>();
  /** Runs being cancelled WITH saga compensation — see `cancel({ compensate: true })`. */
  private readonly cancelRequested = new Set<string>();
  /** {@link announcedRoutes} reads, by routing token + workflow + version. */
  private readonly announcedRoutesCache = new Map<string, { at: number; sets: OnErrorRoute[][] }>();
  /** The merged schedule set the worker loop ticks with (see {@link adoptSchedules}). */
  #allSchedules: readonly ScheduledWorkflow<string>[] = [];
  /** Runtime pause overrides by schedule key (console-issued; win over the config's `paused`). */
  readonly #schedulePauseOverrides = new Map<string, boolean>();
  /** Schedule-pause broadcasts still being handed to the control plane (see {@link flushControl}). */
  readonly #controlInFlight = new Set<Promise<unknown>>();
  /** Flow-control admission backend for remote steps (see {@link registerQueue}). */
  private admission: AdmissionBackend;
  /** Runs on THIS instance blocked on admission, by queue — woken early on a freed-slot signal. */
  private readonly queueWaiters = new Map<string, Set<string>>();
  /** Which queue a dispatched step took a slot from, by stepId — so the result can release it.
   *  Bounded (see {@link setBounded}): the checkpoint's `queue` is the durable source. */
  private readonly stepQueue = new Map<string, string>();
  /** Executions currently in flight, so a graceful shutdown can wait for them to settle. */
  private readonly inflight = new Map<Promise<RunResult>, string>();
  /**
   * Runs whose recovery lease this instance LOST while their turn was still executing — a renew
   * came back false (another instance took over after expiry), or drain released the lease on
   * timeout. A fenced turn must not settle: its outcome was computed by a now-zombie executor, and
   * the new owner is (re)executing the same run — writing would clobber/interleave with the owner's
   * writes. `settleRun` checks this and degrades to an echo; `execute`'s finally clears the mark.
   */
  private readonly leaseLostRuns = new Set<string>();
  /**
   * The lease handle of each execution in flight in this process, by run id. A path that gives the run
   * lease away mid-execution on purpose (a remote turn suspending on its dispatched decision, see
   * {@link releaseTurnLease}) flags it, so the execution's renew loop stops renewing and never reads its
   * own release as a takeover: a late `false` renew would otherwise fence whoever applies the decision.
   */
  private readonly executionLeases = new Map<string, { handedOff: boolean }>();
  /** In-process wakes armed for runs suspended on a timer (see {@link armTimerWake}). */
  private readonly timerWakes = new Map<string, ReturnType<typeof setTimeout>>();
  /** The history (and frontier) a turn's {@link StateStore.beginTurn} read with its lease. */
  private readonly turnHistory = new Map<string, { history: StepCheckpoint[]; frontier: number }>();
  /** Runs a turn's {@link StateStore.beginTurn} flipped from `pending` to `running`. */
  private readonly turnStarted = new Set<string>();
  /** {@link startableWorkflows}, cached until the next registration. */
  private startKeys: string[] | undefined;
  private timerWakeHorizonMs: number;
  private readonly customClock: boolean;
  private wakeBus: WakeBus | undefined;
  private unsubscribeWakeBus: (() => void) | undefined;
  /** {@link startConsumers} was called: this process is a worker, across config reloads too. */
  private consumersStarted = false;
  /** Runs a caller just locked to execute now, so their turn has nothing to prove and no await to add. */
  private readonly lockedForTurn = new Set<string>();
  /** Runs this instance holds for a moment and will release, not to execute (see {@link handOffDue}). */
  private readonly claimsInFlight = new Map<string, number>();
  /** How many such claims each run has had, so a proof can tell one came and went (see {@link proveOwnLease}). */
  private readonly claimsMade = new Map<string, number>();
  /** Stable decision handler subscribed on every remote executor's transport (see registerRemote). */
  private readonly decisionHandler = (decision: WorkflowDecision): Promise<void> => {
    // A transport that delivers the decision from INSIDE its own `dispatchWorkflowTask` (an in-process
    // broker) would otherwise wait on the run gate the dispatching execution still holds. Apply it once
    // that execution has returned instead; it is tracked, so drain still waits for it.
    if (turnDispatchAls.getStore() === decision?.runId) {
      this.trackEffect(this.completeRemoteDecision(decision));
      return Promise.resolve();
    }
    return this.completeRemoteDecision(decision);
  };
  /** Earliest clock time an awaited turn's deadline is worth reading again (`runId` → clock ms), the
   *  read throttle for {@link rearmDecisionDeadline}. */
  private readonly decisionDeadlineRearms = new Map<string, number>();
  /** Whether any registered remote executor carries its own turn window (`decisionTimeoutMs`). */
  private anyDecisionTimeout = false;
  /**
   * The in-process execution gate, by run id: the execution of the run currently in flight in THIS
   * process (`tail`), and at most one resume queued behind it (`queued`). See {@link resumeRun}.
   *
   * The run lease is keyed by engine instance, so it fences OTHER processes only: to the store, a
   * second execution in this same process holds the very same lease. Without this gate, a resume
   * landing while this process was still executing the run (a signal delivered while the run parks,
   * a late step result, an explicit `resume()`, a second wake-up) went straight past the lease and
   * ran the body concurrently — a not-yet-checkpointed step executed twice.
   */
  private readonly runGates = new Map<string, RunGate>();
  /**
   * Post-settle side effects (parent notify, singleton wake) fired fire-and-forget AFTER a run's
   * status was persisted. They run OFF the `execute()` path — the caller of `execute()` must never
   * block on them — but they still issue store writes (waking a suspended parent, dispatching a
   * gated singleton run), so `drain()` has to wait for them too. Left untracked, those writes can
   * land after a test's global Lucid transaction rolled back ("Transaction query already complete"
   * as an unhandled rejection) or after a graceful shutdown thought it was done. See {@link track}
   * vs {@link trackEffect}: `inflight` is the execute() path, `postSettle` is everything that
   * escapes it.
   */
  private readonly postSettle = new Set<Promise<unknown>>();
  /** Runs this instance dispatched to itself, executed at most {@link LOCAL_RUN_CONCURRENCY} at once. */
  private readonly localRuns = new BoundedRunner(LOCAL_RUN_CONCURRENCY);
  /** Deferred child starts (see {@link startChildDeferred}), at most {@link LOCAL_RUN_CONCURRENCY} at once. */
  private readonly childStarts = new BoundedRunner(LOCAL_RUN_CONCURRENCY);
  /**
   * The transport whose run queue this engine dispatches runs through and consumes (see
   * {@link Transport.dispatchRuns}), when the primary transport has one and no custom
   * `runDispatcher` was supplied. Unset: runs execute on the instance that dispatches them.
   */
  private runQueue: Transport | undefined;
  /** Stops this instance's run-queue consumer (see {@link Transport.onRun}); unset once stopped. */
  private stopRunConsumer: (() => Promise<void>) | undefined;
  /** Runs waiting to go out in the next {@link Transport.dispatchRuns} batch, by run id. */
  private readonly runBuffer = new Map<
    string,
    { run: RunDispatch; namespace: string | undefined }
  >();
  private runFlushScheduled = false;
  /** When a failed {@link Transport.dispatchRuns} was last reported, and how many failed since. */
  private runEnqueueWarnedAt = Number.NEGATIVE_INFINITY;
  private runEnqueueFailures = 0;
  /** Re-checks scheduled for runs whose wake found another instance's lease (see {@link recheckAfterLease}). */
  private readonly leaseRetries = new Map<string, ReturnType<typeof setTimeout>>();
  /** Why each run is being woken on this instance, until the turn that answers it starts. */
  private readonly wakeReasons = new Map<string, WakeReason>();
  /**
   * The step fans each executing turn on this instance read with nothing in flight: first seq -> the
   * highest seq read. Written by {@link callRemoteAll}, read when the turn lets go of the lease.
   */
  private readonly turnSettledFans = new Map<string, Map<number, number>>();
  /** The kept wake reasons each executing turn on this instance serves (see {@link execute}). */
  private readonly turnServedWakes = new Map<string, Set<string>>();
  /**
   * `<runId>:<seq>` of the steps (not of a step fan) whose result this instance settled and whose
   * run it then resumed, with when, kept for a lease. That resume runs a turn after any this instance
   * is executing, or asks the lease holder for one, so the re-check after an in-process turn
   * ({@link recheckWaitSeqs}) has no wake to recover for such a step: resuming again would only
   * replay the run once more.
   */
  private readonly settledHere = new Map<string, number>();
  /** {@link sweepBufferedSignals}: the id the pass in progress resumes after, `undefined` between passes. */
  private bufferedSweepCursor: string | undefined;
  private bufferedSweepActive = false;
  private lastBufferedSweepEndedAt = Number.NEGATIVE_INFINITY;
  private draining = false;
  /** Aborted by {@link beginDrain}: the {@link StepLogger.signal} of every local step this engine runs. */
  private readonly drainAbort = new AbortController();
  /** Shutdown wait already spent before/alongside {@link drain} (see {@link beginDrain}). */
  private drainSpentMs = 0;
  /** Re-arms the deadline of every {@link drain} currently waiting, when more wait is reported. */
  private readonly drainRearms = new Set<() => void>();

  /** Attach the engine's step result, heartbeat and step-event handlers to a transport pool. */
  private bindPool(pool: TransportPool): void {
    pool.bind(
      async (result) => {
        this.heartbeatWrites.delete(result.stepId);
        // In-memory path (a `timeoutMs` step awaiting on THIS instance): resolve its pending promise.
        const waiter = this.pending.get(result.stepId);
        if (waiter) {
          this.pending.delete(result.stepId);
          if (result.status === 'completed') {
            waiter.resolve({
              output: result.output,
              startedAt: result.startedAt,
              events: result.events,
            });
          } else {
            waiter.reject(new RemoteStepError(result.error));
          }
          return;
        }
        // Durable path: no in-memory waiter (the step suspended the run, possibly on another
        // instance) → settle the checkpoint and resume the run here. The settle is awaited so the
        // result isn't acked before it's durable, but the resume is fire-and-forget (see
        // completeRemoteResult) so a resumed turn awaiting its NEXT step can't wedge this serial loop.
        await this.completeRemoteResult(result);
      },
      // A heartbeat for an in-flight long step resets its liveness window (see callRemote) and is
      // persisted (throttled) on the step's checkpoint so liveness is visible cross-process. With no
      // in-memory waiter (the step suspended DURABLY, possibly on another instance) the beat rearms
      // the step's durable LEASE instead, so a worker still holding a long step is never presumed
      // lost and double-dispatched (see rearmStepLease).
      //
      // A RUN-scoped beat (no `stepId`: a worker replaying a long workflow TURN) keeps that turn alive
      // instead: an inline advance awaiting on THIS instance rearms its in-memory deadline, otherwise
      // the awaited turn's durable re-drive deadline moves forward (see rearmDecisionDeadline).
      async (beat) => {
        if (!beat.stepId) {
          const resetTurn = this.heartbeatResets.get(turnBeatKey(beat.runId));
          if (resetTurn) resetTurn(beat.at);
          else await this.rearmDecisionDeadline(beat.runId);
          return;
        }
        const reset = this.heartbeatResets.get(beat.stepId);
        // An automatic liveness beat never rearms a `timeoutMs` window, which measures the handler's
        // own beats (the engine does not ask such a step for them; this guards a worker that sends
        // them anyway).
        if (reset) {
          // …nor is it persisted where that window could read it back (its cross-instance salvage).
          if (beat.liveness) return;
          reset(beat.at);
        } else await this.rearmStepLease(beat.runId, beat.seq);
        this.persistHeartbeat(beat);
      },
      // A remote workflow worker streams each local step's lifecycle (running → completed/failed) so
      // it's checkpointed live, not all-at-once when the long turn ends.
      async (event) => {
        await this.persistStepEvent(event);
      },
    );
  }

  /** Subscribe the engine's control-message handler to a control plane. */
  private bindControlPlane(plane?: ControlPlane): void {
    plane?.onControl((msg) => {
      if (msg.from === this.instanceId) return;
      if (msg.kind === 'event') {
        // `at` may be a string after JSON transit (Redis) — normalize back to a Date.
        this.deliver(markRemoteEvent({ ...msg.event, at: new Date(msg.event.at) }));
        this.settleAwaitedElsewhere(msg.event);
      } else if (msg.kind === 'events') {
        for (const event of msg.events) {
          this.deliver(markRemoteEvent({ ...event, at: new Date(event.at) }));
          this.settleAwaitedElsewhere(event);
        }
      } else if (msg.kind === 'cancel') {
        this.notifyCancelled(msg.runId);
      } else if (msg.kind === 'schedulePause') {
        // A console on another instance paused/resumed a schedule — apply it here so THIS ticker
        // honors it too (runtime-only; a deploy resets to the config).
        this.#schedulePauseOverrides.set(msg.key, msg.paused);
      } else if (msg.kind === 'enqueued') {
        // A run was enqueued on another instance — let worker subscribers pick it up immediately
        // instead of waiting for the next poll. (Self-broadcasts are already filtered above.)
        this.wakeIdle('work');
        for (const fn of this.enqueuedListeners) {
          try {
            fn(msg.runId);
          } catch {
            /* an enqueue listener must not break the engine */
          }
        }
      }
    });
  }

  /** The default in-process run dispatcher (see {@link WorkflowEngineDeps.runDispatcher}). */
  private createDefaultDispatcher(): RunDispatcher {
    return {
      dispatch: (runId) =>
        this.trackEffect(
          this.localRuns.submit(runId, () =>
            this.runOne(runId).catch((err) => {
              console.warn(
                `[adonis-durable] in-process pickup of run ${runId} failed (a pending-run poll or recovery retries it): ${
                  err instanceof Error ? err.message : String(err)
                }`,
              );
            }),
          ),
        ),
    };
  }

  constructor(deps: WorkflowEngineDeps) {
    this.store = deps.store;
    this.pool = new TransportPool(
      deps.transports ?? (deps.transport ? [{ id: 'default', transport: deps.transport }] : []),
      deps.onDemandTransports,
    );
    this.primaryTransport = deps.transports?.[0]?.transport ?? deps.transport;
    this.controlPlane = deps.controlPlane;
    this.clock = deps.clock ?? Date.now;
    this.admission = deps.admission ?? new InMemoryAdmissionBackend(this.clock);
    // Wake this instance's admission-blocked runs the moment a slot frees anywhere in the fleet,
    // instead of waiting for their retry tick. Best-effort (the retry tick remains the guarantee).
    this.admission.onFreed?.((queue) => this.wakeQueueWaiters(queue));
    this.instanceId = deps.instanceId ?? globalThis.crypto.randomUUID();
    // `''` is the default pool (the transports already treat it as bare): normalize it here so the
    // runs this engine stamps, and the pool it polls, are the default pool's.
    this.namespace = deps.namespace === '' ? DEFAULT_NAMESPACE : deps.namespace;
    // The control-plane's own handshake descriptor — the side negotiated AGAINST each worker so a
    // protocol-incompatible fleet is detected before dispatch (design §7.3). Scoped to this engine's
    // namespace/partition; capabilities/protocol are config-driven (default: current single major).
    this.cpDescriptor = controlPlaneDescriptor({
      instanceId: this.instanceId,
      ...(deps.controlPlaneCapabilities !== undefined
        ? { capabilities: deps.controlPlaneCapabilities }
        : {}),
      ...(deps.controlPlaneProtocol !== undefined ? { protocol: deps.controlPlaneProtocol } : {}),
      ...(this.namespace !== undefined && this.namespace !== 'default'
        ? { namespace: this.namespace }
        : {}),
    });
    // A non-finite or sub-1 poll falls back to the default: NaN would park a blocked run on an
    // unreachable wake, and 0 would re-drive it in a hot loop.
    const blockedPoll = deps.blockedPollMs;
    this.blockedPollMs =
      blockedPoll !== undefined && Number.isFinite(blockedPoll) && blockedPoll >= 1
        ? blockedPoll
        : 5000;
    // Propagate the engine's namespace to its transport(s) so the SAME namespace that partitions the
    // store also partitions the transport's queues/keys — set once on the engine, applied everywhere.
    // The transport makes "default" a no-op (byte-identical names); an empty pool is a no-op too.
    // An operator (no namespace) skips this entirely: not calling `useNamespace` IS the bare prefix,
    // which is what it must stay on to reach every tenant's queues.
    if (this.namespace !== undefined) this.pool.useNamespace(this.namespace);
    if (this.namespace !== undefined) this.controlPlane?.useNamespace?.(this.namespace);
    this.leaseMs = deps.leaseMs ?? 30_000;
    this.bootedAt = this.clock();
    this.maxRecoveryAttempts = deps.maxRecoveryAttempts;
    const grace = deps.unregisteredWorkflowGraceMs;
    this.unregisteredWorkflowGraceMs =
      grace !== undefined && Number.isFinite(grace) && grace >= 0 ? grace : 24 * 60 * 60 * 1000;
    // Default 5min; an explicit 0 disables the fallback (opt back into wake-forever-on-lost-event). A
    // non-finite or negative value falls back to the default rather than silently disabling the net
    // (NaN) or stamping a wake in the past that re-drives the run every tick (negative).
    const reconcile = deps.reconcileMs;
    this.reconcileMs =
      reconcile === undefined || !Number.isFinite(reconcile) || reconcile < 0
        ? 300_000
        : reconcile || undefined;
    const stickyRuns = deps.stickyRuns ?? DEFAULT_STICKY_RUNS;
    const stickyIdle = deps.stickyIdleMs ?? DEFAULT_STICKY_IDLE_MS;
    this.sticky = new StickyCache(
      Number.isFinite(stickyRuns) ? Math.max(0, Math.floor(stickyRuns)) : DEFAULT_STICKY_RUNS,
      Number.isFinite(stickyIdle) && stickyIdle >= 0 ? stickyIdle : DEFAULT_STICKY_IDLE_MS,
    );
    // Validated like `timerBatchSize`: a NaN/negative throttle would silently disable the
    // cross-instance liveness salvage (`timeoutMs + NaN` never compares true). `0` stays valid.
    const throttle = deps.heartbeatPersistThrottleMs;
    this.heartbeatPersistThrottleMs =
      throttle !== undefined && Number.isFinite(throttle) && throttle >= 0 ? throttle : 10_000;
    // A non-finite or sub-1 value falls back to the default: a NaN limit would stall timer recovery.
    const batch = deps.timerBatchSize;
    this.timerBatchSize =
      batch !== undefined && Number.isFinite(batch) && batch >= 1
        ? Math.floor(batch)
        : DEFAULT_TIMER_BATCH;
    const ttl = deps.eventBufferTtlMs;
    this.eventBufferTtlMs = ttl !== undefined && Number.isFinite(ttl) && ttl > 0 ? ttl : undefined;
    // Opt-in: unset (or 0) leaves the by-design "re-suspend a lost dispatch, never re-dispatch" behavior.
    this.remoteRedispatchMs = deps.remoteRedispatchMs || undefined;
    this.remoteRedispatchMax = Math.max(1, deps.remoteRedispatchMax ?? 10);
    // On by default (evidence-gated, see WorkflowEngineDeps.lostStepRecoveryMs): `0` turns it off, a
    // non-finite or negative value falls back to the default.
    const recovery = deps.lostStepRecoveryMs;
    this.lostStepRecoveryMs =
      recovery === undefined || !Number.isFinite(recovery) || recovery < 0
        ? DEFAULT_LOST_STEP_RECOVERY_MS
        : recovery || undefined;
    const resultPoll = deps.remoteResultPollMs;
    this.remoteResultPollMs =
      resultPoll !== undefined && Number.isFinite(resultPoll) && resultPoll >= 0
        ? resultPoll
        : DEFAULT_REMOTE_RESULT_POLL_MS;
    // Opt-in: unset (or 0) keeps the unbounded wait for a remote workflow turn's decision.
    this.remoteAdvanceSilenceMs = deps.remoteAdvanceSilenceMs || undefined;
    this.waitForRunPollMs = validPollMs(deps.waitForRunPollMs) ?? DEFAULT_WAIT_FOR_RUN_POLL_MS;
    this.webhookUrl = deps.webhookUrl;
    this.traceparent = deps.traceparent;
    this.context = deps.context;
    // Default passthrough: with no bridge supplied, a local step body runs exactly as before.
    this.rehydrate = deps.rehydrate ?? ((_carrier, fn) => fn());
    this.tenancy = deps.tenancy;
    this.compensationRetries = Math.max(1, deps.compensationRetries ?? 1);
    this.compensationTimeoutMs = Math.max(1_000, deps.compensationTimeoutMs ?? 300_000);
    this.retention = deps.retention;
    this.retentionPolicies = deps.retentionPolicies ?? [];
    this.deadLetterWorkflow =
      deps.deadLetterWorkflow !== undefined ? workflowName(deps.deadLetterWorkflow) : undefined;
    this.persistedSchedulesEnabled = deps.persistedSchedules ?? false;
    this.schedules = new ScheduleClient(
      this.store,
      {
        start: (workflow, input, runId, opts) => this.start(workflow, input, runId, opts),
        getRun: (runId) => this.store.getRun(runId),
        isDraining: () => this.draining,
        tenant: () => this.startTenant(undefined),
        visible: (record) => this.runVisibleNow({ tenantId: record.tenantId } as WorkflowRun),
      },
      { namespace: this.namespace, clock: this.clock },
    );
    this.stalledAfterMs = Math.max(60_000, deps.stalledAfterMs ?? 900_000);
    this.trackStepStart = normalizeTrackStepStart(deps.trackStepStart);
    // Default: execute the run on this instance, asynchronously, so `start` never blocks on the body.
    // A failed pickup is reported, never thrown (the run stays `pending`, or leased until its lease
    // lapses, for a `runPending` poll or recovery to retry); run failures themselves are handled
    // inside `execute` and surfaced as the run's `failed` state. What reaches here is the store or
    // the registry refusing the pickup — a lost connection, a missing table, an unregistered version.
    this.usesInProcessDispatch = deps.runDispatcher === undefined;
    this.timerWakeHorizonMs = timerWakeHorizonOf(deps.timerWakeHorizonMs);
    this.customClock = deps.clock !== undefined;
    this.bindWakeBus(deps.wakeBus);
    //
    // Tracked from the moment of dispatch (see {@link trackEffect}): the pickup leases and reads the
    // run before its execution enters `inflight`, so a bare `queueMicrotask` let `drain()` find both
    // registries empty in that gap and return while the pickup was still about to write — onto a
    // closed connection, or a dropped schema. The one-microtask defer is kept.
    //
    // Bounded: a wide fan's children wait here as run ids instead of all executing at once.
    this.runDispatcher = deps.runDispatcher ?? this.createDefaultDispatcher();
    // A primary transport with a run queue shared by every instance distributes the runs instead:
    // every run this engine would execute on itself goes through the queue, and every instance
    // consuming it (each driving instance) takes its share. A custom dispatcher owns execution
    // itself, so it never uses the queue.
    const runQueue = this.primaryTransport;
    this.runQueue =
      this.usesInProcessDispatch &&
      typeof runQueue?.dispatchRuns === 'function' &&
      typeof runQueue.onDispatchedRun === 'function'
        ? runQueue
        : undefined;
    const engineRef = this;
    this.singletons = new SingletonGate({
      get store() {
        return engineRef.store;
      },
      clock: this.clock,
      dispatch: (runId) => {
        void this.dispatchRun(runId, 'wake', { lookup: true });
      },
      configFor: (run) =>
        (
          this.workflows.get(versionKey(run.workflow, run.workflowVersion)) ??
          this.latest.get(run.workflow)
        )?.singleton,
      onAdmitted: (run, key, waitedMs) =>
        this.emit({
          type: 'singleton.admitted',
          runId: run.id,
          workflow: run.workflow,
          namespace: run.namespace,
          name: key,
          queueMs: waitedMs,
        }),
    });
    this.bindPool(this.pool);
    // Step results come back to the instance holding the body parked on the step, where a transport
    // can route them (see WorkflowEngineDeps.routeReplies).
    if ((deps.routeReplies ?? true) && this.sticky.enabled) {
      this.repliesRouted = this.pool.routeReplies(this.instanceId);
    }
    // Control plane: re-broadcast lifecycle events from OTHER instances to this instance's
    // subscribers (cross-pod live-tail), and act on cancellations issued elsewhere. A broker may
    // echo our own publish back — ignore those (we already handled them locally) to avoid duplicates.
    this.bindControlPlane(this.controlPlane);
    this.accumulators = new EventAccumulators(this);
    this.entities = new Entities(this, {
      bufferSignal: (token, payload) => this.store.bufferSignal(token, payload),
      wakeWaiter: (token, payload) => this.wakeSignalWaiter(token, payload),
      ensureStarted: (workflow, input, runId) => this.start(workflow, input, runId),
    });
    // Consume the run queue last, once the transport has this engine's namespace. A process whose
    // transport defers its consumers (an ace command) still dispatches through the queue and leaves
    // the runs to the instances that consume it.
    this.consumeRuns();
  }

  /**
   * Listen to `bus`, and no longer to the one before it. A hint from another instance (or a reconnect,
   * after which hints may have been lost) makes an idle worker loop look for work now.
   */
  private bindWakeBus(bus: WakeBus | undefined): void {
    if (bus === this.wakeBus) return;
    this.unsubscribeWakeBus?.();
    this.wakeBus = bus;
    this.unsubscribeWakeBus = bus?.subscribe(() => this.wakeIdle('work'));
  }

  /** @internal Provider callback used by {@link reload}. */
  #reloadHandler?: (nextConfig?: DurableConfig) => Promise<DurableConfig>;

  /** @internal Bind the provider-owned live reload entry point. */
  bindReload(handler: (nextConfig?: DurableConfig) => Promise<DurableConfig>): void {
    this.#reloadHandler = handler;
  }

  /**
   * Reload `config/durable.ts` in place without a redeploy. Without an argument the provider's
   * stored config source (a plain object or `configProvider.create(...)`) is resolved again; pass a
   * config to apply one directly. The provider validates it with `defineConfig` and rebuilds the
   * config-dependent store, transports, control plane, admission/queues, timeouts and worker before
   * swapping atomically. This engine singleton stays the same, so app code holding it sees the
   * update; an invalid config or failing driver factory rejects and the previous config keeps
   * working. Topology, namespace, instanceId, discovery paths and consoleCommands are boot-only and
   * refused with the previous config kept.
   */
  async reload(nextConfig?: DurableConfig): Promise<DurableConfig> {
    if (!this.#reloadHandler) {
      throw new Error(
        '[@adonis-agora/durable] reload() is only available on the WorkflowEngine built by DurableProvider',
      );
    }
    return this.#reloadHandler(nextConfig);
  }

  /**
   * @internal Apply a fully prepared config generation in place. Every fallible step (building the
   * next pool, registering queues, subscribing to a new control plane) runs before any field is
   * swapped, so a throw leaves the previous generation untouched.
   */
  applyReloadConfig(deps: WorkflowEngineDeps, queues: readonly QueueConfig[] = []): void {
    const nextStore = deps.store;
    const nextAdmission: AdmissionBackend =
      deps.admission ?? new InMemoryAdmissionBackend(this.clock);
    if (nextAdmission !== this.admission) {
      nextAdmission.onFreed?.((queue) => this.wakeQueueWaiters(queue));
    }
    for (const queue of queues) nextAdmission.register(queue);

    const stickyRuns = deps.stickyRuns ?? DEFAULT_STICKY_RUNS;
    const stickyIdle = deps.stickyIdleMs ?? DEFAULT_STICKY_IDLE_MS;
    const nextStickyMaxEntries = Number.isFinite(stickyRuns)
      ? Math.max(0, Math.floor(stickyRuns))
      : DEFAULT_STICKY_RUNS;
    const nextStickyIdleMs =
      Number.isFinite(stickyIdle) && stickyIdle >= 0 ? stickyIdle : DEFAULT_STICKY_IDLE_MS;
    const nextSticky =
      this.sticky.maxEntries === nextStickyMaxEntries && this.sticky.maxIdleMs === nextStickyIdleMs
        ? this.sticky
        : new StickyCache(nextStickyMaxEntries, nextStickyIdleMs);

    const nextPool = new TransportPool(
      deps.transports ?? (deps.transport ? [{ id: 'default', transport: deps.transport }] : []),
      deps.onDemandTransports,
    );
    this.bindPool(nextPool);
    if (this.namespace !== undefined) nextPool.useNamespace(this.namespace);
    const repliesRouted =
      (deps.routeReplies ?? true) && nextSticky.enabled
        ? nextPool.routeReplies(this.instanceId)
        : false;

    const nextControlPlane = deps.controlPlane;
    if (nextControlPlane !== this.controlPlane) {
      if (this.namespace !== undefined) nextControlPlane?.useNamespace?.(this.namespace);
      this.bindControlPlane(nextControlPlane);
    }

    const blockedPoll = deps.blockedPollMs;
    const nextBlockedPollMs =
      blockedPoll !== undefined && Number.isFinite(blockedPoll) && blockedPoll >= 1
        ? blockedPoll
        : 5000;
    const grace = deps.unregisteredWorkflowGraceMs;
    const nextGrace =
      grace !== undefined && Number.isFinite(grace) && grace >= 0 ? grace : 24 * 60 * 60 * 1000;
    const reconcile = deps.reconcileMs;
    const nextReconcile =
      reconcile === undefined || !Number.isFinite(reconcile) || reconcile < 0
        ? 300_000
        : reconcile || undefined;
    const throttle = deps.heartbeatPersistThrottleMs;
    const nextThrottle =
      throttle !== undefined && Number.isFinite(throttle) && throttle >= 0 ? throttle : 10_000;
    const batch = deps.timerBatchSize;
    const nextTimerBatch =
      batch !== undefined && Number.isFinite(batch) && batch >= 1
        ? Math.floor(batch)
        : DEFAULT_TIMER_BATCH;
    const ttl = deps.eventBufferTtlMs;
    const nextEventBufferTtl =
      ttl !== undefined && Number.isFinite(ttl) && ttl > 0 ? ttl : undefined;
    const recovery = deps.lostStepRecoveryMs;
    const nextLostStepRecovery =
      recovery === undefined || !Number.isFinite(recovery) || recovery < 0
        ? DEFAULT_LOST_STEP_RECOVERY_MS
        : recovery || undefined;
    const resultPoll = deps.remoteResultPollMs;
    const nextResultPoll =
      resultPoll !== undefined && Number.isFinite(resultPoll) && resultPoll >= 0
        ? resultPoll
        : DEFAULT_REMOTE_RESULT_POLL_MS;
    const nextWaitPoll = validPollMs(deps.waitForRunPollMs) ?? DEFAULT_WAIT_FOR_RUN_POLL_MS;

    const nextUsesInProcessDispatch = deps.runDispatcher === undefined;
    const nextDispatcher = deps.runDispatcher ?? this.createDefaultDispatcher();
    const nextPrimaryTransport = deps.transports?.[0]?.transport ?? deps.transport;
    const nextRunQueue =
      nextUsesInProcessDispatch &&
      typeof nextPrimaryTransport?.dispatchRuns === 'function' &&
      typeof nextPrimaryTransport.onDispatchedRun === 'function'
        ? nextPrimaryTransport
        : undefined;

    const nextTrackStepStart = normalizeTrackStepStart(deps.trackStepStart);

    // Everything fallible is done. Swap the generation in place.
    this.store = nextStore;
    this.schedules.rebindStore(nextStore);
    this.pool = nextPool;
    this.primaryTransport = nextPrimaryTransport;
    this.controlPlane = nextControlPlane;
    this.admission = nextAdmission;
    this.sticky = nextSticky;
    this.repliesRouted = repliesRouted;
    this.leaseMs = deps.leaseMs ?? 30_000;
    this.maxRecoveryAttempts = deps.maxRecoveryAttempts;
    this.unregisteredWorkflowGraceMs = nextGrace;
    this.reconcileMs = nextReconcile;
    this.heartbeatPersistThrottleMs = nextThrottle;
    this.timerBatchSize = nextTimerBatch;
    this.eventBufferTtlMs = nextEventBufferTtl;
    this.remoteRedispatchMs = deps.remoteRedispatchMs || undefined;
    this.remoteRedispatchMax = Math.max(1, deps.remoteRedispatchMax ?? 10);
    this.lostStepRecoveryMs = nextLostStepRecovery;
    this.remoteResultPollMs = nextResultPoll;
    this.remoteAdvanceSilenceMs = deps.remoteAdvanceSilenceMs || undefined;
    this.waitForRunPollMs = nextWaitPoll;
    this.webhookUrl = deps.webhookUrl;
    this.traceparent = deps.traceparent;
    this.context = deps.context;
    this.rehydrate = deps.rehydrate ?? ((_carrier, fn) => fn());
    this.tenancy = deps.tenancy;
    this.compensationRetries = Math.max(1, deps.compensationRetries ?? 1);
    this.compensationTimeoutMs = Math.max(1_000, deps.compensationTimeoutMs ?? 300_000);
    this.retention = deps.retention;
    this.retentionPolicies = deps.retentionPolicies ?? [];
    this.deadLetterWorkflow =
      deps.deadLetterWorkflow !== undefined ? workflowName(deps.deadLetterWorkflow) : undefined;
    this.persistedSchedulesEnabled = deps.persistedSchedules ?? false;
    this.stalledAfterMs = Math.max(60_000, deps.stalledAfterMs ?? 900_000);
    this.trackStepStart = nextTrackStepStart;
    this.timerWakeHorizonMs = timerWakeHorizonOf(deps.timerWakeHorizonMs);
    // Turned off: the poll has the timers armed so far too.
    if (this.timerWakeHorizonMs === 0) {
      for (const timer of this.timerWakes.values()) clearTimeout(timer);
      this.timerWakes.clear();
    }
    this.bindWakeBus(deps.wakeBus);
    this.blockedPollMs = nextBlockedPollMs;
    this.usesInProcessDispatch = nextUsesInProcessDispatch;
    this.runDispatcher = nextDispatcher;
    this.runQueue = nextRunQueue;

    const stopOld = this.stopRunConsumer;
    this.stopRunConsumer = undefined;
    if (stopOld) this.trackEffect(Promise.resolve(stopOld()).catch(() => undefined));
    // The new generation of a console process is built holding its consumers back, as at boot.
    if (this.consumersStarted) this.startConsumers();
    this.consumeRuns();
  }

  /**
   * Consume this engine's namespace's run queue (see {@link Transport.onDispatchedRun}), and return
   * the function that stops it; `undefined` when the engine dispatches runs without one (no run queue
   * on the transport, or a custom `runDispatcher`). The engine calls it itself when it is built, so a
   * driving instance consumes with no setup; a second call returns the same stop. {@link drain} stops it.
   */
  consumeRuns(): (() => Promise<void>) | undefined {
    if (!this.runQueue?.onDispatchedRun || this.draining) return this.stopRunConsumer;
    this.stopRunConsumer ??= this.runQueue.onDispatchedRun((run) => this.runEnqueued(run), {
      concurrency: RUN_CONSUMER_CONCURRENCY,
      namespace: this.namespace,
    });
    return this.stopRunConsumer;
  }

  /**
   * Execute `runId` wherever this engine executes runs: through the transport's run queue when it has
   * one (see {@link runQueue}), else through the {@link RunDispatcher}. The queue is this engine's
   * namespace's, the one its instances consume (an operator, with no namespace, drives every pool's
   * runs from the transport's own queue). The caller passes the run when it has it at hand, for its
   * `priority`, or `lookup` to read it. A custom dispatcher receives the run id alone.
   */
  private dispatchRun(
    runId: string,
    reason: NonNullable<RunDispatch['reason']>,
    opts: {
      key?: string;
      run?: Pick<WorkflowRun, 'namespace' | 'priority'>;
      lookup?: boolean;
    } = {},
  ): void | Promise<void> {
    if (!this.runQueue) return this.runDispatcher.dispatch(runId);
    const enqueue = (run: Pick<WorkflowRun, 'namespace' | 'priority'> | undefined) =>
      this.enqueueRun(
        {
          runId,
          reason,
          ...(opts.key !== undefined ? { key: opts.key } : {}),
          ...(run?.priority !== undefined ? { priority: run.priority } : {}),
        },
        this.namespace,
      );
    if (opts.run || !opts.lookup) {
      enqueue(opts.run);
      return;
    }
    return this.store.getRun(runId).then(
      (run) => enqueue(run ?? undefined),
      () => enqueue(undefined),
    );
  }

  /**
   * Add `run` to the next {@link Transport.dispatchRuns} batch of `namespace` (this engine's). A batch goes out when
   * the buffer reaches {@link RUN_DISPATCH_BATCH} runs or on the next macrotask, so the starts of a
   * fan's children, which land over many store round trips, are sent together. A wake for a run
   * already in the batch replaces its start: the consumer acts on the run's state either way.
   */
  private enqueueRun(run: RunDispatch, namespace: string | undefined): void {
    const prior = this.runBuffer.get(run.runId);
    if (!prior || run.reason === 'wake') this.runBuffer.set(run.runId, { run, namespace });
    if (this.runBuffer.size >= RUN_DISPATCH_BATCH) {
      this.flushRuns();
      return;
    }
    if (this.runFlushScheduled) return;
    this.runFlushScheduled = true;
    this.trackEffect(
      new Promise<void>((resolve) => {
        setImmediate(() => {
          this.runFlushScheduled = false;
          this.flushRuns();
          resolve();
        });
      }),
    );
  }

  /**
   * Send every buffered run (see {@link enqueueRun}) now: one {@link Transport.dispatchRuns} per
   * namespace and {@link RUN_DISPATCH_BATCH} runs.
   */
  private flushRuns(): void {
    const queue = this.runQueue;
    if (!queue?.dispatchRuns || this.runBuffer.size === 0) return;
    const byNamespace = new Map<string | undefined, RunDispatch[]>();
    for (const { run, namespace } of this.runBuffer.values()) {
      const list = byNamespace.get(namespace) ?? [];
      list.push(run);
      byNamespace.set(namespace, list);
    }
    this.runBuffer.clear();
    this.trackEffect(
      (async () => {
        for (const [namespace, runs] of byNamespace) {
          for (let at = 0; at < runs.length; at += RUN_DISPATCH_BATCH) {
            const batch = runs.slice(at, at + RUN_DISPATCH_BATCH);
            try {
              await queue.dispatchRuns?.(
                batch,
                namespace !== undefined ? { namespace } : undefined,
              );
            } catch (err) {
              // A start stays `pending` for the pending-run poll. A wake is not left to the run's
              // timer (minutes away): it resumes the run here, as it would without a run queue.
              for (const run of batch) {
                if (run.reason === 'wake' && !this.draining) {
                  this.trackEffect(this.resumeImplicit(run.runId).catch(() => undefined));
                }
              }
              this.reportEnqueueFailure(err, "a pending-run poll or the runs' timers pick them up");
            }
          }
        }
      })(),
    );
  }

  /** Report a failed {@link Transport.dispatchRuns}, at most once a minute: a queue that is down fails every batch. */
  private reportEnqueueFailure(err: unknown, fallback: string): void {
    this.runEnqueueFailures += 1;
    const now = Date.now();
    if (now - this.runEnqueueWarnedAt < 60_000) return;
    this.runEnqueueWarnedAt = now;
    const failures = this.runEnqueueFailures;
    this.runEnqueueFailures = 0;
    console.warn(
      `[adonis-durable] could not enqueue runs on the run queue (${failures} failure(s) since the last report; ${fallback}): ${
        err instanceof Error ? err.message : String(err)
      }`,
    );
  }

  /**
   * Take a run dispatched through the transport's run queue (see {@link Transport.onDispatchedRun})
   * and act on its state: a `pending` run is run, a suspended (or blocked) one is leased and resumed,
   * a finished one is skipped. A run another instance already took (through its own consumer or its
   * pending-run poll) is no longer `pending`, and its lease admits one executor either way; a resume
   * that finds the lease held looks again once it is free. Resolves once the turn settled here.
   */
  async runEnqueued(dispatch: RunDispatch | string): Promise<void> {
    const runId = typeof dispatch === 'string' ? dispatch : dispatch.runId;
    // Taken from the queue while this instance shuts down: hand it back for another instance.
    const handBack = async (run: WorkflowRun | null | undefined) => {
      const queue = this.runQueue;
      if (!queue?.dispatchRuns) return;
      const namespace = this.namespace;
      try {
        await queue.dispatchRuns(
          [
            {
              runId,
              reason: run?.status === 'pending' ? 'start' : 'wake',
              ...(run?.priority !== undefined ? { priority: run.priority } : {}),
            },
          ],
          namespace !== undefined ? { namespace } : undefined,
        );
      } catch (err) {
        this.reportEnqueueFailure(
          err,
          `run ${runId} handed back while draining waits for a pending-run poll or its timer`,
        );
      }
    };
    if (this.draining) {
      await handBack(await this.store.getRun(runId).catch(() => undefined));
      return;
    }
    await this.localRuns.submit(runId, async () => {
      try {
        // Take the lease and read the run in one round trip when the store can (and no turn of the
        // run is in flight or leased here): one statement instead of a read, a lock and a re-read.
        const leasing = this.leaseAndRead(runId, undefined);
        if (leasing) {
          const nowMs = this.clock();
          const locked = await leasing;
          if (locked) {
            await this.resumeLocked(locked, nowMs, handBack);
            return;
          }
        }
        const current = await this.store.getRun(runId);
        if (!current || isTerminalRun(current.status)) return;
        if (this.draining) {
          await handBack(current);
          return;
        }
        if (leasing) {
          // Held by a lifecycle publish of the run's previous ending (a retry landing right after
          // its settle): wait for it to let go, as a turn does, then run from a read under the lease.
          if (current.lockedBy?.includes(LIFECYCLE_LEASE_MARK)) {
            const nowMs = this.clock();
            if (await this.lockRunPastLifecyclePublish(runId, nowMs)) {
              const leased = await this.store.getRun(runId);
              if (leased) {
                await this.resumeLocked(leased, nowMs, handBack);
                return;
              }
              await this.store.releaseRunLock(runId, this.instanceId).catch(() => undefined);
              return;
            }
          }
          // The lease is held elsewhere: a wake (not a start) may postdate the holder's snapshot.
          if (current.status !== 'pending') this.trackEffect(this.requestWake(runId, undefined));
          return;
        }
        await this.leaseAndResume(runId, current.status !== 'pending');
      } catch (error) {
        console.error(`[adonis-durable] could not run dispatched run ${runId}:`, error);
      }
    });
  }

  /**
   * {@link leaseAndResume} for a run this instance just leased and read in the same statement: the
   * turn re-enters that lease and starts from that read (see `claimedRuns`). A finished run, or one
   * taken while this instance drains, gives the lease back instead; so does a turn that never starts.
   */
  private async resumeLocked(
    run: WorkflowRun,
    nowMs: number,
    handBack: (run: WorkflowRun) => Promise<void>,
  ): Promise<void> {
    if (isTerminalRun(run.status) || this.draining) {
      this.turnHistory.delete(run.id);
      this.turnStarted.delete(run.id);
      await this.store.releaseRunLock(run.id, this.instanceId).catch(() => undefined);
      if (!isTerminalRun(run.status)) await handBack(run);
      return;
    }
    this.lockedForTurn.add(run.id);
    this.claimedRuns.set(run.id, run);
    try {
      await this.resumeImplicit(run.id);
    } catch (err) {
      if (err instanceof NamespaceMismatch) return;
      if (err instanceof WorkflowNotRegistered) {
        const settled = await this.settleUnregistered(run, nowMs);
        if (settled !== undefined) return;
      }
      throw err;
    } finally {
      if (this.claimedRuns.get(run.id) === run) this.claimedRuns.delete(run.id);
      this.turnHistory.delete(run.id);
      this.turnStarted.delete(run.id);
      // Still marked: the turn never started, so the lease taken above goes back.
      if (this.lockedForTurn.delete(run.id)) {
        await this.store.releaseRunLock(run.id, this.instanceId).catch(() => undefined);
      }
    }
  }

  /**
   * Wake a suspended run that has something new to see: resume it here, or, with a run queue, on
   * whichever instance of this engine's namespace takes it from the queue (the result then only says
   * it was handed over).
   */
  private async wake(runId: string): Promise<RunResult> {
    if (!this.runQueue) return this.resumeImplicit(runId);
    const run = await this.store.getRun(runId);
    if (!run) return { runId, status: 'cancelled' };
    if (isTerminalRun(run.status)) {
      return { runId, status: run.status, output: run.output, error: run.error };
    }
    this.enqueueRun(
      { runId, reason: 'wake', ...(run.priority !== undefined ? { priority: run.priority } : {}) },
      this.namespace,
    );
    return { runId, status: run.status };
  }

  /**
   * Register a **durable entity** (a virtual object): a keyed actor whose `handlers` run **serialized
   * per key** over **durable state**, exactly once. Drive it with `signalEntity` (fire) /
   * `ctx.callEntity` (call + await result) and read its state with `getEntityState`. See {@link Entities}.
   */
  registerEntity<S>(name: string, config: EntityConfig<S>): void {
    this.entities.register(name, config);
  }

  /**
   * Register colocated schedules (from a workflow class's `static schedule`) discovered during
   * `app/workflows` auto-discovery. Inert bookkeeping — this does NOT touch execution or determinism;
   * it just collects the schedules the `durable:work` worker loop later merges with `config.schedules`
   * and fires. Idempotent per `key`: the first schedule registered for a key wins and a later duplicate
   * key is ignored with a warning (so re-scanning, or a config entry overriding it, can't double-fire).
   */
  /**
   * Adopt the FULL schedule set the worker loop ticks with (config + discovered, already merged) so
   * the runtime schedule-control surface (list/pause/resume/trigger) operates on exactly what fires.
   * Called by `runTick`; idempotent.
   */
  adoptSchedules(schedules: readonly ScheduledWorkflow[]): void {
    this.#allSchedules = schedules.map(resolveSchedule);
  }

  /**
   * The runtime pause override for a schedule key: `true`/`false` when the console set one (wins
   * over the config's `paused`), `undefined` when untouched. Runtime-only — a deploy resets it.
   */
  schedulePauseOverride(key: string): boolean | undefined {
    return this.#schedulePauseOverrides.get(key);
  }

  /**
   * The schedules this engine ticks, with their live control state and fire windows — what a
   * console's Schedules tab lists. `paused` reflects the EFFECTIVE state (runtime override, else
   * config); `lastRunStatus` is the current window's run, when it exists.
   */
  async listSchedules(now: number = this.clock()): Promise<ScheduleInfo[]> {
    const out: ScheduleInfo[] = [];
    for (const s of [...this.#allSchedules, ...this.#discoveredSchedules]) {
      if (out.some((x) => x.key === s.key)) continue; // adopted set already contains discovered ones post-merge
      const window = scheduleWindow(s, now);
      const currentRun = await this.store.getRun(window.runId).catch(() => null);
      const override = this.#schedulePauseOverrides.get(s.key);
      out.push({
        key: s.key,
        workflow: s.workflow,
        cron: s.cron,
        everyMs: s.everyMs,
        timezone: s.timezone,
        overlap: s.overlap,
        namespace: s.namespace,
        paused: override ?? s.paused ?? false,
        pausedAtRuntime: override !== undefined,
        lastFireAt: window.lastFireAt,
        nextFireAt: window.nextFireAt,
        currentWindowRunId: window.runId,
        lastRunStatus: currentRun?.status,
      });
    }
    return out;
  }

  /**
   * Pause/resume a schedule at RUNTIME, fleet-wide: applied on this instance and broadcast on the
   * control plane so every ticking peer applies it too. Runtime-only state — a deploy resets it to
   * the config's `paused`; pin the config for permanence. Returns false for an unknown key.
   */
  setSchedulePaused(key: string, paused: boolean): boolean {
    const known =
      this.#allSchedules.some((s) => s.key === key) ||
      this.#discoveredSchedules.some((s) => s.key === key);
    if (!known) return false;
    this.#schedulePauseOverrides.set(key, paused);
    if (this.controlPlane) {
      const sent = this.controlPlane
        .publishControl({ kind: 'schedulePause', key, paused, from: this.instanceId })
        .catch(() => undefined)
        .finally(() => this.#controlInFlight.delete(sent));
      this.#controlInFlight.add(sent);
    }
    return true;
  }

  /**
   * Wait until the schedule pauses this instance broadcast have been handed to the control plane. A
   * short-lived process (an ace command) calls it before it exits. Resolves `false` when the engine
   * has no control plane, so a pause reached this process only.
   */
  async flushControl(): Promise<boolean> {
    await Promise.allSettled([...this.#controlInFlight]);
    return this.controlPlane !== undefined;
  }

  /**
   * Fire a schedule's CURRENT window now (console "run now"). Idempotent by the window's
   * deterministic run id — triggering a window that already fired returns the existing run instead
   * of forking a duplicate. Returns null for an unknown key.
   */
  async triggerSchedule(key: string, now: number = this.clock()): Promise<RunResult | null> {
    const s =
      this.#allSchedules.find((x) => x.key === key) ??
      this.#discoveredSchedules.find((x) => x.key === key);
    if (!s) return null;
    const window = scheduleWindow(s, now);
    return this.start(s.workflow, s.input, window.runId, { namespace: s.namespace });
  }

  registerSchedules(schedules: readonly ScheduledWorkflow[]): void {
    const seen = new Set(this.#discoveredSchedules.map((s) => s.key));
    for (const schedule of schedules) {
      if (seen.has(schedule.key)) {
        console.warn(
          `[adonis-durable] duplicate schedule key "${schedule.key}" ignored (first registration wins).`,
        );
        continue;
      }
      seen.add(schedule.key);
      this.#discoveredSchedules.push(resolveSchedule(schedule));
    }
  }

  /** Colocated schedules discovered from `static schedule`, for the worker loop to merge with config. */
  get discoveredSchedules(): readonly ScheduledWorkflow<string>[] {
    return this.#discoveredSchedules;
  }

  /** Colocated event triggers discovered from `static on`, for the provider's bridge. */
  private readonly colocatedEventTriggers: NormalizedEventTrigger[] = [];

  /** Record event triggers collected from discovered workflow classes (`static on`). */
  registerEventTriggers(triggers: readonly NormalizedEventTrigger[]): void {
    for (const trigger of triggers) this.colocatedEventTriggers.push(trigger);
  }

  /** The event triggers discovered from `static on`, for the event-source bridge to attach. */
  get discoveredEventTriggers(): readonly NormalizedEventTrigger[] {
    return this.colocatedEventTriggers;
  }

  /** Send an operation to an entity (fire-and-forget). Ordered + exactly-once per key. */
  signalEntity(name: string, key: string, op: string, arg?: unknown): Promise<void> {
    return this.entities.signal(name, key, op, arg);
  }

  /** Read an entity's current durable state (published after each op), or undefined if it has none yet. */
  /**
   * The entity lost-wake reconcile: wake (start, if need be) every entity that has ops sitting in its
   * buffer, up to `limit` of them. A workflow-side send stores the op and THEN wakes the entity, so a
   * process that dies in between leaves the op buffered while the entity sleeps; this pass is what
   * applies it. Idempotent — a wake carries a no-op nudge, and the entity reads its buffer in arrival
   * order, consuming each op once (an op with a stable id is skipped if already applied). The worker
   * tick runs it, throttled to one pass a minute. Returns how many entities were woken. A no-op on a
   * store without `listBufferedSignalTokens`.
   */
  async reconcileEntityWakes(limit = 100): Promise<number> {
    if (this.draining || !this.store.listBufferedSignalTokens) return 0;
    const tokens = await this.store.listBufferedSignalTokens('entity:', limit);
    let woken = 0;
    for (const token of tokens) {
      if (this.draining) break;
      try {
        if (await this.entities.kickRunId(token)) woken += 1;
      } catch (err) {
        console.warn(
          `[adonis-durable] entity reconcile of ${token} skipped: ${
            err instanceof Error ? err.message : String(err)
          }`,
        );
      }
    }
    return woken;
  }

  /** Throttle stamp for the tick's {@link reconcileEntityWakes} pass. */
  #lastEntityReconcileAt = Number.NEGATIVE_INFINITY;

  /** {@link reconcileEntityWakes}, at most once a minute — the worker tick's entry point. */
  async sweepEntityWakes(now: number = this.clock()): Promise<number> {
    if (now - this.#lastEntityReconcileAt < 60_000) return 0;
    this.#lastEntityReconcileAt = now;
    return this.reconcileEntityWakes();
  }

  getEntityState<S = unknown>(name: string, key: string): Promise<S | undefined> {
    return this.entities.getState<S>(name, key);
  }

  /**
   * Be notified when a run is enqueued on ANOTHER instance (via the control plane), so a worker can
   * pick it up at once — e.g. `engine.onEnqueued((runId) => engine.runOne(runId))`. Returns an
   * unsubscribe function. Only wire this on instances that should execute runs (workers).
   */
  onEnqueued(listener: (runId: string) => void): () => void {
    this.enqueuedListeners.add(listener);
    return () => this.enqueuedListeners.delete(listener);
  }

  /**
   * Be told when an idle worker loop should stop waiting: `'work'` when a run was enqueued on
   * another instance (tick now), `'activity'` when this instance started a run or a turn of one
   * settled (go back to the regular tick, which also re-reads when the next timer is due). Returns an
   * unsubscribe function. The worker loop ({@link import('./commands/worker.js').runWorkerLoop})
   * wires it.
   */
  onIdleWake(listener: (reason: IdleWakeReason) => void): () => void {
    this.idleWakeListeners.add(listener);
    return () => this.idleWakeListeners.delete(listener);
  }

  private wakeIdle(reason: IdleWakeReason): void {
    for (const fn of this.idleWakeListeners) {
      try {
        fn(reason);
      } catch {
        /* a wake listener must not break the engine */
      }
    }
  }

  /**
   * Whether a worker loop may wait longer than its tick while idle: new runs must reach this
   * instance without the pending-run poll (a run queue delivers them, or the control plane's
   * `enqueued` nudge wakes the loop), and the store must say when its next timer is due
   * ({@link StateStore.nextDueTimerAt}, plus `listSchedules` with persisted schedules).
   */
  /** Whether a {@link WakeBus} carries "there is work" to this instance (push wakeups opted in). */
  get pushWakeups(): boolean {
    return this.wakeBus !== undefined && this.wakeBus.listening !== false;
  }

  get idleBackoffSupported(): boolean {
    return (
      (this.runQueue !== undefined ||
        this.controlPlane !== undefined ||
        (this.wakeBus !== undefined && this.wakeBus.listening !== false)) &&
      typeof this.store.nextDueTimerAt === 'function' &&
      (!this.persistedSchedulesEnabled || typeof this.store.listSchedules === 'function')
    );
  }

  /**
   * The earliest time the worker tick has known work (epoch ms): this namespace's next due timer or
   * wake request ({@link StateStore.nextDueTimerAt}; `0` when one is due now) and, with persisted
   * schedules, the next schedule to fire. `undefined` when nothing is scheduled. The caller adds its
   * own in-process schedules (see `nextScheduleFireAt`).
   */
  async nextDueAt(): Promise<number | undefined> {
    const [timer, schedule] = await Promise.all([
      this.store.nextDueTimerAt?.(this.namespace),
      this.persistedSchedulesEnabled && this.store.listSchedules
        ? this.store
            .listSchedules({
              paused: false,
              ...(this.namespace !== undefined ? { namespace: this.namespace } : {}),
              limit: 1,
            })
            .then((rows) => rows[0]?.nextFireAt ?? undefined)
        : undefined,
    ]);
    if (timer === undefined) return schedule ?? undefined;
    return schedule == null ? timer : Math.min(timer, schedule);
  }

  /** Fire cooperative-cancellation listeners for `runId` (a worker bridge aborts in-flight work). */
  private notifyCancelled(runId: string): void {
    for (const fn of this.cancelListeners) {
      try {
        fn(runId);
      } catch {
        /* a cancel listener must not break the engine */
      }
    }
  }

  /**
   * The queue of one singleton key now: how many runs hold a slot, how many wait for one, the oldest
   * waiter and how long it has waited, and the limit. Throws when `workflow` is not a registered
   * singleton. One read of the key's active runs; with `scopeReads` on, only this engine's namespace.
   * Holders are the runs carrying the admission tag, which only a store with `tryAdmitSingleton`
   * writes: on a scan-fallback store every active run is reported as waiting.
   */
  async singletonQueue(workflow: WorkflowRef, key: string): Promise<SingletonQueueSnapshot> {
    const name = workflowName(workflow);
    const singleton = this.latest.get(name)?.singleton;
    if (!singleton) throw new Error(`workflow ${name} is not a registered singleton`);
    return this.singletons.snapshot(name, singleton, key);
  }

  /**
   * Register a workflow version. Register multiple versions of the same name to keep in-flight
   * runs working across a breaking change: old runs resume on the version they started on, new
   * runs start on the newest registered version.
   */
  register(
    name: string,
    version: string,
    fn: WorkflowFn,
    opts?: {
      tags?: string[] | undefined;
      singleton?: SingletonConfig | undefined;
      /** Start-time concurrency quota — see {@link ConcurrencyConfig}. */
      concurrency?: ConcurrencyConfig | undefined;
      executionTimeout?: string | number | undefined;
      validateInput?: ((input: unknown) => void | Promise<void>) | undefined;
      /** Standard Schema validated at start, before `validateInput` — see `RegisteredWorkflow.inputSchema`. */
      inputSchema?: StandardSchemaV1 | undefined;
      /** Typed/validated `searchAttributes` shape — see `RegisteredWorkflow.searchAttributesSchema`. */
      searchAttributesSchema?: SearchAttributesSchema | undefined;
      onEvent?: OnEventEntry[] | undefined;
      eventBatch?: EventBatchConfig | undefined;
      requires?: string[] | undefined;
      /**
       * Package attribution stamped on every run this registration starts (WorkflowRun.origin).
       * Omit it and the origin is DERIVED from the calling file's nearest `package.json` `name` (a
       * lib registering its own workflow is attributed to the lib) — `undefined` when that cannot be
       * resolved with confidence. An explicit value always wins. See `./origin.ts`.
       */
      origin?: string | undefined;
      /** Handler workflows a matching failure is routed to — see {@link OnErrorRoute}. */
      onError?: OnErrorRoute[] | undefined;
      /** Where a `dead` run of this workflow is handed (overrides the engine's default). */
      deadLetterWorkflow?: WorkflowRef | undefined;
      /** @internal `origin` was already resolved by the caller (class / discovery paths): don't derive. */
      [ORIGIN_RESOLVED]?: true | undefined;
    },
  ): void {
    // Derived HERE, synchronously, so the first frame above `register` is the registering caller.
    const origin =
      opts?.origin ||
      (opts?.[ORIGIN_RESOLVED] ? undefined : originOfCaller(WorkflowEngine.prototype.register));
    const registered: RegisteredWorkflow = {
      name,
      version,
      fn,
      onError: this.checkedRoutes(name, opts?.onError),
      deadLetterWorkflow:
        opts?.deadLetterWorkflow !== undefined ? workflowName(opts.deadLetterWorkflow) : undefined,
      tags: opts?.tags,
      origin,
      singleton: opts?.singleton,
      concurrency: opts?.concurrency,
      executionTimeoutMs:
        opts?.executionTimeout != null ? parseDuration(opts.executionTimeout) : undefined,
      validateInput: opts?.validateInput,
      inputSchema: opts?.inputSchema,
      searchAttributesSchema: opts?.searchAttributesSchema,
      onEvent: opts?.onEvent,
      eventBatch: opts?.eventBatch,
      requires: opts?.requires,
    };
    this.workflows.set(versionKey(name, version), registered);
    this.startKeys = undefined;
    const current = this.latest.get(name);
    if (!current || isNewerVersion(version, current.version)) this.latest.set(name, registered);
    for (const entry of opts?.onEvent ?? []) {
      const subscription = toEventSubscription(entry);
      const subscribers = this.eventTriggers.get(subscription.event) ?? new Map();
      subscribers.set(name, [...(subscribers.get(name) ?? []), subscription]);
      this.eventTriggers.set(subscription.event, subscribers);
    }
  }

  /**
   * Register a workflow whose body runs in another SDK (e.g. Python). The engine owns the run exactly
   * as for a TS workflow — it persists checkpoints, recovers, runs timers — but advances it by handing
   * the run's history to `executor` (which dispatches a {@link WorkflowTask} to the worker) and applying
   * the {@link WorkflowDecision} the worker's replay returns. The worker never touches the store.
   */
  registerRemote(
    name: string,
    version: string,
    opts: {
      group: string;
      executor: WorkflowExecutor;
      tags?: string[];
      singleton?: SingletonConfig;
      concurrency?: ConcurrencyConfig;
      executionTimeout?: string | number;
      validateInput?: (input: unknown) => void | Promise<void>;
      /** Standard Schema validated at start, before `validateInput` — see `RegisteredWorkflow.inputSchema`. */
      inputSchema?: StandardSchemaV1;
      requires?: string[];
      /** Handler workflows a matching failure is routed to — see {@link OnErrorRoute}. */
      onError?: OnErrorRoute[];
      /** Where a `dead` run of this workflow is handed (overrides the engine's default). */
      deadLetterWorkflow?: WorkflowRef;
    },
  ): void {
    const registered: RegisteredWorkflow = {
      name,
      version,
      onError: this.checkedRoutes(name, opts.onError),
      deadLetterWorkflow:
        opts.deadLetterWorkflow !== undefined ? workflowName(opts.deadLetterWorkflow) : undefined,
      // A remote workflow has no in-process body; execute() branches on `remote` before this is read.
      fn: () => {
        throw new Error(`workflow ${name} is remote — it has no in-process body`);
      },
      tags: opts.tags,
      singleton: opts.singleton,
      concurrency: opts.concurrency,
      executionTimeoutMs:
        opts.executionTimeout != null ? parseDuration(opts.executionTimeout) : undefined,
      validateInput: opts.validateInput,
      inputSchema: opts.inputSchema,
      remote: { group: opts.group, executor: opts.executor },
      requires: opts.requires,
    };
    // A dispatched turn's decision is applied by whichever replica consumes it, so every engine that
    // can dispatch a turn also consumes decisions. The handler is one stable function: a transport that
    // keeps a handler set registers it once however many remote workflows share the transport.
    opts.executor.subscribeDecisions?.(this.decisionHandler);
    if (opts.executor.decisionTimeoutMs) this.anyDecisionTimeout = true;
    this.workflows.set(versionKey(name, version), registered);
    this.startKeys = undefined;
    const current = this.latest.get(name);
    if (!current || isNewerVersion(version, current.version)) this.latest.set(name, registered);
  }

  /**
   * Register a workflow whose body runs in another SDK, routed to worker `group` — {@link
   * registerRemote} with the executor built for you over this engine's primary transport. `version`
   * defaults to `'1'`; register `name` at a version explicitly to pin starts to it
   * ({@link StartOptions.version}).
   */
  remote(
    name: string,
    opts: Omit<Parameters<WorkflowEngine['registerRemote']>[2], 'executor'> & {
      version?: string | undefined;
    },
  ): void {
    if (!this.primaryTransport) {
      throw new Error(
        `@agora/durable: engine.remote('${name}') needs a transport that carries workflow tasks.`,
      );
    }
    const { version, ...rest } = opts;
    this.registerRemote(name, version ?? '1', {
      ...rest,
      executor: new RemoteWorkflowExecutor(this.primaryTransport, opts.group),
    });
  }

  /**
   * Convention-dispatch resolution: when `name` isn't locally registered but a LIVE worker group for
   * it exists, auto-register a remote workflow routed to that group so its runs advance over the
   * broker like any `registerRemote`'d one. Always on — the queue name IS the routing, exactly as the
   * aviary engine does — so a Python/NestJS/thin-worker workflow is reached by NAME with no
   * `registerRemote` boilerplate. Returns whether `name` is registered (and routable for `namespace`)
   * afterwards. A no-op (returns `false`) when no transport is wired (nothing to route over) or no
   * matching worker group is live (then `start`/`resume` throws `is not registered`).
   *
   * TENANT-AWARE, per run: the group is the one the RUN's namespace routes to,
   * `<name>@<namespace>` (bare for an absent/`default` namespace) — the token a tenant worker
   * (`partition: <tenant>`) serves, and the same rule steps follow ({@link stepGroup}). So an operator
   * starting a tenant's run reaches the tenant's live `<name>@<tenant>` group, not the bare one, and a
   * convention workflow is re-checked for the namespace of every start.
   */
  private async ensureConventionWorkflow(name: string, namespace?: string): Promise<boolean> {
    if (!this.primaryTransport) return false;
    const current = this.latest.get(name);
    if (current && !current.convention) return true;
    const group = conventionGroup(name, namespace);
    // The transport whose keyspace reports the live group: in a mixed pool each transport scans a
    // different keyspace, and dispatching on the primary while the worker beats on another one parks
    // the turn on a queue nobody consumes.
    const transport = await this.pool.transportWithLiveGroup(group);
    if (!transport) return false;
    if (current) return true;
    this.registerRemote(name, '1', {
      group: name,
      // Per run: each run dispatches to the group of its own namespace.
      executor: new RemoteWorkflowExecutor(transport, (run) =>
        conventionGroup(run.workflow, run.namespace),
      ),
    });
    const registered = this.workflows.get(versionKey(name, '1'));
    if (registered) registered.convention = true;
    return true;
  }

  /**
   * Register a flow-control queue referenced by `ctx.step(name, input, { queue })`. Caps concurrent
   * in-flight steps and/or the admission rate; blocked calls re-suspend and retry, so the limit is
   * durable. Per engine instance (see {@link QueueConfig}). Registering the same name replaces it.
   */
  registerQueue(config: QueueConfig): void {
    this.admission.register(config);
  }

  /**
   * The silence window a durably-suspended step is judged by: {@link remoteRedispatchMs} when set
   * (its lease), else the lost-step recovery's. `undefined` when neither is on, and then no liveness
   * beats are asked for.
   */
  private get stepSilenceWindowMs(): number | undefined {
    return this.remoteRedispatchMs ?? this.lostStepRecoveryMs;
  }

  /**
   * Whether a durably-suspended step is dispatched with {@link RemoteTask.lazyPickupBeat}: when no
   * silence window judges it, or one long enough that a pickup beat sent after the grace period
   * cannot make the difference ({@link LAZY_PICKUP_MIN_WINDOW_MS}).
   */
  private get lazyPickupBeat(): boolean {
    const window = this.stepSilenceWindowMs;
    return window === undefined || window >= LAZY_PICKUP_MIN_WINDOW_MS;
  }

  /** The {@link RemoteTask.livenessBeatMs} a durably-suspended step is dispatched with, if any. */
  private get livenessBeatMs(): number | undefined {
    const window = this.stepSilenceWindowMs;
    return window === undefined ? undefined : livenessBeatInterval(window);
  }

  /**
   * The persist throttle of a pure liveness beat: a tenth of the silence window, at most
   * {@link MAX_LIVENESS_PERSIST_MS} and never less than `heartbeatPersistThrottleMs`. One write a
   * minute per running step for the 10-minute default, and the persisted `lastHeartbeatAt` is then at
   * most a minute (plus one beat) behind, far inside the window.
   */
  private get livenessPersistMs(): number {
    const window = this.stepSilenceWindowMs ?? 0;
    return Math.max(
      this.heartbeatPersistThrottleMs,
      Math.min(MAX_LIVENESS_PERSIST_MS, Math.floor(window / 10)),
    );
  }

  /**
   * The lost-step recovery as configured, for the boot line and the doctor: its window, and how a
   * silent step is judged. `mode` is `evidence` (the default: re-dispatch only with proof nobody runs
   * the step), `lease` ({@link WorkflowEngineDeps.remoteRedispatchMs}: re-dispatch on silence alone)
   * or `off`.
   */
  get lostStepRecovery(): { mode: 'evidence' | 'lease' | 'off'; windowMs?: number; max: number } {
    if (this.remoteRedispatchMs != null) {
      return { mode: 'lease', windowMs: this.remoteRedispatchMs, max: this.remoteRedispatchMax };
    }
    if (this.lostStepRecoveryMs != null) {
      return { mode: 'evidence', windowMs: this.lostStepRecoveryMs, max: this.remoteRedispatchMax };
    }
    return { mode: 'off', max: this.remoteRedispatchMax };
  }

  /** Last persisted beat per stepId (time + whether it carried progress) — the write throttle for
   *  {@link persistHeartbeat}. */
  private readonly heartbeatPersists = new Map<string, { at: number; hadProgress: boolean }>();

  /**
   * Persist a worker heartbeat on its step's checkpoint (see {@link StepCheckpoint.lastHeartbeatAt}),
   * best-effort and THROTTLED per step (≥ `heartbeatPersistThrottleMs`, default 10s, between writes) — beats may arrive every few seconds
   * from a hot batch loop, and liveness observability must not turn into a per-item UPDATE storm.
   * One exemption: a beat CARRYING progress punches through when the last persisted one had none —
   * the automatic pickup beat lands first (no payload) and must not shadow the handler's first real
   * progress for a whole window. Optional store capability: no `recordStepHeartbeat` → no-op.
   * Failures are swallowed (a lost liveness update never harms the run). The throttle map stays in
   * write order: entries whose window has passed are dropped from its front (they no longer throttle
   * anything), and past {@link THROTTLE_MAP_CAP} the oldest goes — a rare extra write, never a leak.
   * It used to be cleared wholesale past 1024 entries, which a fleet with more steps beating than that
   * (every engine pod hears every beat) hit every few seconds, turning the throttle off.
   */
  private persistHeartbeat(beat: Heartbeat): void {
    const id = beat.stepId;
    if (!this.store.recordStepHeartbeat || !id) return;
    const now = this.clock();
    const last = this.heartbeatPersists.get(id);
    const upgradesToProgress =
      beat.progress !== undefined && last !== undefined && !last.hadProgress;
    // A pure liveness beat only has to keep `lastHeartbeatAt` well inside the silence window, so it
    // is written far less often than a beat the handler sent (see livenessPersistMs).
    const throttle = beat.liveness ? this.livenessPersistMs : this.heartbeatPersistThrottleMs;
    if (last !== undefined && now - last.at < throttle && !upgradesToProgress) return;
    // Re-insert at the back so the map stays ordered by write time, then drop the expired front.
    this.heartbeatPersists.delete(id);
    this.heartbeatPersists.set(id, { at: now, hadProgress: beat.progress !== undefined });
    for (const [oldId, entry] of this.heartbeatPersists) {
      if (
        now - entry.at < this.heartbeatPersistThrottleMs &&
        this.heartbeatPersists.size <= THROTTLE_MAP_CAP
      )
        break;
      this.heartbeatPersists.delete(oldId);
    }
    // A beat without progress replacing a queued one that carried some keeps it: the store keeps the
    // stored progress on a progress-less write, so dropping the queued one here would lose it.
    const queued = this.heartbeatWrites.get(id);
    this.heartbeatWrites.set(id, {
      runId: beat.runId,
      seq: beat.seq,
      at: new Date(beat.at ?? now),
      progress: beat.progress !== undefined ? beat.progress : queued?.progress,
    });
    if (!this.heartbeatWriter) {
      this.heartbeatWriter = this.writeHeartbeats().finally(() => {
        this.heartbeatWriter = undefined;
      });
      this.trackEffect(this.heartbeatWriter);
    }
  }

  /** Beats {@link persistHeartbeat} let through and {@link writeHeartbeats} has not written yet, by
   *  stepId: a newer beat of the same step replaces the queued one, a step's result drops it. */
  private readonly heartbeatWrites = new Map<
    string,
    { runId: string; seq: number; at: Date; progress: unknown }
  >();
  private heartbeatWriter: Promise<void> | undefined;

  /**
   * Write the queued beats one at a time, oldest first, until none is left. One write in flight keeps
   * a burst of beats (every step of a wide fan sends one when a worker picks it up) from taking the
   * store's connections away from the turns and results, and a step that finishes while its beat
   * waits never has it written: nothing reads a settled step's liveness.
   */
  private async writeHeartbeats(): Promise<void> {
    const record = this.store.recordStepHeartbeat?.bind(this.store);
    for (const [id, beat] of this.heartbeatWrites) {
      this.heartbeatWrites.delete(id);
      await record?.(beat.runId, beat.seq, beat.at, beat.progress).catch(() => undefined);
    }
  }

  /**
   * Declare this process a worker: flush consumer subscriptions parked by a transport whose
   * consumption was deferred (see {@link Transport.deferConsumers}). The `durable:work` loop calls
   * this before its first tick; until then a deferred-transport process (an ace command, a REPL)
   * dispatches and reads but never claims broker jobs. Idempotent; a no-op on transports that
   * never defer (in-process transports, or a broker transport left eager).
   */
  /**
   * Build the on-demand transports ({@link WorkflowEngineDeps.onDemandTransports}) that a `pending`
   * step still names ({@link StepCheckpoint.transport}): the transports results of steps dispatched
   * before a restart come back on, built even when no run pins them again. Call it once after
   * construction (the AdonisJS provider does, at boot). Never throws: a transport that fails to build
   * is reported in `failed` and is built again when a step pins it. `supported` is false when the
   * store cannot tell ({@link StateStore.listPendingTransports} absent or failing).
   */
  async buildPendingTransports(): Promise<{
    built: string[];
    failed: Array<{ id: string; error: unknown }>;
    supported: boolean;
  }> {
    const unbuilt = this.pool.onDemandUnbuilt;
    const list = this.store.listPendingTransports;
    if (unbuilt.length === 0) return { built: [], failed: [], supported: list !== undefined };
    if (!list) return { built: [], failed: [], supported: false };
    let pending: string[];
    try {
      pending = await list.call(this.store, unbuilt);
    } catch (error) {
      console.warn(
        `[adonis-durable] could not read which transports pending steps name (${
          error instanceof Error ? error.message : String(error)
        }); a transport built on demand is built again only when a step pins it`,
      );
      return { built: [], failed: [], supported: false };
    }
    const built: string[] = [];
    const failed: Array<{ id: string; error: unknown }> = [];
    for (const id of pending) {
      try {
        await this.pool.ensure(id);
        built.push(id);
      } catch (error) {
        failed.push({ id, error });
      }
    }
    return { built, failed, supported: true };
  }

  /** The transports built on demand so far (see {@link WorkflowEngineDeps.onDemandTransports}). */
  get transportsBuiltOnDemand(): readonly string[] {
    return this.pool.onDemandBuilt;
  }

  startConsumers(): void {
    this.pool.startConsumers();
    // …and the control-plane subscription a console/REPL process held back (cancels, lifecycle
    // events from other instances): this process is a worker now.
    this.controlPlane?.startSubscriptions?.();
    // …and the push-wakeup listener, which such a process does not open either.
    this.wakeBus?.startListening?.();
    this.consumersStarted = true;
  }

  /**
   * Serve a step body by name on this engine's primary transport — the same
   * `transport.handle(name, fn)` the provider calls for every `stepsPath` handler. It makes the
   * engine a {@link import('./step-discovery.js').StepServer}, so app code can serve steps from an
   * extra directory without reaching for the (provider-private) transport:
   *
   * ```ts
   * // start/durable.ts (a preload)
   * import engine from '@adonis-agora/durable/services/main'
   * import { registerStepsFromDir } from '@adonis-agora/durable'
   * await registerStepsFromDir(engine, app.makePath('app/engine/steps'))
   * ```
   *
   * Throws when no transport is wired or the wired one can't serve handlers (no `handle`).
   */
  handle(name: string, fn: StepHandler): void {
    const server = this.primaryTransport as (Transport & { handle?: unknown }) | undefined;
    if (!server || typeof server.handle !== 'function') {
      throw new Error(
        `@agora/durable: cannot serve step "${name}": the engine has no transport that serves step handlers (no handle()).`,
      );
    }
    (server as unknown as { handle(name: string, fn: StepHandler): void }).handle(name, fn);
  }

  /** Subscribe to lifecycle events. Returns an unsubscribe function. */
  subscribe(listener: EngineListener): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  /**
   * Register a {@link StepInterceptor} — onion middleware run around the real execution of every
   * local `ctx.step` (timing, logging, tracing, error enrichment, context propagation). First
   * registered is outermost; interceptors fire only when a step executes, never on replay. Returns
   * an unsubscribe function.
   */
  use(interceptor: StepInterceptor): () => void {
    this.interceptors.push(interceptor);
    return () => {
      const i = this.interceptors.indexOf(interceptor);
      if (i >= 0) this.interceptors.splice(i, 1);
    };
  }

  /**
   * Fold the registered interceptors around a local step body (identity when there are none), then
   * run the whole thing inside the re-hydrated originating context. The carrier is read at execution
   * time from {@link context} — the SAME reader stamped on dispatched remote tasks — so a local step
   * sees the live tenant / user / trace ids ambiently (via the {@link rehydrate} bridge). Default
   * `rehydrate` is a passthrough, so this is byte-identical to a bare body call when unwired.
   */
  private interceptStep<T>(invocation: StepInvocation, body: () => Promise<T>): Promise<T> {
    const carrier = this.context?.();
    const run = (): Promise<T> => {
      if (this.interceptors.length === 0) return body();
      const chain = this.interceptors.reduceRight<() => Promise<unknown>>(
        (next, interceptor) => () => interceptor(invocation, next),
        body as () => Promise<unknown>,
      );
      return chain() as Promise<T>;
    };
    return this.rehydrate(carrier, run);
  }

  /**
   * Be notified when a run is cancelled — on ANY instance, via the transport control plane. A
   * worker bridge can use this for cooperative cancellation: abort the in-flight work for `runId`
   * instead of finishing it just to have the result discarded. Returns an unsubscribe function.
   */
  /**
   * Observe the control-plane traffic of every namespace, not only this engine's own: the process
   * mounts a console (the durable dashboard) whose live tail follows runs of every namespace. The
   * dashboard provider calls it; a control plane without namespaced channels ignores it.
   */
  observeAllNamespaces(): void {
    this.controlPlane?.observeAll?.();
  }

  onCancel(listener: (runId: string) => void): () => void {
    this.cancelListeners.add(listener);
    return () => this.cancelListeners.delete(listener);
  }

  /**
   * Be notified when a run is **dead-lettered** — moved to `dead` after exceeding
   * `maxRecoveryAttempts`, or because its workflow version is registered nowhere (see
   * `unregisteredWorkflowGraceMs`). The listener receives the dead run (status `dead`, with its error), so a
   * DLQ handler can do something other than just leaving it parked: alert, push to a real queue, or
   * start a dead-letter workflow (e.g. `engine.onDead((run) => engine.start('pipeline-dlq', run, ...))`).
   * Returns an unsubscribe function.
   */
  onDead(listener: (run: WorkflowRun) => void): () => void {
    this.deadListeners.add(listener);
    return () => this.deadListeners.delete(listener);
  }

  private notifyDead(run: WorkflowRun): void {
    for (const fn of this.deadListeners) {
      try {
        fn(run);
      } catch {
        /* a dead-letter handler must not break recovery */
      }
    }
    this.routeDeadLetter(run);
  }

  /**
   * Hand a `dead` run to its dead-letter workflow, when one is configured: the workflow's own
   * `deadLetterWorkflow`, else the engine's default. Started as `dlq:<runId>` (idempotent: a run
   * dead-lettered twice is handled once; the dashboard links the pair by that id) in the dead run's
   * namespace, with a {@link DeadLetter} input. Tracked, so a drain waits for the start; a failure
   * (e.g. the handler is not registered here) is warned, never thrown into recovery. A handler run
   * that itself goes dead is not routed again — no `dlq:dlq:…` chain.
   */
  private routeDeadLetter(run: WorkflowRun): void {
    if (run.id.startsWith('dlq:')) return;
    const registered =
      this.workflows.get(versionKey(run.workflow, run.workflowVersion)) ??
      this.latest.get(run.workflow);
    const target = registered?.deadLetterWorkflow ?? this.deadLetterWorkflow;
    if (!target) return;
    const input: DeadLetter = {
      deadRunId: run.id,
      workflow: run.workflow,
      input: run.input,
      ...(run.error ? { error: run.error } : {}),
    };
    this.trackEffect(
      this.start(target, input, `dlq:${run.id}`, {
        ...(run.namespace !== undefined ? { namespace: run.namespace } : {}),
        tenantId: run.tenantId ?? null,
        ...(run.tenantKind ? { tenantKind: run.tenantKind } : {}),
      }).catch((err: unknown) => {
        console.warn(
          `[adonis-durable] could not start dead-letter workflow ${target} for run ${run.id}: ${
            err instanceof Error ? err.message : String(err)
          }`,
        );
      }),
    );
  }

  /**
   * Emit a locally-produced lifecycle event: deliver to subscribers AND broadcast it on the control
   * plane so other instances (e.g. a dashboard pod) can live-tail this run. A `run.completed` or
   * `run.failed` also wakes the `ctx.waitForRun` waiters on the run and publishes its lifecycle
   * event (see {@link publishLifecycle}); `lifecycle: false` marks a `run.completed` that is not a
   * real completion (a continue-as-new handoff), which publishes no lifecycle event.
   */
  private emit(event: Omit<EngineEvent, 'at'>, opts?: { lifecycle?: boolean }): void {
    const full: EngineEvent = { ...event, at: new Date() };
    this.deliver(full);
    if (full.type === 'run.completed' || full.type === 'run.failed') {
      this.notifyRunWaiters(full.runId, full.workflow);
    }
    if (opts?.lifecycle !== false) this.publishLifecycle(full);
    if (!this.controlPlane) return;
    this.eventsToBroadcast.push(full);
    if (!this.broadcastingEvents) void this.broadcastEvents();
  }

  /**
   * Start every workflow subscribed to `name` that takes `payload` (see {@link acceptingSubscription}),
   * each under `runIdOf(workflow)` and with its subscription's `input` applied; only the ones in
   * `only` when given. Returns the subscribers reached, with the run each started (none when the
   * payload went into its debounce/batch accumulator) and whether that run is new, and the ones that
   * could not be started, with why.
   *
   * `remote` names subscribers known only from the fleet's announcements (see
   * {@link announcedRemoteSubscribers}): each is started by name with the payload as its input, with
   * no `where` or `input` mapping, unless it is also registered here.
   */
  private async startSubscribers(
    name: string,
    payload: unknown,
    runIdOf: (workflow: string) => string,
    only?: ReadonlySet<string>,
    remote: readonly string[] = [],
  ): Promise<{
    reached: { workflow: string; runId?: string; created?: boolean }[];
    failed: { workflow: string; error: unknown }[];
  }> {
    const reached: { workflow: string; runId?: string; created?: boolean }[] = [];
    const failed: { workflow: string; error: unknown }[] = [];
    for (const [workflow, subscriptions] of this.eventTriggers.get(name) ?? []) {
      if (only && !only.has(workflow)) continue;
      const { accepted, errors } = acceptingSubscription(subscriptions, payload);
      if (!accepted) {
        if (errors.length > 0) failed.push({ workflow, error: errors[0] });
        continue;
      }
      // A subscriber that rejects the payload (validateInput / inputSchema) must not block the
      // others or the waiters: its run never starts, and the caller decides how to report it.
      try {
        const input = accepted.input ? accepted.input(payload) : payload;
        const batch = this.latest.get(workflow)?.eventBatch;
        if (batch) {
          // Coalesce: route the event into the workflow's accumulator (one long-lived run per
          // target and key that debounces/batches and then starts the target), named by the run
          // id it would start, so a second route of the same event is dropped there.
          await this.accumulators.route(workflow, batch, input, runIdOf(workflow));
          reached.push({ workflow });
        } else {
          const runId = runIdOf(workflow);
          const existed = (await this.store.getRun(runId)) !== null;
          await this.start(workflow, input, runId);
          reached.push({ workflow, runId, created: !existed });
        }
      } catch (error) {
        failed.push({ workflow, error });
      }
    }
    const local = this.eventTriggers.get(name);
    for (const workflow of remote) {
      if (local?.has(workflow) || (only && !only.has(workflow))) continue;
      try {
        const runId = runIdOf(workflow);
        const existed = (await this.store.getRun(runId)) !== null;
        await this.start(workflow, payload, runId);
        reached.push({ workflow, runId, created: !existed });
      } catch (error) {
        failed.push({ workflow, error });
      }
    }
    return { reached, failed };
  }

  /** The workflows registered on this instance that subscribe to `event`. */
  private localSubscribers(event: string): string[] {
    return [...(this.eventTriggers.get(event)?.keys() ?? [])];
  }

  /**
   * Whether this engine's own subscribers are owed the lifecycle events of `namespace`'s runs: always
   * for an engine with no namespace (its sweep reads every namespace's runs), else only its own
   * namespace's. `undefined` asks without a namespace and is always true.
   */
  private servesNamespace(namespace: string | undefined): boolean {
    return (
      namespace === undefined ||
      this.namespace === undefined ||
      normalizeNamespace(this.namespace) === normalizeNamespace(namespace)
    );
  }

  /** The workflows registered here that subscribe to `event` and serve `namespace`'s runs. */
  private localSubscribersFor(event: string, namespace: string | undefined): string[] {
    return this.servesNamespace(namespace) ? this.localSubscribers(event) : [];
  }

  /**
   * The subscribers of `event` this engine starts by name although it has no `onEvent` for them:
   * announced only by non-Node workers (a Python `@worker.workflow(..., on_workflow_completed=...)`),
   * and reachable from here, either registered (`registerRemote`) or served by convention on a live
   * worker group of the same name. A subscriber some Node engine announces is left to that engine,
   * which applies its own `where` and `input`; one this engine cannot reach stays owed, for an
   * instance that can. Read from the snapshot {@link announcedSubscribers} keeps. With `namespace`,
   * only the subscriptions announced for that namespace's runs (see {@link announcedFor}).
   */
  private async announcedRemoteSubscribers(
    event: string,
    namespace?: string | undefined,
  ): Promise<string[]> {
    const announced = this.announcedFor(event, namespace);
    if (announced.size === 0) return [];
    const local = new Set(this.localSubscribers(event));
    const byEngine = this.announcedFor(event, namespace, { node: true });
    const startable: string[] = [];
    for (const workflow of [...announced].sort()) {
      if (local.has(workflow) || byEngine?.has(workflow) || workflow.startsWith('__')) continue;
      const registered = this.latest.get(workflow);
      if (registered && !registered.convention) {
        startable.push(workflow);
        continue;
      }
      try {
        if (await this.pool.transportWithLiveGroup(conventionGroup(workflow, this.namespace))) {
          startable.push(workflow);
        }
      } catch {
        // An unreadable fleet leaves the subscriber owed, for the next sweep.
      }
    }
    return startable;
  }

  /**
   * The subscribers of `event` this engine can deliver to for a run of `namespace`: the ones
   * registered here that serve it, and the announced ones it starts by name (see
   * {@link announcedRemoteSubscribers}).
   */
  private async deliverableSubscribers(
    event: string,
    namespace?: string | undefined,
  ): Promise<{ local: Set<string>; remote: string[]; all: Set<string> }> {
    const local = new Set(this.localSubscribersFor(event, namespace));
    const remote = await this.announcedRemoteSubscribers(event, namespace);
    return { local, remote, all: new Set([...local, ...remote]) };
  }

  /**
   * Every workflow a run of `workflow` settling as `kind` owes its lifecycle event to: the ones
   * registered here plus the ones the fleet announces (from a snapshot of the lifecycle subscription
   * registry and the worker descriptors at most 5s old), sorted.
   *
   * With `namespace` (the settled run's), only the subscribers that serve that namespace's runs: the
   * ones registered here when this engine has no namespace or has that one, the registry rows of
   * engines in that namespace or with none, and the worker descriptors serving it. What the
   * terminal status write marks the run owed to.
   */
  lifecycleSubscribers(
    workflow: string,
    kind: LifecycleKind,
    namespace?: string | undefined,
  ): string[] {
    if (workflow.startsWith('__')) return [];
    const event = lifecycleEventName(workflow, kind);
    return [
      ...new Set([
        ...this.localSubscribersFor(event, namespace),
        ...this.announcedSubscribers(event, namespace),
      ]),
    ].sort();
  }

  /**
   * Who starts whom through lifecycle events, for `workflow`: the workflows that start when it
   * settles, and the workflows whose settling starts it. Built from this engine's registry and the
   * subscriptions live workers announce (read again when the snapshot is older than 5s); a failed
   * fleet read leaves the local registry alone. What the dashboard's workflow page shows.
   *
   * With `namespace`, only the subscriptions of that namespace: the ones announced by registry runs
   * and worker descriptors serving it, and this engine's own when it is that namespace's engine (an
   * engine with no namespace is `default`'s). What a tenant is shown.
   */
  async workflowLifecycle(
    workflow: string,
    opts?: { namespace?: string | undefined },
  ): Promise<WorkflowLifecycleLinks> {
    await this.freshAnnouncedSubscriptions();
    const snapshot = this.announcedSubscriptionsSnapshot;
    const scope = opts?.namespace;
    let fleet = snapshot?.byEvent ?? new Map<string, Set<string>>();
    if (scope !== undefined) {
      fleet = new Map();
      for (const entry of snapshot?.entries ?? []) {
        if ((entry.namespace ?? DEFAULT_NAMESPACE) !== scope) continue;
        const subscribers = fleet.get(entry.event) ?? new Set<string>();
        subscribers.add(entry.workflow);
        fleet.set(entry.event, subscribers);
      }
    }
    const triggers =
      scope === undefined || (this.namespace || 'default') === scope
        ? this.eventTriggers
        : new Map<string, Map<string, EventSubscription[]>>();
    const startsOnSettle = new Map<string, LifecycleSubscriptionLink>();
    const startedBy = new Map<string, LifecycleSubscriptionLink>();
    const link = (
      into: Map<string, LifecycleSubscriptionLink>,
      other: string,
      kind: LifecycleKind,
      local: { subscriber: string; subscriptions: readonly EventSubscription[] } | undefined,
    ): void => {
      const key = `${other}\u0000${kind}`;
      const entry = into.get(key) ?? {
        workflow: other,
        kind,
        local: false,
        announced: false,
        where: false,
        input: false,
      };
      if (local) {
        entry.local = true;
        entry.where ||= local.subscriptions.some((sub) => sub.where !== undefined);
        entry.input ||= local.subscriptions.some((sub) => sub.input !== undefined);
        const batch = this.latest.get(local.subscriber)?.eventBatch;
        if (batch) entry.coalesce = { mode: batch.mode, keyed: batch.key !== undefined };
      } else {
        entry.announced = true;
      }
      into.set(key, entry);
    };
    if (!workflow.startsWith('__')) {
      for (const kind of ['completed', 'failed'] as const) {
        const event = lifecycleEventName(workflow, kind);
        for (const [subscriber, subscriptions] of triggers.get(event) ?? []) {
          link(startsOnSettle, subscriber, kind, { subscriber, subscriptions });
        }
        for (const subscriber of fleet.get(event) ?? []) {
          link(startsOnSettle, subscriber, kind, undefined);
        }
      }
    }
    for (const [event, subscribers] of triggers) {
      const source = parseLifecycleEvent(event);
      const subscriptions = subscribers.get(workflow);
      if (source && subscriptions) {
        link(startedBy, source.workflow, source.kind, { subscriber: workflow, subscriptions });
      }
    }
    for (const [event, subscribers] of fleet) {
      const source = parseLifecycleEvent(event);
      if (source && subscribers.has(workflow)) {
        link(startedBy, source.workflow, source.kind, undefined);
      }
    }
    const sorted = (links: Map<string, LifecycleSubscriptionLink>) =>
      [...links.values()].sort(
        (a, b) => a.workflow.localeCompare(b.workflow) || a.kind.localeCompare(b.kind),
      );
    return { workflow, startsOnSettle: sorted(startsOnSettle), startedBy: sorted(startedBy) };
  }

  /**
   * `patch` (a terminal status write of `run`) plus the {@link LIFECYCLE_PENDING_TAG} marker and one
   * {@link LIFECYCLE_OWED_TAG_PREFIX} tag per subscriber of that ending, and the run's span as a
   * {@link LIFECYCLE_TRACE_TAG_PREFIX} tag when a run trace provider knows it. Written in the same
   * update as the status, so a run can never be settled without a record of whom its lifecycle event
   * is owed to.
   *
   * While this instance has no successful read of the fleet's announced subscriptions (none yet, or
   * the last one failed), it cannot know who else subscribes, so the marker is the pending tag alone:
   * the run's owed set is unresolved, and the publish that next reads the fleet resolves it (see
   * {@link publishSettled}). Never waits on that read.
   */
  private withLifecycleMarker<P extends Partial<WorkflowRun>>(
    run: Pick<WorkflowRun, 'id' | 'workflow' | 'tags' | 'namespace'>,
    patch: P,
  ): P {
    const kind = lifecycleKindOf(patch.status);
    if (!kind || run.workflow.startsWith('__')) return patch;
    const subscribers = this.lifecycleSubscribers(
      run.workflow,
      kind,
      normalizeNamespace(run.namespace),
    );
    const unresolved = !this.announcedSubscriptionsSnapshot?.ok;
    if (subscribers.length === 0 && !unresolved) return patch;
    // Its live publish must resolve it, whatever the fleet read says by then (see publishLifecycle).
    if (unresolved) {
      if (this.unresolvedSettles.size >= UNRESOLVED_SETTLES_MAX) this.unresolvedSettles.clear();
      this.unresolvedSettles.add(run.id);
    }
    const tags = patch.tags ?? run.tags ?? [];
    let traceparent: string | undefined;
    try {
      traceparent = this.runTraceparent?.(run.id);
    } catch {
      traceparent = undefined;
    }
    const recordsTrace =
      traceparent !== undefined &&
      subscribers.length > 0 &&
      !tags.some((t) => t.startsWith(LIFECYCLE_TRACE_TAG_PREFIX));
    const marker = [
      LIFECYCLE_PENDING_TAG,
      ...(unresolved ? [] : subscribers.map(lifecycleOwedTag)),
      ...(recordsTrace ? [`${LIFECYCLE_TRACE_TAG_PREFIX}${traceparent}`] : []),
    ];
    if (marker.every((tag) => tags.includes(tag))) return patch;
    return { ...patch, tags: [...new Set([...tags, ...marker])] };
  }

  /** Answers the traceparent of a run's span in this process; see {@link setRunTraceparent}. */
  private runTraceparent: ((runId: string) => string | undefined) | undefined;

  /**
   * Install the function that answers the W3C `traceparent` of a run's span in this process, or
   * `undefined` to remove it. `attachDurableOtel` installs one. With it, a run some workflow
   * subscribes to records its traceparent (a {@link LIFECYCLE_TRACE_TAG_PREFIX} tag) with its first
   * suspend (see {@link withRunTrace}), or else with its terminal write, and the `run.started` of a
   * run a lifecycle event started carries its source run's as `sourceTraceparent`, so the
   * subscriber's trace links to the source's whichever process ran either.
   */
  setRunTraceparent(provider: ((runId: string) => string | undefined) | undefined): void {
    this.runTraceparent = provider;
  }

  /**
   * `patch` (a suspend write of `run`) plus the run's {@link LIFECYCLE_TRACE_TAG_PREFIX} tag, when a
   * run trace provider is installed (see {@link setRunTraceparent}), some workflow subscribes to the
   * run's ending, the provider answers for the run and the run does not carry the tag yet. The first
   * turn's suspend records the run's root span this way, so a run that settles in a process that
   * never saw its first turn still links its subscribers' traces; a workflow nobody subscribes to
   * gets no tag and no extra read or write. The tags are read again before they are written, so a
   * tag the turn added is kept.
   */
  private async withRunTrace<P extends Partial<WorkflowRun>>(
    run: Pick<WorkflowRun, 'id' | 'workflow' | 'tags' | 'namespace'>,
    patch: P,
  ): Promise<P> {
    const provider = this.runTraceparent;
    if (!provider || run.workflow.startsWith('__')) return patch;
    if ((run.tags ?? []).some((t) => t.startsWith(LIFECYCLE_TRACE_TAG_PREFIX))) return patch;
    const namespace = normalizeNamespace(run.namespace);
    if (
      this.lifecycleSubscribers(run.workflow, 'completed', namespace).length === 0 &&
      this.lifecycleSubscribers(run.workflow, 'failed', namespace).length === 0
    ) {
      return patch;
    }
    let traceparent: string | undefined;
    try {
      traceparent = provider(run.id);
    } catch {
      return patch;
    }
    if (!traceparent) return patch;
    const tags = (await this.store.getRun(run.id))?.tags ?? run.tags ?? [];
    if (tags.some((t) => t.startsWith(LIFECYCLE_TRACE_TAG_PREFIX))) return patch;
    return { ...patch, tags: [...tags, `${LIFECYCLE_TRACE_TAG_PREFIX}${traceparent}`] };
  }

  /**
   * `{ sourceTraceparent }` for the `run.started` of `run`, when a lifecycle event started it and a
   * run trace provider is installed: the source run's recorded traceparent, else this process's.
   */
  private async sourceTraceOf(
    run: Pick<WorkflowRun, 'id' | 'workflow'>,
  ): Promise<{ sourceTraceparent?: string }> {
    const provider = this.runTraceparent;
    if (!provider) return {};
    const source = lifecycleSourceOf(run);
    if (!source) return {};
    try {
      const recorded = lifecycleTraceparentOf((await this.store.getRun(source.runId))?.tags);
      const traceparent = recorded ?? provider(source.runId);
      return traceparent ? { sourceTraceparent: traceparent } : {};
    } catch {
      return {};
    }
  }

  /** How many registry rows one page of a read of the lifecycle subscription registry lists. */
  private static readonly LIFECYCLE_REGISTRY_PAGE_SIZE = 1000;

  /** How long a read of the subscriptions the fleet announces is reused. */
  private static readonly ANNOUNCED_SUBSCRIPTIONS_TTL_MS = 5_000;

  /** The last read of the fleet's announced subscriptions; see {@link announcedSubscribers}. */
  private announcedSubscriptionsSnapshot:
    | {
        at: number;
        ok: boolean;
        /** Every subscriber announced for each event, whatever namespace it serves. */
        byEvent: Map<string, Set<string>>;
        /** Every announced subscription, with the namespace it serves. */
        entries: AnnouncedSubscription[];
      }
    | undefined;
  private announcedSubscriptionsRead: Promise<void> | undefined;

  /**
   * The workflows the fleet announces as subscribers of `event`: the live rows of the lifecycle
   * subscription registry (see {@link LIFECYCLE_REGISTRY_WORKFLOW}) and the live worker descriptors'
   * `registrations[].subscribes`, from a snapshot refreshed in the background once it is older than
   * {@link ANNOUNCED_SUBSCRIPTIONS_TTL_MS}. Synchronous, so a terminal status write never waits on
   * the fleet; before the first read completes it answers with nothing.
   */
  private announcedSubscribers(event: string, namespace?: string | undefined): ReadonlySet<string> {
    const snapshot = this.announcedSubscriptionsSnapshot;
    if (!snapshot || this.clock() - snapshot.at > WorkflowEngine.ANNOUNCED_SUBSCRIPTIONS_TTL_MS) {
      void this.refreshAnnouncedSubscriptions();
    }
    return this.announcedFor(event, namespace);
  }

  /**
   * The subscribers of `event` in the current snapshot that serve `namespace`'s runs: announced for
   * that namespace, or by an engine with no namespace (see {@link LifecycleRegistryEntry}). Every
   * announced subscriber when `namespace` is undefined. `node` keeps only the ones Node engines
   * announce (registry rows and Node worker descriptors), which start their own subscribers.
   */
  private announcedFor(
    event: string,
    namespace: string | undefined,
    opts?: { node?: boolean },
  ): Set<string> {
    const snapshot = this.announcedSubscriptionsSnapshot;
    if (!snapshot?.byEvent.has(event)) return new Set();
    const scope = namespace === undefined ? undefined : normalizeNamespace(namespace);
    const out = new Set<string>();
    for (const entry of snapshot.entries) {
      if (entry.event !== event || (opts?.node && !entry.node)) continue;
      if (scope !== undefined && entry.namespace !== null && entry.namespace !== scope) continue;
      out.add(entry.workflow);
    }
    return out;
  }

  /**
   * Read the fleet's announced subscriptions into the snapshot: the registry rows whose heartbeat
   * is at most {@link LIFECYCLE_REGISTRY_TTL_MS} old (a range of the store's `created_at` index, read
   * page by page until a short page, so a large fleet is never cut off), and
   * the worker descriptors on a transport that can read them fleet-wide. Never throws: a failed read
   * of either leaves an empty snapshot marked not `ok`, which counts as the local registry only and
   * never orphans a subscriber. Concurrent callers share one read.
   */
  private refreshAnnouncedSubscriptions(): Promise<void> {
    this.announcedSubscriptionsRead ??= (async () => {
      const at = this.clock();
      const byEvent = new Map<string, Set<string>>();
      const entries: AnnouncedSubscription[] = [];
      const add = (
        event: string,
        workflow: string,
        node: boolean,
        namespace: string | null,
      ): void => {
        entries.push({ event, workflow, namespace, node });
        const subscribers = byEvent.get(event) ?? new Set<string>();
        subscribers.add(workflow);
        byEvent.set(event, subscribers);
      };
      const readRegistry = async (): Promise<WorkflowRun[]> => {
        const size = WorkflowEngine.LIFECYCLE_REGISTRY_PAGE_SIZE;
        const out: WorkflowRun[] = [];
        for (let page = 1; ; page += 1) {
          const rows = await asHeartbeat(() =>
            this.store.listRuns({
              workflow: LIFECYCLE_REGISTRY_WORKFLOW,
              createdAfter: at - LIFECYCLE_REGISTRY_TTL_MS,
              // A namespaced engine also reads `default`, where an engine with no namespace writes
              // its row: those subscribers are owed this namespace's runs too.
              ...(this.namespace !== undefined
                ? { namespaces: [...new Set([this.namespace, 'default'])] }
                : {}),
              page,
              size,
            }),
          );
          out.push(...rows);
          if (rows.length < size) return out;
        }
      };
      try {
        const [descriptors, rows] = await Promise.all([
          this.pool.introspectsFleet ? this.pool.readAllWorkerDescriptors() : [],
          readRegistry(),
        ]);
        for (const row of rows) {
          if (row.workflow !== LIFECYCLE_REGISTRY_WORKFLOW) continue;
          if (at - row.updatedAt.getTime() > LIFECYCLE_REGISTRY_TTL_MS) continue;
          const namespace = lifecycleRegistryNamespace(row.input, row.namespace);
          for (const { workflow, events } of lifecycleRegistrySubscriptions(row.input)) {
            for (const event of events) add(event, workflow, true, namespace);
          }
        }
        for (const descriptor of descriptors) {
          for (const announced of announcementsOf(descriptor)) {
            const namespace = servedNamespace(descriptor.namespace, announced.group);
            for (const event of announced.subscribes ?? []) {
              add(event, announced.name, descriptor.runtime === 'node', namespace);
            }
          }
        }
        this.announcedSubscriptionsSnapshot = { at, ok: true, byEvent, entries };
      } catch {
        this.announcedSubscriptionsSnapshot = { at, ok: false, byEvent: new Map(), entries: [] };
      }
    })().finally(() => {
      this.announcedSubscriptionsRead = undefined;
    });
    return this.announcedSubscriptionsRead;
  }

  /** Read the fleet's announced subscriptions again when the snapshot is older than the TTL. */
  private async freshAnnouncedSubscriptions(): Promise<void> {
    const snapshot = this.announcedSubscriptionsSnapshot;
    if (!snapshot || this.clock() - snapshot.at > WorkflowEngine.ANNOUNCED_SUBSCRIPTIONS_TTL_MS) {
      await this.refreshAnnouncedSubscriptions();
    }
  }

  /** When this engine last wrote its registry row; see {@link heartbeatLifecycleRegistry}. */
  private lifecycleRegistryBeatAt: number | undefined;
  /** When this engine last deleted stale registry rows; undefined before its first pass. */
  private lifecycleRegistryCleanedAt: number | undefined;

  /** How often an engine with a registry row looks for stale rows to delete. */
  private static readonly LIFECYCLE_REGISTRY_CLEANUP_MS = 60_000;

  /**
   * This engine's lifecycle registry entry: each workflow registered here that subscribes to an
   * event, with the events it subscribes to. Undefined when none does.
   */
  private lifecycleRegistryEntry(): LifecycleRegistryEntry | undefined {
    const subscribes = new Map<string, Set<string>>();
    for (const [event, subscribers] of this.eventTriggers) {
      for (const workflow of subscribers.keys()) {
        if (workflow.startsWith('__')) continue;
        const events = subscribes.get(workflow) ?? new Set<string>();
        events.add(event);
        subscribes.set(workflow, events);
      }
    }
    if (subscribes.size === 0) return undefined;
    return {
      instanceId: this.instanceId,
      runtime: 'node',
      engineNamespace: this.namespace ?? null,
      subscriptions: [...subscribes.keys()].sort().map((workflow) => ({
        workflow,
        events: [...(subscribes.get(workflow) ?? [])].sort(),
      })),
    };
  }

  /**
   * Write this engine's row of the lifecycle subscription registry (see
   * {@link LIFECYCLE_REGISTRY_WORKFLOW}), at most once per {@link LIFECYCLE_REGISTRY_HEARTBEAT_MS}:
   * an update of the existing row, or a create when it is missing (first beat, or deleted as stale
   * after a long pause). Once a minute it also deletes rows whose heartbeat stopped
   * {@link LIFECYCLE_REGISTRY_STALE_MS} ago: the ones that went stale in the last
   * {@link LIFECYCLE_REGISTRY_STALE_MS}, a bounded range of the `created_at` index, and on its first
   * pass every stale row, for the ones left while no engine ran. The row is created tagged
   * {@link LIFECYCLE_REGISTRY_TAG}, which retention keeps. A no-op for an engine without
   * subscriptions. Its store calls are marked as heartbeats for observability tools. Never throws.
   */
  async heartbeatLifecycleRegistry(): Promise<void> {
    const nowMs = this.clock();
    if (
      this.lifecycleRegistryBeatAt !== undefined &&
      nowMs - this.lifecycleRegistryBeatAt < LIFECYCLE_REGISTRY_HEARTBEAT_MS
    ) {
      return;
    }
    const entry = this.lifecycleRegistryEntry();
    if (!entry) return;
    this.lifecycleRegistryBeatAt = nowMs;
    const id = lifecycleRegistryRunId(this.instanceId);
    const at = new Date(nowMs);
    try {
      await asHeartbeat(async () => {
        const beat: Partial<WorkflowRun> = { input: entry, createdAt: at, updatedAt: at };
        if (await this.store.updateRunIf(id, ['completed'], beat)) return;
        try {
          await this.store.createRun({
            id,
            workflow: LIFECYCLE_REGISTRY_WORKFLOW,
            workflowVersion: '1',
            status: 'completed',
            input: entry,
            tags: [LIFECYCLE_REGISTRY_TAG],
            ...(this.namespace !== undefined ? { namespace: this.namespace } : {}),
            createdAt: at,
            updatedAt: at,
          });
        } catch {
          // Created by a concurrent beat under the same instance id.
          await this.store.updateRun(id, beat);
        }
      });
    } catch (error) {
      console.error('[adonis-durable] could not write the lifecycle subscription registry:', error);
    }
    const cleanedAt = this.lifecycleRegistryCleanedAt;
    if (
      cleanedAt !== undefined &&
      nowMs - cleanedAt < WorkflowEngine.LIFECYCLE_REGISTRY_CLEANUP_MS
    ) {
      return;
    }
    this.lifecycleRegistryCleanedAt = nowMs;
    const staleBefore = nowMs - LIFECYCLE_REGISTRY_STALE_MS;
    try {
      await asHeartbeat(async () => {
        const stale = await this.store.listRuns({
          workflow: LIFECYCLE_REGISTRY_WORKFLOW,
          ...(this.namespace !== undefined ? { namespace: this.namespace } : {}),
          createdBefore: staleBefore,
          ...(cleanedAt !== undefined
            ? { createdAfter: staleBefore - LIFECYCLE_REGISTRY_STALE_MS }
            : {}),
          size: 100,
        });
        for (const row of stale) {
          if (row.workflow === LIFECYCLE_REGISTRY_WORKFLOW && row.id !== id) {
            await this.store.deleteRun(row.id);
          }
        }
      });
    } catch (error) {
      console.error('[adonis-durable] could not prune the lifecycle subscription registry:', error);
    }
  }

  /**
   * The runs started by `runId` settling (see {@link publishLifecycle}), read from the run's own
   * tags, so it needs no subscriber registry. Empty for a run that has not settled or started
   * nobody. Pass the run itself when it is already loaded, to skip reading it again.
   */
  async triggeredRuns(source: string | WorkflowRun): Promise<string[]> {
    const run = typeof source === 'string' ? await this.store.getRun(source) : source;
    return run ? triggeredRunsOf(run) : [];
  }

  /** The live path of {@link publishSettled}: right after this instance settled the run. */
  private publishLifecycle(event: EngineEvent): void {
    if (event.type !== 'run.completed' && event.type !== 'run.failed') return;
    const kind = event.type === 'run.completed' ? 'completed' : 'failed';
    if (!event.workflow || event.workflow.startsWith('__')) return;
    const name = lifecycleEventName(event.workflow, kind);
    const snapshot = this.announcedSubscriptionsSnapshot;
    // Without a successful read of the fleet the terminal write left the owed set unresolved, and
    // this publish resolves it — even when a read completed since and finds nobody subscribed.
    const unresolvedWrite = this.unresolvedSettles.delete(event.runId);
    if (
      !unresolvedWrite &&
      snapshot?.ok &&
      this.localSubscribers(name).length === 0 &&
      !snapshot.byEvent.get(name)?.size
    ) {
      return;
    }
    // The turn that settled the run still holds its lease: publish once it let go. Tracked, so
    // `drain()` waits for the publish's writes too.
    const turns = [...this.inflight].filter(([, runId]) => runId === event.runId).map(([p]) => p);
    this.trackEffect(
      (async () => {
        await Promise.allSettled(turns);
        const run = await this.store.getRun(event.runId);
        if (run) await this.publishSettled(run);
      })().catch(() => undefined),
    );
  }

  /**
   * Take the run lease for this instance's turn, as `tryLockRun` at `nowMs`; when the lease is held
   * by a lifecycle publish (see {@link withLifecycleLease}), which only ever holds a settled run for
   * the length of its publish (an explicit retry can land in it), wait for that publish to let go,
   * at most `leaseMs`.
   */
  private async lockRunPastLifecyclePublish(runId: string, nowMs: number): Promise<boolean> {
    if (await this.store.tryLockRun(runId, this.instanceId, nowMs + this.leaseMs, nowMs)) {
      return true;
    }
    // Real time, not `this.clock`: a test clock may stand still.
    const giveUpAt = Date.now() + this.leaseMs;
    let delayMs = 10;
    for (;;) {
      const held = await this.store.getRun(runId);
      if (!held || Date.now() >= giveUpAt) return false;
      // Let go of between the refused take and this read (a lifecycle publish is short): take it now.
      const free = held.lockedBy === undefined || (held.lockedUntil ?? 0) <= this.clock();
      if (free) {
        const now = this.clock();
        if (await this.store.tryLockRun(runId, this.instanceId, now + this.leaseMs, now)) {
          return true;
        }
        continue;
      }
      if (!held.lockedBy?.includes(LIFECYCLE_LEASE_MARK)) return false;
      await new Promise((r) => setTimeout(r, delayMs));
      delayMs = Math.min(delayMs * 2, 250);
      const now = this.clock();
      if (await this.store.tryLockRun(runId, this.instanceId, now + this.leaseMs, now)) return true;
    }
  }

  /** The waits between attempts to take a settled run's lifecycle lease (see {@link withLifecycleLease}). */
  private static readonly LIFECYCLE_LEASE_RETRY_MS = [50, 100, 200, 400, 800];

  /**
   * Run `fn` holding the run lease of the settled run `runId` under an owner unique to this call, so
   * every read-start-write of a run's lifecycle tags (live publish, sweeps, heal, republish, on any
   * instance or twice in this one) runs one at a time. A refused lease is asked for again after each
   * of {@link LIFECYCLE_LEASE_RETRY_MS}; still refused, resolves `{ acquired: false }` without
   * running `fn`. The lease is released when `fn` settles, and expires after `leaseMs` if this
   * process dies first.
   */
  private async withLifecycleLease<T>(
    runId: string,
    fn: () => Promise<T>,
  ): Promise<{ acquired: true; value: T } | { acquired: false }> {
    const owner = `${this.instanceId}${LIFECYCLE_LEASE_MARK}${globalThis.crypto.randomUUID()}`;
    const delays = WorkflowEngine.LIFECYCLE_LEASE_RETRY_MS;
    for (let attempt = 0; ; attempt += 1) {
      const nowMs = this.clock();
      if (await this.store.tryLockRun(runId, owner, nowMs + this.leaseMs, nowMs)) break;
      const delay = delays[attempt];
      if (delay === undefined) return { acquired: false };
      await new Promise((resolve) => setTimeout(resolve, delay));
    }
    try {
      return { acquired: true, value: await fn() };
    } finally {
      await this.store.releaseRunLock(runId, owner).catch(() => undefined);
    }
  }

  /**
   * Publish a settled run's lifecycle event (`run.completed:<workflow>` / `run.failed:<workflow>`)
   * to the subscribers it owes it to that this instance can deliver to (registered here, or announced
   * and started by name; see {@link deliverableSubscribers}), and settle their part of the marker:
   * drop each one's {@link LIFECYCLE_OWED_TAG_PREFIX} tag, record each started one as a
   * `durable:triggered:<workflow>` tag (a coalescing one as `durable:coalesced:<workflow>`), and drop
   * {@link LIFECYCLE_PENDING_TAG} once no owed tag is left.
   *
   * A run marked pending with no owed tag has an unresolved owed set (see
   * {@link LIFECYCLE_PENDING_TAG}). With a successful read of the fleet's subscriptions it is resolved
   * here: every subscriber of the ending (see {@link lifecycleSubscribers}) the run's tags do not
   * record as started or failed becomes owed, and the ones nobody here delivers to keep an owed tag.
   * Without one, the subscribers registered here are started and the run stays unresolved.
   *
   * `republish` publishes to every subscriber of the ending (or only `subscriber`, which must be one),
   * owed or not: the ones this instance can deliver to are started, and the others are marked owed
   * again (with the pending tag) for the sweep of an instance that can. `heal` names subscribers of
   * the ending the run was never marked for (see {@link healLifecycleEvents}): they are owed now, and
   * the ones this instance delivers to are started.
   * `nowMs` (the sweep's clock) also drops the owed tag of a subscriber that is neither registered
   * here nor announced by a live worker once the run settled {@link LIFECYCLE_ORPHAN_MS} ago,
   * reporting it as `run.trigger_failed`.
   *
   * Runs under the run's lifecycle lease (see {@link withLifecycleLease}) and reads the run again
   * under it, so concurrent publishers never overwrite each other's tags; `busy` when the lease
   * stayed taken. Idempotent, since every subscriber run id is deterministic and a debounce/batch
   * accumulator drops an event it already holds. A subscriber whose `where` throws, whose input is
   * rejected or whose start fails, and an orphan the sweep drops, gets a
   * {@link LIFECYCLE_TRIGGER_FAILED_TAG_PREFIX} tag in the same tag write, and is not retried until a
   * republish; the write that records a subscriber reached removes its trigger-failed tag.
   * A debounce/batch subscriber routed into its accumulator gets a
   * {@link LIFECYCLE_COALESCED_TAG_PREFIX} tag in the same write instead of a triggered one; a
   * republish routes it again only when the run also carries its trigger-failed tag.
   * `run.triggered` and `run.trigger_failed` are emitted only for the subscribers whose triggered,
   * coalesced or trigger-failed tag this write added. A failure to write the marker leaves it, and
   * the sweep publishes the run again.
   */
  private async publishSettled(
    source: WorkflowRun,
    opts?: {
      republish?: boolean;
      subscriber?: string | undefined;
      heal?: readonly string[] | undefined;
      nowMs?: number;
    },
  ): Promise<{
    started: number;
    failed: { workflow: string; error: unknown }[];
    busy?: true;
  }> {
    const leased = await this.withLifecycleLease(source.id, async () => {
      const run = await this.store.getRun(source.id);
      return run
        ? this.publishSettledLeased(run, opts)
        : { started: 0, failed: [] as { workflow: string; error: unknown }[] };
    });
    return leased.acquired ? leased.value : { started: 0, failed: [], busy: true };
  }

  /** {@link publishSettled} once it holds the run's lifecycle lease and has read `run` under it. */
  private async publishSettledLeased(
    run: WorkflowRun,
    opts?: {
      republish?: boolean;
      subscriber?: string | undefined;
      heal?: readonly string[] | undefined;
      nowMs?: number;
    },
  ): Promise<{
    started: number;
    failed: { workflow: string; error: unknown }[];
  }> {
    const kind = lifecycleKindOf(run.status);
    if (!kind) return { started: 0, failed: [] };
    const name = lifecycleEventName(run.workflow, kind);
    const namespace = normalizeNamespace(run.namespace);
    const before = run.tags ?? [];
    const delivered = deliveredSubscribersOf(run);
    let owed = owedSubscribersOf(run);
    const pending = before.includes(LIFECYCLE_PENDING_TAG);
    // Subscribers this write marks owed: a resolved or healed owed set, or a republish's re-mark.
    let newlyOwed: string[] = [];
    let unresolved = false;
    if (pending && owed.length === 0 && !opts?.republish) {
      await this.freshAnnouncedSubscriptions();
      if (this.announcedSubscriptionsSnapshot?.ok) {
        owed = this.lifecycleSubscribers(run.workflow, kind, namespace).filter(
          (s) => !delivered.has(s),
        );
        newlyOwed = owed;
      } else {
        unresolved = true;
      }
    }
    if (opts?.heal?.length) {
      const healed = opts.heal.filter((s) => !owed.includes(s) && !delivered.has(s));
      owed = [...owed, ...healed];
      newlyOwed = [...newlyOwed, ...healed];
    }
    const { local, remote, all: here } = await this.deliverableSubscribers(name, namespace);
    let targets: string[];
    const refused: { workflow: string; error: unknown }[] = [];
    if (opts?.republish) {
      await this.freshAnnouncedSubscriptions();
      // Without a read of the fleet, an unresolved run stays unresolved for the next publish.
      unresolved = pending && owed.length === 0 && !this.announcedSubscriptionsSnapshot?.ok;
      const subscribers = this.lifecycleSubscribers(run.workflow, kind, namespace);
      let all = subscribers;
      if (opts.subscriber !== undefined) {
        all = subscribers.includes(opts.subscriber) ? [opts.subscriber] : [];
        if (all.length === 0) {
          refused.push({
            workflow: opts.subscriber,
            error: new Error(`subscriber ${opts.subscriber} does not subscribe to ${name}`),
          });
        }
      }
      // An accumulator that already fired would start its target again, so a subscriber the run's
      // tags record as coalesced is routed again (or owed again) only after a failed delivery.
      const settledCoalesced = new Set(
        coalescedSubscribersOf(before).filter(
          (s) => !before.includes(lifecycleTriggerFailedTag(s)),
        ),
      );
      all = all.filter((s) => !settledCoalesced.has(s));
      targets = all.filter((s) => here.has(s));
      newlyOwed = all.filter((s) => !here.has(s));
    } else if (unresolved) {
      targets = [...local].filter((s) => !delivered.has(s));
    } else {
      targets = owed.filter((s) => here.has(s));
    }

    const { reached, failed } =
      targets.length > 0
        ? await this.startSubscribers(
            name,
            lifecycleEventOf(run),
            (sub) => lifecycleRunId(run.id, kind, sub),
            new Set(targets),
            remote,
          )
        : { reached: [], failed: [] };

    const orphaned =
      opts?.nowMs !== undefined ? await this.orphanedSubscribers(run, owed, here, opts.nowMs) : [];
    const done = new Set([...targets, ...orphaned]);
    // A started subscriber is recorded by its triggered tag, one routed into its accumulator by its
    // coalesced tag.
    const deliveryTag = (r: { workflow: string; runId?: string }): string =>
      r.runId !== undefined
        ? `${LIFECYCLE_TRIGGERED_TAG_PREFIX}${r.workflow}`
        : lifecycleCoalescedTag(r.workflow);
    const deliveryTags = reached.map(deliveryTag);
    const reachedNow = new Set(reached.map((r) => r.workflow));
    const failedNow = [...failed.map((f) => f.workflow), ...orphaned];
    const kept = [
      ...before.filter(
        (t) =>
          !(
            (t.startsWith(LIFECYCLE_OWED_TAG_PREFIX) &&
              done.has(t.slice(LIFECYCLE_OWED_TAG_PREFIX.length))) ||
            (t.startsWith(LIFECYCLE_TRIGGER_FAILED_TAG_PREFIX) &&
              reachedNow.has(t.slice(LIFECYCLE_TRIGGER_FAILED_TAG_PREFIX.length)))
          ),
      ),
      ...newlyOwed.filter((s) => !done.has(s)).map(lifecycleOwedTag),
    ];
    const owedLeft = kept.some((t) => t.startsWith(LIFECYCLE_OWED_TAG_PREFIX));
    const tags = [
      ...new Set([
        ...kept.filter((t) => t !== LIFECYCLE_PENDING_TAG),
        ...(owedLeft || unresolved ? [LIFECYCLE_PENDING_TAG] : []),
        ...deliveryTags,
        ...failedNow.map(lifecycleTriggerFailedTag),
      ]),
    ];
    if (tags.length !== before.length || tags.some((t) => !before.includes(t))) {
      await this.store.updateRun(run.id, { tags });
    }
    // Only the tag changes this write made are announced, so a publisher that repeats another's
    // delivery emits nothing.
    for (const r of reached) {
      if (before.includes(deliveryTag(r))) continue;
      const { workflow, runId } = r;
      this.emit({
        type: 'run.triggered',
        runId: run.id,
        workflow: run.workflow,
        namespace: run.namespace,
        name: workflow,
        triggeredRunId: runId,
      });
    }
    const unreached = [
      ...failed,
      ...orphaned.map((workflow) => ({
        workflow,
        error: new Error(`subscriber ${workflow} is not registered on any live worker`),
      })),
    ];
    for (const { workflow, error } of unreached) {
      if (before.includes(lifecycleTriggerFailedTag(workflow))) continue;
      this.emit({
        type: 'run.trigger_failed',
        runId: run.id,
        workflow: run.workflow,
        namespace: run.namespace,
        name: workflow,
        error: { message: error instanceof Error ? error.message : String(error) },
      });
    }
    return {
      started: reached.filter((r) => r.created).length,
      failed: [...refused, ...unreached],
    };
  }

  /**
   * The subscribers `run` owes its event to that nothing can deliver it to: not in `here` (what
   * this instance delivers to), announced by no live worker, and owed since
   * {@link LIFECYCLE_ORPHAN_MS} or longer. Empty while the fleet's announcements cannot be read,
   * since then nobody is known to be gone.
   */
  private async orphanedSubscribers(
    run: WorkflowRun,
    owed: readonly string[],
    here: ReadonlySet<string>,
    nowMs: number,
  ): Promise<string[]> {
    if (nowMs - run.updatedAt.getTime() < LIFECYCLE_ORPHAN_MS) return [];
    const candidates = owed.filter((s) => !here.has(s));
    if (candidates.length === 0) return [];
    await this.freshAnnouncedSubscriptions();
    const fresh = this.announcedSubscriptionsSnapshot;
    if (!fresh?.ok) return [];
    const kind = lifecycleKindOf(run.status);
    if (!kind) return [];
    const announced = this.announcedFor(
      lifecycleEventName(run.workflow, kind),
      normalizeNamespace(run.namespace),
    );
    return candidates.filter((s) => !announced.has(s));
  }

  /** How long a settled run's marker is left to the live publish before the sweep takes it over. */
  private static readonly LIFECYCLE_SWEEP_GRACE_MS = 30_000;

  /** How many marked runs one lifecycle sweep reads at most, looking for ones it can act on. */
  private static readonly LIFECYCLE_SWEEP_SCAN_CAP = 1000;

  /**
   * Publish the lifecycle event of settled runs still marked {@link LIFECYCLE_PENDING_TAG} to the
   * subscribers this instance can deliver to that they still owe it to: a run whose settling process
   * died, or whose marker write failed, before publishing, or whose subscriber is registered only on
   * other instances. Also writes this instance's row of the lifecycle subscription registry (see
   * {@link heartbeatLifecycleRegistry}), refreshes the snapshot of the subscriptions the fleet
   * announces (registry rows and worker descriptors), drops
   * owed subscribers nothing can deliver to (see {@link orphanedSubscribers}) and wakes the
   * `ctx.waitForRun` waiters whose run already settled (see {@link sweepRunWaits}).
   *
   * Called by the worker poll loop. Reads the marked runs page by page and skips the ones it cannot
   * act on (every owed subscriber is delivered elsewhere and none is orphaned yet), so runs owed only
   * to other instances never hide the ones it can publish. Stops once it has published `limit` runs
   * or read {@link LIFECYCLE_SWEEP_SCAN_CAP} marked runs. A run settled in the last
   * {@link LIFECYCLE_SWEEP_GRACE_MS} is left to the live publish; a run another publisher holds
   * (see {@link withLifecycleLease}) is left to the next tick. Then heals the runs settled in the
   * last {@link LIFECYCLE_HEAL_WINDOW_MS} (see {@link healLifecycleEvents}). Returns how many marked
   * runs it published plus how many waiters it woke; healed runs are not counted.
   */
  async sweepLifecycleEvents(
    nowMs: number = this.clock(),
    limit = 100,
    options: { owed?: boolean } = {},
  ): Promise<number> {
    await this.heartbeatLifecycleRegistry();
    // A failed read is tried again on every tick, so unresolved runs resolve once the fleet is back.
    if (this.announcedSubscriptionsSnapshot?.ok === false)
      await this.refreshAnnouncedSubscriptions();
    else await this.freshAnnouncedSubscriptions();
    // `owed: false`: only the cheap per-tick work (registry row, subscription snapshot, run waiters).
    // The owed-run listing filters settled runs by tag, which no index can serve; the heal reads
    // recently settled runs per source workflow.
    if (options.owed === false) return this.sweepRunWaits(limit);
    const actionable = await this.lifecycleActionableRuns(nowMs, limit);
    let published = 0;
    for (const run of actionable) {
      try {
        const { busy } = await this.publishSettled(run, { nowMs });
        if (!busy) published += 1;
      } catch (error) {
        console.error(
          `[adonis-durable] lifecycle sweep: run ${run.id} failed; retrying next tick:`,
          error,
        );
      }
    }
    try {
      await this.healLifecycleEvents(nowMs);
    } catch (error) {
      console.error('[adonis-durable] lifecycle sweep: heal failed; retrying next tick:', error);
    }
    return published + (await this.sweepRunWaits(limit));
  }

  /** How many settled runs of one source workflow a heal pass reads at most. */
  private static readonly LIFECYCLE_HEAL_SCAN_CAP = 100;

  /**
   * The (run, subscriber) pairs this engine already healed, with when each entry lapses (epoch ms):
   * a subscriber whose `where` declines the event leaves no tag, so without it every sweep would
   * offer it the event again for the whole heal window.
   */
  private readonly lifecycleHealed = new Map<string, number>();

  /**
   * Deliver lifecycle events the terminal write never marked: for every source workflow some
   * subscriber in the current snapshot of the fleet's subscriptions (or registered here) listens to,
   * read its runs settled in the last {@link LIFECYCLE_HEAL_WINDOW_MS} (at most
   * {@link LIFECYCLE_HEAL_SCAN_CAP}, one listing per workflow) and publish each one to the
   * subscribers of its ending its tags record as neither owed, started, coalesced nor failed (see
   * {@link publishSettled}'s `heal`). That covers a subscriber announced just after the run
   * settled, while the settling instance's snapshot was stale. Each pair is healed at most once per
   * engine. A run whose owed set is unresolved is left to {@link sweepLifecycleEvents}. Needs a
   * successful read of the fleet's subscriptions; returns how many runs it published.
   */
  private async healLifecycleEvents(nowMs: number): Promise<number> {
    const snapshot = this.announcedSubscriptionsSnapshot;
    if (!snapshot?.ok) return 0;
    for (const [key, lapsesAt] of this.lifecycleHealed) {
      if (lapsesAt <= nowMs) this.lifecycleHealed.delete(key);
    }
    const sources = new Map<string, Set<LifecycleKind>>();
    for (const event of new Set([...snapshot.byEvent.keys(), ...this.eventTriggers.keys()])) {
      const source = parseLifecycleEvent(event);
      if (!source || source.workflow.startsWith('__')) continue;
      const kinds = sources.get(source.workflow) ?? new Set<LifecycleKind>();
      kinds.add(source.kind);
      sources.set(source.workflow, kinds);
    }
    let healed = 0;
    for (const [workflow, kinds] of sources) {
      const statuses: RunStatus[] = [
        ...(kinds.has('completed') ? (['completed'] as const) : []),
        ...(kinds.has('failed') ? (['failed', 'cancelled', 'dead'] as const) : []),
      ];
      const runs = await asHeartbeat(() =>
        this.store.listRuns({
          workflow,
          statuses,
          ...(this.namespace !== undefined ? { namespace: this.namespace } : {}),
          updatedAfter: nowMs - LIFECYCLE_HEAL_WINDOW_MS,
          size: WorkflowEngine.LIFECYCLE_HEAL_SCAN_CAP,
        }),
      );
      for (const run of runs) {
        const kind = lifecycleKindOf(run.status);
        if (run.workflow !== workflow || !kind || !kinds.has(kind)) continue;
        if (nowMs - run.updatedAt.getTime() > LIFECYCLE_HEAL_WINDOW_MS) continue;
        const owed = owedSubscribersOf(run);
        if (owed.length === 0 && run.tags?.includes(LIFECYCLE_PENDING_TAG)) continue;
        const delivered = deliveredSubscribersOf(run);
        const missing = this.lifecycleSubscribers(
          workflow,
          kind,
          normalizeNamespace(run.namespace),
        ).filter(
          (s) =>
            !owed.includes(s) &&
            !delivered.has(s) &&
            !this.lifecycleHealed.has(`${run.id}\u0000${s}`),
        );
        if (missing.length === 0) continue;
        const { busy } = await this.publishSettled(run, { heal: missing, nowMs });
        if (busy) continue;
        for (const s of missing) {
          this.lifecycleHealed.set(`${run.id}\u0000${s}`, nowMs + LIFECYCLE_HEAL_WINDOW_MS);
        }
        healed += 1;
      }
    }
    return healed;
  }

  /**
   * Up to `limit` settled runs marked {@link LIFECYCLE_PENDING_TAG}, past the sweep grace, that this
   * instance can act on: a run owing its event to a subscriber it delivers to, a run marked without
   * owed tags, or a run owing it to a subscriber nothing delivers to past
   * {@link LIFECYCLE_ORPHAN_MS}. Reads at most {@link LIFECYCLE_SWEEP_SCAN_CAP} marked runs, in
   * pages, all read before any is acted on, since publishing a run takes it out of the listing.
   */
  private async lifecycleActionableRuns(nowMs: number, limit: number): Promise<WorkflowRun[]> {
    const size = Math.max(1, Math.min(limit, 100));
    const deliverable = new Map<string, Promise<Set<string>>>();
    const deliverableTo = (event: string, namespace: string): Promise<Set<string>> => {
      const key = `${namespace}\u0000${event}`;
      let entry = deliverable.get(key);
      if (!entry) {
        entry = this.deliverableSubscribers(event, namespace).then((d) => d.all);
        deliverable.set(key, entry);
      }
      return entry;
    };
    const out: WorkflowRun[] = [];
    const seen = new Set<string>();
    let scanned = 0;
    for (let page = 1; out.length < limit && scanned < WorkflowEngine.LIFECYCLE_SWEEP_SCAN_CAP; ) {
      const runs = await asHeartbeat(() =>
        this.store.listRuns({
          tag: LIFECYCLE_PENDING_TAG,
          statuses: ['completed', 'failed', 'cancelled', 'dead'],
          ...(this.namespace !== undefined ? { namespace: this.namespace } : {}),
          updatedBefore: nowMs - WorkflowEngine.LIFECYCLE_SWEEP_GRACE_MS,
          page,
          size,
        }),
      );
      for (const run of runs) {
        if (out.length >= limit || scanned >= WorkflowEngine.LIFECYCLE_SWEEP_SCAN_CAP) break;
        scanned += 1;
        if (seen.has(run.id)) continue;
        seen.add(run.id);
        if (nowMs - run.updatedAt.getTime() < WorkflowEngine.LIFECYCLE_SWEEP_GRACE_MS) continue;
        const kind = lifecycleKindOf(run.status);
        if (!kind) continue;
        const owed = owedSubscribersOf(run);
        if (owed.length === 0) {
          out.push(run);
          continue;
        }
        const here = await deliverableTo(
          lifecycleEventName(run.workflow, kind),
          normalizeNamespace(run.namespace),
        );
        if (
          owed.some((s) => here.has(s)) ||
          (await this.orphanedSubscribers(run, owed, here, nowMs)).length > 0
        ) {
          out.push(run);
        }
      }
      if (runs.length < size) break;
      page += 1;
    }
    return out;
  }

  /**
   * Publish settled runs' lifecycle events again, whether or not they are still marked: one run
   * (`{ runId }`), or a workflow's settled runs (`{ workflow, kind, since, until, limit }`, read in
   * pages of the store's listing, filtered by when the run settled). `subscriber` restricts it to
   * one subscribing workflow, which must subscribe to the run's ending (registered here or announced
   * by a live worker for the run's namespace): otherwise the run is reported in `failed` with
   * `subscriber <name> does not subscribe to <event>` and nothing is marked. The subscribers
   * registered on this instance are started; any other (announced by a live worker) is marked owed
   * again, so the sweep of an instance that registers it starts it, and is not counted in
   * `started`. The same path as the live publish, so a subscriber whose run already exists is not
   * started again; a subscriber that debounces or batches is not routed again once the run carries
   * its coalesced tag, unless it also carries its trigger-failed tag, since an accumulator that
   * already fired would start the target again. A run another
   * publisher holds past the lease retries is reported in `failed` with subscriber `*`. A
   * subscriber registered after the runs settled (more than {@link LIFECYCLE_HEAL_WINDOW_MS} after,
   * past what the sweep heals) is backfilled this way. A workflow target's `namespace` narrows it to
   * that namespace; on an engine bound to another namespace it publishes nothing.
   */
  async republishLifecycle(target: RepublishLifecycleTarget): Promise<RepublishLifecycleResult> {
    const result: RepublishLifecycleResult = { runs: 0, started: 0, failed: [] };
    if (
      'runId' in target &&
      typeof target.runId === 'string' &&
      (await this.runHidden(target.runId))
    ) {
      return result;
    }
    // A backfill usually follows a deploy: read the fleet's subscriptions now, not from the cache.
    await this.refreshAnnouncedSubscriptions();
    const publish = async (run: WorkflowRun): Promise<void> => {
      if (!lifecycleKindOf(run.status)) return;
      result.runs += 1;
      const { started, failed, busy } = await this.publishSettled(run, {
        republish: true,
        subscriber: target.subscriber,
      });
      if (busy) {
        result.failed.push({
          runId: run.id,
          subscriber: '*',
          error: `run ${run.id} is being published elsewhere; try again`,
        });
        return;
      }
      result.started += started;
      for (const { workflow, error } of failed) {
        result.failed.push({
          runId: run.id,
          subscriber: workflow,
          error: error instanceof Error ? error.message : String(error),
        });
      }
    };
    if ('runId' in target) {
      const run = await this.store.getRun(target.runId);
      if (run) await publish(run);
      return result;
    }
    if (
      target.namespace !== undefined &&
      this.namespace !== undefined &&
      target.namespace !== this.namespace
    ) {
      return result;
    }
    const namespace = target.namespace ?? this.namespace;
    const limit = target.limit ?? 1000;
    const statuses: RunStatus[] =
      target.kind === 'completed'
        ? ['completed']
        : target.kind === 'failed'
          ? ['failed', 'cancelled', 'dead']
          : ['completed', 'failed', 'cancelled', 'dead'];
    const size = Math.min(limit, 100);
    let seen = 0;
    for (let page = 1; seen < limit; page += 1) {
      const runs = await this.store.listRuns({
        workflow: target.workflow,
        statuses,
        ...(namespace !== undefined ? { namespace } : {}),
        page,
        size,
      });
      for (const run of runs) {
        if (seen >= limit) break;
        const settledAt = run.updatedAt.getTime();
        if (target.since && settledAt < target.since.getTime()) continue;
        if (target.until && settledAt > target.until.getTime()) continue;
        seen += 1;
        await publish(run);
      }
      if (runs.length < size) break;
    }
    return result;
  }

  /**
   * Wake the `ctx.waitForRun` waiters on `runId`, which just settled, and on the earlier runs of its
   * continue-as-new chain, with the event of the run that ends the chain (none yet when `runId`
   * handed off). One waiter listing per settle. Best effort: a waiter missed here (this process dies
   * first) is woken by {@link sweepRunWaits}. Internal `__` runs have no waiters, so they are
   * skipped without a read.
   */
  private notifyRunWaiters(runId: string, workflow: string | undefined): void {
    if (workflow?.startsWith('__')) return;
    // The terminal write found no waiter on the chain: nothing to list ({@link sweepRunWaits} still
    // covers a waiter that registers after it).
    if (this.turnWaiters.get(runId)?.prefix === false) return;
    void (async () => {
      const predecessors = chainPredecessorsOf(runId);
      const targets = new Set([runId, ...predecessors]);
      // Every run of a chain shares the first one's id as a prefix.
      const prefix = runWaitChainPrefix(runId);
      const waiters = (await this.store.listSignalWaiters(prefix)).filter((w) =>
        targets.has(runWaitTargetOf(w) ?? ''),
      );
      if (waiters.length === 0) return;
      const run = await lastRunOfChain((id) => this.store.getRun(id), runId);
      if (!run || !lifecycleKindOf(run.status)) return;
      const event = lifecycleEventOf(run);
      for (const waiter of waiters) await this.wakeSignalWaiter(waiter.token, event);
    })().catch(() => undefined);
  }

  /** How many waited-on runs one {@link sweepRunWaits} reads at most. */
  private static readonly RUN_WAIT_SWEEP_SCAN_CAP = 1000;
  /** Where the next {@link sweepRunWaits} starts in the list of waited-on runs. */
  private runWaitSweepCursor = 0;

  /**
   * Wake the `ctx.waitForRun` waiters (up to `limit`) whose run, or the run ending its
   * continue-as-new chain, has already settled: the recovery for a process that died between
   * settling a run and waking its waiters. Waiters on runs still in flight are skipped, reading at
   * most {@link RUN_WAIT_SWEEP_SCAN_CAP} waited-on runs per call; the next call starts where this one
   * stopped, so waiters on long-running runs never hide the ones that can be woken. Returns how many
   * it woke.
   */
  async sweepRunWaits(limit = 100): Promise<number> {
    const waiters = await asHeartbeat(() => this.store.listSignalWaiters(RUN_WAIT_TOKEN_PREFIX));
    const byTarget = new Map<string, SignalWaiter[]>();
    for (const waiter of waiters) {
      const target = runWaitTargetOf(waiter);
      if (target === undefined) continue;
      byTarget.set(target, [...(byTarget.get(target) ?? []), waiter]);
    }
    const targets = [...byTarget.keys()].sort();
    if (targets.length === 0) return 0;
    const from = this.runWaitSweepCursor % targets.length;
    const scan = Math.min(targets.length, WorkflowEngine.RUN_WAIT_SWEEP_SCAN_CAP);
    let woken = 0;
    let read = 0;
    for (; read < scan && woken < limit; read += 1) {
      const target = targets[(from + read) % targets.length] as string;
      const run = await lastRunOfChain((id) => this.store.getRun(id), target);
      if (!run || !lifecycleKindOf(run.status)) continue;
      const event = lifecycleEventOf(run);
      for (const waiter of byTarget.get(target) ?? []) {
        if (await this.wakeSignalWaiter(waiter.token, event)) woken += 1;
      }
    }
    this.runWaitSweepCursor = read >= targets.length ? 0 : (from + read) % targets.length;
    return woken;
  }

  /** Events waiting for the control-plane publish in flight, in emit order (see {@link broadcastEvents}). */
  private readonly eventsToBroadcast: EngineEvent[] = [];
  private broadcastingEvents = false;

  /**
   * Publish the queued events in the order they were emitted. A run's own events go out one per
   * message, as every instance expects them. Step events (a wide fan emits two per step) that queued
   * up while a publish was in flight go out together in one `events` message, so a fan of 40,000
   * steps costs the control plane a few hundred messages to every instance instead of 80,000.
   */
  private async broadcastEvents(): Promise<void> {
    this.broadcastingEvents = true;
    try {
      while (this.eventsToBroadcast.length > 0 && this.controlPlane) {
        const first = this.eventsToBroadcast[0] as EngineEvent;
        let msg: ControlMessage;
        if (isStepEvent(first)) {
          let n = 1;
          while (
            n < STEP_EVENTS_PER_BROADCAST &&
            n < this.eventsToBroadcast.length &&
            isStepEvent(this.eventsToBroadcast[n] as EngineEvent)
          ) {
            n += 1;
          }
          const events = this.eventsToBroadcast.splice(0, n);
          msg =
            events.length === 1
              ? { kind: 'event', event: first, from: this.instanceId }
              : { kind: 'events', events, from: this.instanceId };
        } else {
          this.eventsToBroadcast.shift();
          msg = { kind: 'event', event: first, from: this.instanceId };
        }
        // A run's own event goes to its namespace's channel; step events carry none and stay here.
        const target = msg.kind === 'event' ? runTarget(msg.event.namespace) : undefined;
        await this.controlPlane.publishControl(msg, target).catch(() => {
          // control-plane delivery is best-effort observability; never break execution
        });
      }
    } finally {
      this.broadcastingEvents = false;
    }
  }

  /** Deliver an event to local subscribers only (no re-broadcast) — used for both locally-produced
   *  events and ones received from the control plane, so an event shows up once on every instance. */
  private deliver(event: EngineEvent): void {
    for (const listener of this.listeners) {
      try {
        listener(event);
      } catch {
        // a misbehaving subscriber must never break workflow execution
      }
    }
  }

  async start<C extends WorkflowClass>(
    workflow: C,
    input: WorkflowInputOf<C>,
    runId: string,
    opts?: StartOptions,
  ): Promise<RunResult>;
  async start<TInput>(
    workflow: string,
    input: TInput,
    runId: string,
    opts?: StartOptions,
  ): Promise<RunResult>;
  start(
    workflow: WorkflowRef,
    input: unknown,
    runId: string,
    opts?: StartOptions,
  ): Promise<RunResult> {
    // Return startCore's promise directly (no async wrapper): the extra microtask an `async`
    // delegator inserts would shift `start`'s resolution one tick later, which is observable in the
    // dispatch timing (a freshly-dispatched run reaching `running` before `start` resolves).
    return this.startCore(workflow, input, runId, opts, true);
  }

  /**
   * The shared body of {@link start}. `dispatch` gates the fire-and-forget hand-off to the run
   * dispatcher (+ the control-plane `enqueued` nudge): the public `start` always dispatches, while an
   * internal in-process handoff ({@link handoffRun}) passes `false` to persist the run and then OWN
   * its pickup with a tracked {@link runOne} — so no detached dispatcher run races it and {@link drain}
   * spans the handoff from the parent's settle until the new run has entered `inflight` and settled.
   */
  private async startCore(
    workflow: WorkflowRef,
    input: unknown,
    runId: string,
    opts: StartOptions | undefined,
    dispatch: boolean,
  ): Promise<RunResult> {
    const name = workflowName(workflow);
    // A pinned start (`opts.version`) resolves name@version and stops there: no newest, no
    // convention fallback, since neither can prove that version exists.
    const pinned = opts?.version;
    let registered =
      pinned === undefined ? this.latest.get(name) : this.workflows.get(versionKey(name, pinned));
    // Convention dispatch: an unregistered workflow whose name matches a LIVE worker group is routed
    // to it as a remote workflow — the group of the namespace this run will carry (see
    // ensureConventionWorkflow). No registration needed — the queue name is the routing; when no
    // matching group is live this is a no-op and the "not registered" throw below fires. Re-checked
    // per start for a convention registration, since the tenant can differ from one start to the next.
    // A pinned start never falls back to convention: it cannot prove the pinned version exists.
    if (pinned === undefined && (!registered || registered.convention)) {
      registered = (await this.ensureConventionWorkflow(name, opts?.namespace ?? this.namespace))
        ? this.latest.get(name)
        : undefined;
    }
    if (!registered) {
      throw new Error(
        pinned === undefined
          ? `workflow ${name} is not registered`
          : `workflow ${name}@${pinned} is not registered`,
      );
    }
    // Validate the input up front — a bad payload is rejected before any run is created. The schema
    // runs first and `validateInput` sees its OUTPUT (parsed/coerced), but the run stores the input
    // AS SENT: the body gets the parsed value by re-parsing it before every turn (`turnInput`), so a
    // value JSON can't carry (a `Date` from `z.coerce.date()`) reaches it the same way on every
    // turn, whichever store holds the row. Everything else here — singleton and concurrency keys
    // included — reads the stored input, the one value the singleton gate re-reads later.
    const parsed = registered.inputSchema
      ? await validateStandard(
          registered.inputSchema,
          input,
          `workflow "${name}" input`,
          'invalid_input',
        )
      : input;
    await registered.validateInput?.(parsed);
    // Idempotent by run id: a redelivered trigger (at-least-once queues) or a scheduler re-tick for
    // the same id is a no-op, returning the existing run's state instead of starting a duplicate.
    const existing = async (prior: WorkflowRun): Promise<RunResult> => {
      // Another tenant's run id: answer like a clash, never with that run's state.
      if (!this.runVisibleNow(prior)) throw new Error(`run ${runId} already exists`);
      // A PENDING prior still needs an executor: re-nudge the dispatcher so a redelivered trigger —
      // or a continuation persisted pre-settle (see the ContinueAsNew handoff) picked up by a custom
      // dispatcher — doesn't sit `pending` until the next poll. Idempotent: execution is leased, so
      // a duplicate dispatch is a cheap no-op at the worker.
      if (dispatch && prior.status === 'pending') {
        await this.dispatchRun(runId, 'start', {
          key: String(prior.updatedAt.getTime()),
          run: prior,
        });
      }
      return { runId, status: prior.status, output: prior.output, error: prior.error };
    };
    // A quota or a singleton can reject a start, and must not reject one for a run that already
    // exists, so those workflows look the run up first. Any other start goes straight to the insert,
    // whose duplicate-id rejection finds the existing run below.
    const admits = registered.singleton || registered.concurrency || opts?.concurrency;
    if (admits) {
      const prior = await this.store.getRun(runId);
      if (prior) return existing(prior);
    }
    // Start-time concurrency quota (per-start override, else the workflow's): reject BEFORE creating
    // anything when the key's in-flight runs already reach the limit. See {@link ConcurrencyQuota}.
    const quota = await resolveConcurrency(opts?.concurrency, registered.concurrency, input);
    if (quota) await assertConcurrency(this.store, name, quota);
    const now = new Date();
    // A singleton workflow stamps a `singleton:<key>` tag so the admission gate (in execute) can find
    // the other in-flight runs sharing the key via a tag+status query; a quota-bearing run stamps
    // `concurrency:<key>` so the quota can count its siblings the same way.
    const minted = [
      ...(registered.singleton ? [this.singletons.tag(registered.singleton, input)] : []),
      ...(quota ? [concurrencyTag(quota.key)] : []),
    ];
    // The admission marker is owned by the store's atomic claim: a fresh run can neither supply it nor
    // inherit it (`retryWithInput` copies the original run's tags).
    const tags = mergeTags(
      registered.tags,
      minted.length ? [...(opts?.tags ?? []), ...minted] : opts?.tags,
    )?.filter((t) => !SINGLETON_RESERVED_TAGS.includes(t) && t !== CHILD_DELIVERED_TAG);
    // Singleton back-pressure: reject a start that would grow the same-key backlog past
    // `limit + maxQueueDepth` (no-op when no maxQueueDepth is configured).
    if (registered.singleton) {
      await this.singletons.assertCapacity(name, registered.singleton, input);
    }
    // Delayed start: park the run on its durable wake timer instead of dispatching now (see
    // StartOptions.startAt). The timer poller path that wakes sleeps does the rest.
    const startAtMs = opts?.startAt instanceof Date ? opts.startAt.getTime() : opts?.startAt;
    // Compared against the ENGINE clock (injectable), not wall time — the same clock the timer
    // poller will use to decide the run is due.
    const delayed = startAtMs !== undefined && startAtMs > this.clock();
    const tenant = this.startTenant(opts);
    const tenantNamespace =
      tenant && opts?.namespace === undefined ? this.tenancy?.namespace?.(tenant) : undefined;
    const run: WorkflowRun = {
      id: runId,
      workflow: name,
      workflowVersion: registered.version,
      status: delayed ? 'suspended' : 'pending',
      ...(delayed ? { wakeAt: startAtMs } : {}),
      origin: opts?.origin ?? registered.origin,
      namespace: opts?.namespace ?? tenantNamespace ?? this.namespace,
      ...(tenant
        ? { tenantId: tenant.id, ...(tenant.kind ? { tenantKind: tenant.kind } : {}) }
        : {}),
      input,
      tags,
      searchAttributes: opts?.searchAttributes,
      priority: opts?.priority,
      createdAt: now,
      updatedAt: now,
    };
    try {
      await this.store.createRun(run);
    } catch (err) {
      // The run id exists: a redelivered trigger, or a start that lost the insert to a racing one
      // (two pods scheduler-ticking the same window, concurrent `signalWithStart`s for one entity id).
      // Converge on the existing run — re-read and report ITS state, exactly like the prior-run
      // branch — instead of surfacing a unique-constraint error (which would abort a scheduler tick,
      // or worse, lose the signal half of a signalWithStart). A re-read that finds nothing means the
      // throw was a real store failure: rethrow it.
      const winner = await this.store.getRun(runId);
      if (winner) return existing(winner);
      throw err;
    }
    // The run is durably enqueued; a dispatcher (in-process by default) executes it — `start` does
    // NOT run the body inline. Await the terminal/suspended state with `waitForRun(runId)` if needed.
    // An internal in-process handoff persists with `dispatch: false` and drives the pickup itself.
    // A run started here, pending or parked on its start time: an idle worker loop looks again.
    this.wakeIdle('activity');
    if (dispatch && !delayed) {
      await this.dispatchRun(runId, 'start', { key: String(run.updatedAt.getTime()), run });
      // Nudge worker instances to pick it up now instead of on their next poll (no-op without a control
      // plane; self-receipt is filtered, so it only helps OTHER pods — e.g. an API pod's enqueue). A run
      // queue already delivers it to a consuming instance.
      if (this.controlPlane && !this.runQueue) {
        void this.controlPlane
          .publishControl(
            { kind: 'enqueued', runId, from: this.instanceId },
            runTarget(run.namespace),
          )
          .catch(() => undefined);
      } else if (this.wakeBus && !this.runQueue && !this.usesInProcessDispatch) {
        // A start this instance does not run itself: tell the instances that do.
        this.trackEffect(this.wakeBus.publish(runId).catch(() => undefined));
      }
    }
    return { runId, status: run.status };
  }

  /**
   * Bridge an INTERNAL run handoff — the next execution of a `continue-as-new`, or a deferred child
   * start — into the {@link postSettle} registry so {@link drain} cannot slip through the microtask +
   * store-I/O gap between the parent settling and the new run entering `inflight`. The bare
   * `queueMicrotask(() => void this.start(...))` these replaced left exactly that window open: the
   * parent's `execute()` promise had already left `inflight` and its post-settle effects could have
   * drained before the deferred `start` even ran — so `drain()` could observe both sets empty and
   * return early, letting the continuation's/child's store writes escape onto a torn-down connection
   * (the rolled-back Lucid test transaction → "Transaction query already complete").
   *
   * The tracked promise is registered SYNCHRONOUSLY (at the parent's settle), then defers ONE microtask
   * — preserving the original reentrancy guard so a fast child can't resume a still-suspending parent —
   * before starting. With the default in-process dispatcher it then OWNS the pickup via {@link runOne}
   * (persisting with `dispatch: false` so no detached dispatcher run races it), so the promise stays in
   * `postSettle` until the run has entered `inflight` and settled here; the run is briefly in BOTH sets,
   * which is harmless because {@link drain}'s loop re-snapshots both each iteration. With a custom
   * dispatcher the run executes off-instance, so only the durable persist is guaranteed. A start that
   * throws is handed to `onStartError` (a child delivers it to its waiting parent) instead of vanishing.
   * With a run queue ({@link runQueue}) the run is persisted and enqueued like any start, so it
   * executes on whichever instance takes it.
   *
   * `limiter` bounds how many of these run at once (a fan's children wait in it as ids).
   */
  private handoffRun(
    workflow: WorkflowRef,
    input: unknown,
    runId: string,
    opts?: StartOptions,
    onStartError?: (err: unknown) => void,
    onAlreadySettled?: (settled: RunResult) => Promise<void>,
    limiter?: BoundedRunner,
  ): void {
    // The tenant is read NOW, inside the parent's turn: a bounded handoff may run later, elsewhere.
    if (opts?.tenantId === undefined) {
      const tenant = this.startTenant(opts);
      if (tenant)
        opts = {
          ...opts,
          tenantId: tenant.id,
          ...(tenant.kind ? { tenantKind: tenant.kind } : {}),
        };
    }
    const handoff = async (): Promise<void> => {
      // Defer one microtask: never reentrantly resume the parent that is still suspending/settling.
      await Promise.resolve();
      let result: RunResult | undefined;
      try {
        if (this.usesInProcessDispatch && !this.runQueue) {
          // Persist WITHOUT the fire-and-forget dispatch, then drive the pickup ourselves so this
          // promise is the SOLE executor of the run (no race with a detached dispatcher `runOne`) and
          // stays tracked until the run has entered `inflight` and settled. `runOne` no-ops (returns
          // null) on replay (the run already exists) or while draining (the run is left `pending` for
          // recovery) — the durable persist above is what matters on those paths.
          result = await this.startCore(workflow, input, runId, opts, false);
          // Guard-free pickup: the continuation/child is in-flight work `drain()` is waiting on, so it
          // runs even while draining (a `runOne` here would no-op on `this.draining`, stranding it
          // `pending` after its persist — persisted-but-not-processed). Mirrors a signal-driven resume.
          if (result.status === 'pending') await this.leaseAndResume(runId);
        } else {
          // Custom dispatcher owns execution (possibly on another pod); guarantee the persist + its
          // normal dispatch/broadcast. The in-process rolled-back-transaction hazard doesn't apply.
          result = await this.startCore(workflow, input, runId, opts, true);
        }
      } catch (err) {
        if (onStartError) onStartError(err);
        return;
      }
      // A new run is never terminal, so a terminal result is a run that already existed.
      if (
        onAlreadySettled &&
        result &&
        TERMINAL_RUN_STATUSES.includes(result.status as TerminalRunStatus)
      ) {
        await onAlreadySettled(result);
      }
    };
    this.trackEffect(limiter ? limiter.submit(runId, handoff) : handoff());
  }

  /** Read a run's current persisted state (or null if unknown). A thin pass-through to the store. */
  async getRun(runId: string): Promise<WorkflowRun | null> {
    const run = await this.store.getRun(runId);
    return run && this.runVisibleNow(run) ? run : null;
  }

  /** The tenant a new run gets: the explicit option, else the active tenant (tenancy on), else none. */
  private startTenant(opts: StartOptions | undefined): RunTenant | undefined {
    if (opts?.tenantId === null) return undefined;
    if (typeof opts?.tenantId === 'string' && opts.tenantId !== '') {
      return opts.tenantKind ? { id: opts.tenantId, kind: opts.tenantKind } : { id: opts.tenantId };
    }
    const filter = this.tenantFilterNow();
    return filter.mode === 'tenant' ? filter.tenant : undefined;
  }

  /** How the current app-facing call is scoped (`system` inside the engine's own work). */
  private tenantFilterNow(): RunTenantFilter {
    if (!this.tenancy || engineInternal.getStore() === true) return { mode: 'system' };
    return this.tenancy.filter();
  }

  /** Whether the current call may see `run` (always, with tenancy off). */
  private runVisibleNow(run: WorkflowRun): boolean {
    if (!this.tenancy) return true;
    return runVisible(this.tenantFilterNow(), run, this.tenancy.nullRows);
  }

  /** Whether `runId` exists but the current call may not see it (an app-facing guard: answer not-found). */
  private async runHidden(runId: string): Promise<boolean> {
    if (!this.tenancy) return false;
    const filter = this.tenantFilterNow();
    if (filter.mode === 'system' || filter.mode === 'all') return false;
    const run = await this.store.getRun(runId);
    return run !== null && !runVisible(filter, run, this.tenancy.nullRows);
  }

  /** `query` confined to the runs the current call may see. */
  private tenantScoped<Q extends RunFacetQuery>(query: Q): Q {
    if (!this.tenancy) return query;
    const ids = tenantScopeIds(this.tenantFilterNow(), this.tenancy.nullRows);
    if (ids === undefined) return query;
    return { ...query, tenantIds: intersectTenantIds(query.tenantIds, ids) };
  }

  /** Run `fn` as the engine's own work: app-facing tenant guards do not apply inside it. */
  private asEngine<T>(fn: () => T): T {
    return this.tenancy ? engineInternal.run(true, fn) : fn();
  }

  /**
   * List persisted runs matching `query` (newest activity first, per the store's own ordering). The
   * engine's read API for inspection surfaces (the dashboard, the `durable:runs` CLI) so they query
   * through the engine rather than reaching for its private store.
   */
  async listRuns(query: RunQuery): Promise<WorkflowRun[]> {
    const scoped = withoutBookkeepingRuns(this.tenantScoped(query));
    const runs = await this.store.listRuns(scoped);
    const hidden = scoped.excludeWorkflows;
    return hidden?.length ? runs.filter((run) => !hidden.includes(run.workflow)) : runs;
  }

  /**
   * The distinct values of ONE filter axis over the runs matching `query`, with counts — what a
   * console's pickers list. Delegates to the store when it implements the enumeration, else counts a
   * bounded scan in-process (see `scanRunValueFacets`). Part of the engine's read API; see
   * {@link listRuns}.
   */
  runValueFacets(
    axis: RunValueAxis,
    query: RunFacetQuery,
    opts?: RunValueFacetOptions,
  ): Promise<RunValueFacetRow[]> {
    const scoped = withoutBookkeepingRuns(this.tenantScoped(query));
    if (this.store.runValueFacets) {
      return this.store.runValueFacets(axis, scoped, opts);
    }
    return scanRunValueFacets(this.store, axis, scoped, opts);
  }

  /**
   * How this engine protects run data, read from what it actually runs with: the mode each broker
   * transport's sealer (pool members included) and the control plane's sealer resolved to, and
   * whether its store encodes payloads at rest. Names and modes only, never key material: what the
   * console's badges show.
   */
  protection(): AppProtection {
    const messages: MessagesProtection[] = [];
    for (const { id, transport } of this.pool.members) {
      const entry = sealerProtection(id, transport);
      if (entry) messages.push(entry);
    }
    const plane = sealerProtection('control plane', this.controlPlane);
    if (plane) messages.push(plane);
    return { messages, store: storeProtectionOf(this.store) };
  }

  /** List a run's step checkpoints (its timeline). Part of the engine's read API; see {@link listRuns}. */
  async listCheckpoints(runId: string): Promise<StepCheckpoint[]> {
    if (await this.runHidden(runId)) return [];
    return this.store.listCheckpoints(runId);
  }

  /**
   * How the runs matching `query` split across `(status, origin)`, in one aggregate when the store
   * has {@link StateStore.runFacets} (else counted over a listing). Part of the engine's read API.
   */
  runFacets(query: RunFacetQuery): Promise<RunFacetRow[]> {
    return runFacetsOf(this.store, withoutBookkeepingRuns(this.tenantScoped(query)));
  }

  /**
   * A run's detail (see `loadRunDetail`), built from the store's checkpoint aggregates when it has
   * `checkpointStats` + `queryCheckpoints` — a summarized detail then reads a few rows per wide fan
   * instead of the whole history, and carries an `etag` that `options.ifNoneMatch` can match.
   */
  async getRunDetail(runId: string, options?: RunDetailOptions): Promise<RunDetail | null> {
    if (await this.runHidden(runId)) return null;
    const source = this.detailSource();
    const withExtras = async (detail: RunDetail): Promise<RunDetail> => {
      const extras = await this.lifecycleDetail(detail.run);
      return {
        ...detail,
        ...extras,
        ...(detail.etag ? { etag: extendEtag(detail.etag, nonEmptyObject(extras)) } : {}),
      };
    };
    const ifNoneMatch = options?.ifNoneMatch;
    if (ifNoneMatch === undefined) {
      const detail = await loadRunDetail(source, runId, options);
      return detail ? withExtras(detail) : null;
    }
    // A revalidation: read the run and its validator only ('*' always matches), add what the
    // detail reads from outside the run, and answer 304 when both are unchanged. A source that
    // cannot version the detail answers it in full instead.
    const head = await loadRunDetail(source, runId, { ...options, ifNoneMatch: '*' });
    if (!head) return null;
    if (!head.notModified || !head.etag) return withExtras(head);
    const extras = await this.lifecycleDetail(head.run);
    const etag = extendEtag(head.etag, nonEmptyObject(extras));
    if (etagMatches(ifNoneMatch, etag)) {
      return { run: head.run, timeline: [], children: [], notModified: true, etag };
    }
    const { ifNoneMatch: _matched, ...fresh } = options as RunDetailOptions;
    const detail = await loadRunDetail(source, runId, fresh);
    return detail ? withExtras(detail) : null;
  }

  /**
   * What a run detail reads beyond the run row and its checkpoints: the subscribers its lifecycle
   * event goes to (of its namespace) and where it stands for each, its workflow's lifecycle links,
   * and the `ctx.waitForRun` waits on either side of it with the other run's status. A few reads per
   * detail: the run's own waiters while it is suspended, the waiters on it (one prefix read), and
   * one batched read of every linked run.
   */
  private async lifecycleDetail(
    run: WorkflowRun,
  ): Promise<
    Pick<
      RunDetail,
      | 'lifecycleSubscribers'
      | 'workflowLifecycle'
      | 'lifecycleDeliveries'
      | 'waitsFor'
      | 'awaitedBy'
      | 'triggeredBy'
    >
  > {
    const namespace = normalizeNamespace(run.namespace);
    const kind = lifecycleKindOf(run.status);
    const subscribers = kind ? this.lifecycleSubscribers(run.workflow, kind, namespace) : [];
    const links = await this.workflowLifecycle(run.workflow);
    const deliveries = kind
      ? lifecycleDeliveriesOf(run, {
          subscribers,
          live: new Set(subscribers),
          coalesced: this.coalescedSubscribers(run, kind),
        })
      : [];
    const [own, onIt] = await Promise.all([
      run.status === 'suspended' ? listSignalWaitersOfRuns(this.store, [run.id]) : [],
      this.store.listSignalWaiters(runWaitPrefix(run.id)),
    ]);
    const waitsFor: RunWaitLink[] = own.flatMap((w) => {
      const target = runWaitTargetOf(w);
      return target !== undefined ? [{ runId: target, seq: w.seq }] : [];
    });
    const awaitedBy: RunWaitLink[] = onIt
      .filter((w) => runWaitTargetOf(w) === run.id)
      .map((w) => ({ runId: w.runId, seq: w.seq }));
    const started = deliveries.flatMap((d) =>
      d.state === 'started' && d.runId !== undefined ? [d.runId] : [],
    );
    const source = lifecycleSourceOf(run);
    const linked = await getRunsByIds(this.store, [
      ...(source ? [source.runId] : []),
      ...started,
      ...waitsFor.map((l) => l.runId),
      ...awaitedBy.map((l) => l.runId),
    ]);
    const withRun = <T extends { runId?: string | undefined }>(link: T): T => {
      const other = link.runId !== undefined ? linked.get(link.runId) : undefined;
      return other ? { ...link, status: other.status, namespace: other.namespace } : link;
    };
    const sourceRun = source ? linked.get(source.runId) : undefined;
    const sourceTrace = lifecycleTraceparentOf(sourceRun?.tags)?.split('-')[1];
    return {
      ...(source
        ? {
            triggeredBy: {
              ...source,
              ...(sourceRun ? { status: sourceRun.status, namespace: sourceRun.namespace } : {}),
              ...(sourceTrace ? { traceId: sourceTrace } : {}),
            },
          }
        : {}),
      ...(subscribers.length > 0 ? { lifecycleSubscribers: subscribers } : {}),
      ...(links.startsOnSettle.length > 0 || links.startedBy.length > 0
        ? { workflowLifecycle: links }
        : {}),
      ...(deliveries.length > 0
        ? {
            lifecycleDeliveries: deliveries.map(
              (d): LifecycleDelivery => (d.state === 'started' ? withRun(d) : d),
            ),
          }
        : {}),
      ...(waitsFor.length > 0 ? { waitsFor: waitsFor.map(withRun) } : {}),
      ...(awaitedBy.length > 0 ? { awaitedBy: awaitedBy.map(withRun) } : {}),
    };
  }

  /**
   * The subscribers registered here that coalesce `run`'s lifecycle event (debounce/batch) and
   * accept it, each with the accumulator run the event went to: the subscription's `where`, `input`
   * and `key` applied to the event as `startSubscribers` does. Undefined when the key cannot be
   * computed. A subscriber whose `where` declines the event is left out.
   */
  private coalescedSubscribers(
    run: WorkflowRun,
    kind: LifecycleKind,
  ): Map<string, string | undefined> {
    const out = new Map<string, string | undefined>();
    const event = lifecycleEventName(run.workflow, kind);
    const triggers = this.eventTriggers.get(event);
    if (!triggers) return out;
    let payload: WorkflowLifecycleEvent | undefined;
    for (const [workflow, subscriptions] of triggers) {
      const batch = this.latest.get(workflow)?.eventBatch;
      if (!batch) continue;
      if (!batch.key && subscriptions.every((sub) => !sub.where)) {
        out.set(workflow, accumulatorRunId(workflow));
        continue;
      }
      try {
        payload ??= lifecycleEventOf(run);
        const { accepted } = acceptingSubscription(subscriptions, payload);
        if (!accepted) continue;
        const input = accepted.input ? accepted.input(payload) : payload;
        const key = batch.key ? batch.key(input) : undefined;
        out.set(
          workflow,
          key === undefined || typeof key === 'string'
            ? accumulatorRunId(workflow, key)
            : undefined,
        );
      } catch {
        out.set(workflow, undefined);
      }
    }
    return out;
  }

  /** One page of a summarized fan's members (see `loadFanMembers`), versioned like {@link getRunDetail}. */
  async getFanMembers(runId: string, group: string, query: FanPageQuery): Promise<FanPage | null> {
    if (await this.runHidden(runId)) return null;
    return loadFanMembers(this.detailSource(), runId, group, query);
  }

  private detailSource(): RunDetailSource {
    const store = this.store;
    return {
      getRun: (id) => this.getRun(id),
      listCheckpoints: (id) => store.listCheckpoints(id),
      getRunChildren: (id) => this.getRunChildren(id),
      ...(store.checkpointStats && store.queryCheckpoints
        ? {
            checkpointStats: store.checkpointStats.bind(store),
            queryCheckpoints: store.queryCheckpoints.bind(store),
          }
        : {}),
    };
  }

  /**
   * Hard-delete a run and its whole child subtree from the store, returning the number of runs
   * removed (0 if `runId` is unknown). Children are collected BEFORE this run's checkpoints are
   * deleted (the parent→children edge is read from them). Use for retention/cleanup; this is a
   * destructive store operation, not a cancellation — a running run should be {@link cancel}led first.
   */
  /**
   * Delete buffered child completions no parent will ever consume (see
   * `childCompletionNeedsBuffer`): those of root runs, of children whose parent already settled them
   * or is gone, or terminal for good. Earlier versions buffered every completion that found no
   * waiter, and nothing else ever removes such rows.
   *
   * Walks the buffered signals by primary key, {@link BUFFERED_SWEEP_PAGE} rows at a time and at most
   * {@link BUFFERED_SWEEP_PAGES_PER_CALL} pages per call, so a large backlog drains over a few worker
   * ticks without a long query or a big delete. Each page is decided set-based (see
   * `unneededChildSignals`): a handful of store calls per page and per open parent, none of them a
   * read by checkpoint name for an id that names its seq. A call stops once `budgetMs` of wall-clock
   * time is spent (default {@link BUFFERED_SWEEP_BUDGET_MS}), between pages or between two parents'
   * reads, and the next call resumes there. A pass that reaches the end rests
   * {@link BUFFERED_SWEEP_REST_MS} before the next. The worker loop starts it every tick without
   * waiting for it; a call made while another is running returns 0. Skipped while draining, on a
   * namespaced engine (a buffered signal carries no namespace, and a scoped read would report another
   * tenant's parent as gone), and on a store without `listBufferedSignals`/`deleteBufferedSignals`.
   * Returns how many rows it deleted.
   */
  async sweepBufferedSignals(
    now: number = this.clock(),
    budgetMs: number = BUFFERED_SWEEP_BUDGET_MS,
  ): Promise<number> {
    const { listBufferedSignals, deleteBufferedSignals } = this.store;
    if (!listBufferedSignals || !deleteBufferedSignals) return 0;
    if (this.draining || this.namespace !== undefined || this.bufferedSweepActive) return 0;
    if (
      this.bufferedSweepCursor === undefined &&
      now - this.lastBufferedSweepEndedAt < BUFFERED_SWEEP_REST_MS
    ) {
      return 0;
    }
    this.bufferedSweepActive = true;
    const deadline = Date.now() + budgetMs;
    let deleted = 0;
    try {
      for (let page = 0; page < BUFFERED_SWEEP_PAGES_PER_CALL; page += 1) {
        if (page > 0 && (Date.now() >= deadline || this.draining)) break;
        const rows = await listBufferedSignals.call(
          this.store,
          CHILD_TOKEN_PREFIX,
          this.bufferedSweepCursor,
          BUFFERED_SWEEP_PAGE,
        );
        const { doomed, decided } = await unneededChildSignals(this.store, rows, deadline);
        if (doomed.length > 0) {
          await deleteBufferedSignals.call(
            this.store,
            doomed.map((row) => row.id),
          );
          deleted += doomed.length;
        }
        if (decided < rows.length) {
          // Out of time mid-page: resume after the last row decided.
          if (decided > 0) this.bufferedSweepCursor = (rows[decided - 1] as BufferedSignalRow).id;
          break;
        }
        const last = rows.at(-1);
        if (rows.length < BUFFERED_SWEEP_PAGE || !last) {
          this.bufferedSweepCursor = undefined;
          this.lastBufferedSweepEndedAt = now;
          break;
        }
        this.bufferedSweepCursor = last.id;
      }
    } finally {
      this.bufferedSweepActive = false;
    }
    return deleted;
  }

  /**
   * Register a pager hook for STRANDED runs — the failure `docs/reliability/failure-modes.mdx` calls
   * "the stranded signature": an in-flight run untouched past `stalledAfterMs` that is either
   * suspended with NO wake timer (wake-forever) or parked on an old pending remote step whose worker
   * heartbeat has gone silent. The worker tick sweeps for these (throttled to one pass a minute) and
   * notifies each episode ONCE (re-notifies only after the run progresses and strands again). Wire
   * your alerting here exactly like {@link onDead}. Returns an unsubscribe fn.
   */
  onStalled(listener: (info: StalledRunInfo) => void): () => void {
    this.stalledListeners.add(listener);
    return () => this.stalledListeners.delete(listener);
  }

  /**
   * Detect stranded in-flight runs and notify {@link onStalled} listeners. Self-throttled to one
   * pass a minute; a no-op without listeners. Returns the runs notified THIS pass.
   */
  async sweepStalled(now: number = this.clock()): Promise<StalledRunInfo[]> {
    if (this.stalledListeners.size === 0 || this.draining) return [];
    if (now - this.#lastStalledSweepAt < 60_000) return [];
    this.#lastStalledSweepAt = now;
    const candidates = await this.store.listRuns({
      statuses: ['suspended', 'running', 'cancelling'],
      namespace: this.namespace,
      updatedBefore: now - this.stalledAfterMs,
      size: 100,
    });
    const notified: StalledRunInfo[] = [];
    for (const run of candidates) {
      // One notification per episode: skip a run we already paged about that hasn't moved since.
      if (this.#notifiedStalled.get(run.id) === run.updatedAt.getTime()) continue;
      // The stranded signature, disambiguated from healthy long work:
      //  (a) suspended with NO wake timer — nothing will ever re-drive it (reconcileMs: 0 deployments);
      //  (b) an old pending REMOTE step whose worker heartbeat is silent — dispatched and lost.
      // A long `ctx.sleep` (wakeAt in the future) and a beating long step are NOT stalled.
      let stalePending: StalledRunInfo['stalePending'] = null;
      // Only pending checkpoints can be stale: read just those where the store can filter, not the
      // run's whole history (a wide fan's thousands of settled rows, payloads included).
      const pendingCheckpoints = this.store.queryCheckpoints
        ? await this.store.queryCheckpoints(run.id, { statuses: ['pending'] })
        : await this.store.listCheckpoints(run.id);
      for (const cp of pendingCheckpoints) {
        if (cp.kind !== 'remote' || cp.status !== 'pending') continue;
        const ageMs = now - cp.enqueuedAt.getTime();
        const heartbeatAgeMs = cp.lastHeartbeatAt ? now - cp.lastHeartbeatAt.getTime() : null;
        if (ageMs < this.stalledAfterMs) continue;
        if (heartbeatAgeMs !== null && heartbeatAgeMs < this.stalledAfterMs) continue; // alive mid-flight
        if (!stalePending || ageMs > stalePending.ageMs) {
          stalePending = {
            seq: cp.seq,
            name: cp.name,
            attempts: cp.attempts,
            ageMs,
            heartbeatAgeMs,
          };
        }
      }
      const wakeForever = run.status === 'suspended' && run.wakeAt === undefined;
      if (!wakeForever && !stalePending) continue;
      const info: StalledRunInfo = {
        run,
        ageMs: now - run.updatedAt.getTime(),
        stalePending,
        wakeForever,
      };
      this.#notifiedStalled.set(run.id, run.updatedAt.getTime());
      if (this.#notifiedStalled.size > 1_000) this.#notifiedStalled.clear(); // bounded; re-pages at worst
      for (const listener of this.stalledListeners) {
        try {
          listener(info);
        } catch {
          /* a pager hook must not break the sweep */
        }
      }
      notified.push(info);
    }
    return notified;
  }

  /**
   * Register an archival hook run before a retention eviction deletes a run (it receives the run
   * and its full checkpoint timeline — e.g. write them to S3/file). Awaited in registration order;
   * a hook that THROWS skips that run's deletion, so a broken archive never loses data. Returns an
   * unsubscribe fn.
   */
  onEvict(
    listener: (run: WorkflowRun, checkpoints: StepCheckpoint[]) => void | Promise<void>,
  ): () => void {
    this.evictListeners.add(listener);
    return () => this.evictListeners.delete(listener);
  }

  /**
   * Retention sweep: hard-delete terminal runs whose last activity is older than the configured age
   * (see {@link WorkflowEngineDeps.retention}). Self-throttled to one pass per minute per instance —
   * call it every tick, it's a no-op most of the time. Returns how many runs were deleted (subtree
   * counts included). Bounded per pass (100 candidates per status); a large backlog drains across
   * passes.
   *
   * Caveat: eviction cascades DOWN (a deleted run takes its child subtree) but does not know about
   * a still-live PARENT awaiting a custom-id child — size the ages well beyond your longest-running
   * parents.
   */
  async sweepRetention(now: number = this.clock()): Promise<number> {
    if (
      (!this.retention &&
        this.retentionPolicies.length === 0 &&
        this.eventBufferTtlMs === undefined) ||
      this.draining
    ) {
      return 0;
    }
    if (now - this.#lastRetentionSweepAt < 60_000) return 0;
    this.#lastRetentionSweepAt = now;
    await this.pruneExpiredBufferedEvents(now);
    let evicted = 0;
    const passes: RunQuery[] = [];
    for (const status of TERMINAL_RUN_STATUSES) {
      const maxAgeMs = this.retention?.[status];
      if (maxAgeMs == null || maxAgeMs <= 0) continue;
      passes.push({ statuses: [status], namespace: this.namespace, updatedBefore: now - maxAgeMs });
    }
    for (const policy of this.retentionPolicies) {
      const statuses = policy.statuses.filter((s) => TERMINAL_RUN_STATUSES.includes(s));
      const byAge = policy.maxAgeMs !== undefined && policy.maxAgeMs > 0;
      const byCount = policy.maxCount !== undefined && policy.maxCount >= 0;
      if (statuses.length === 0 || (!byAge && !byCount)) continue;
      // A namespaced worker only ever prunes its own partition: a scope naming another one is not its
      // to sweep (the operator, `namespace: undefined`, sweeps every partition).
      if (
        this.namespace !== undefined &&
        policy.scope.namespace !== undefined &&
        policy.scope.namespace !== this.namespace
      ) {
        continue;
      }
      const scoped: RunQuery = {
        ...policy.scope,
        namespace: policy.scope.namespace ?? this.namespace,
        statuses,
      };
      if (byAge) passes.push({ ...scoped, updatedBefore: now - (policy.maxAgeMs as number) });
      if (byCount) {
        // Keep the `maxCount` newest (listRuns is newest-first by createdAt): the last one kept marks
        // the cutoff, and every run created strictly before it goes. A run sharing that start
        // millisecond is kept too, so a tie never deletes one of the newest `maxCount`.
        const maxCount = policy.maxCount as number;
        if (maxCount === 0) {
          passes.push(scoped);
        } else {
          const [lastKept] = await this.store.listRuns(
            withoutBookkeepingRuns({ ...scoped, page: maxCount, size: 1 }),
          );
          if (lastKept) {
            passes.push({ ...scoped, createdBefore: lastKept.createdAt.getTime() - 1 });
          }
        }
      }
    }
    for (const pass of passes) {
      const candidates = await this.store.listRuns(withoutBookkeepingRuns({ ...pass, size: 100 }));
      const archived: string[] = [];
      for (const run of candidates) {
        // A run whose lifecycle event is still owed is kept until it is published, and a registry
        // run is replaced by its engine's heartbeat instead.
        if (retentionKeeps(run.tags) || run.workflow === LIFECYCLE_REGISTRY_WORKFLOW) continue;
        try {
          if (this.evictListeners.size > 0) {
            const checkpoints = await this.store.listCheckpoints(run.id);
            for (const listener of this.evictListeners) await listener(run, checkpoints);
          }
          archived.push(run.id);
        } catch (err) {
          // An archival hook failed — keep the run; the next sweep retries.
          console.warn(
            `[adonis-durable] retention eviction of run ${run.id} skipped: ${
              err instanceof Error ? err.message : String(err)
            }`,
          );
        }
      }
      try {
        // One batched delete per pass (the store's `deleteRuns`), subtrees included.
        evicted += await this.deleteRunTrees(archived);
      } catch (err) {
        // The delete failed — keep the runs; the next sweep retries.
        console.warn(
          `[adonis-durable] retention eviction of ${archived.length} run(s) skipped: ${
            err instanceof Error ? err.message : String(err)
          }`,
        );
      }
    }
    return evicted;
  }

  /**
   * The {@link eventBufferTtlMs} prune: delete buffered events older than the TTL, a bounded batch
   * at a time, through the store's `pruneBufferedEvents`. Runs in {@link sweepRetention}'s pass.
   * Best-effort — a failure is warned and retried on the next pass.
   */
  private async pruneExpiredBufferedEvents(now: number): Promise<void> {
    const ttl = this.eventBufferTtlMs;
    if (ttl === undefined || !this.store.pruneBufferedEvents) return;
    try {
      for (let pass = 0; pass < 10; pass += 1) {
        const deleted = await this.store.pruneBufferedEvents(now - ttl, 500);
        if (deleted < 500) break;
      }
    } catch (err) {
      console.warn(
        `[adonis-durable] buffered-event prune skipped: ${
          err instanceof Error ? err.message : String(err)
        }`,
      );
    }
  }

  /**
   * Delete the runs `rootIds` and their child subtrees: the ids are collected children-first (the
   * edge is read from the parent's checkpoints, so before anything is deleted), deleted in one
   * {@link deleteRunIds} batch, then each one's token-keyed buffered signals are swept like
   * {@link deleteRun} does. Returns how many runs were deleted.
   */
  private async deleteRunTrees(rootIds: string[]): Promise<number> {
    const ids: string[] = [];
    const seen = new Set<string>();
    const visit = async (id: string): Promise<void> => {
      if (seen.has(id)) return;
      seen.add(id);
      if (!(await this.store.getRun(id))) return;
      for (const child of await this.getRunChildren(id)) await visit(child);
      ids.push(id);
    };
    for (const id of rootIds) await visit(id);
    await this.deleteRunIds(ids);
    for (const id of ids) await this.sweepRunBufferedSignals(id);
    return ids.length;
  }

  /** Bulk-delete through the store's `deleteRuns`, or one `deleteRun` per id when it has none. */
  private async deleteRunIds(ids: string[]): Promise<void> {
    if (ids.length === 0) return;
    if (this.store.deleteRuns) {
      await this.store.deleteRuns(ids);
      return;
    }
    for (const id of ids) await this.store.deleteRun(id);
  }

  async deleteRun(runId: string): Promise<number> {
    const run = await this.store.getRun(runId);
    if (!run || !this.runVisibleNow(run)) return 0;
    // Collect children BEFORE deleting this run's checkpoints (getRunChildren reads them).
    let deleted = 0;
    for (const childId of await this.getRunChildren(runId)) {
      deleted += await this.deleteRun(childId);
    }
    await this.store.deleteRun(runId);
    await this.sweepRunBufferedSignals(runId);
    return deleted + 1;
  }

  /**
   * Sweep a deleted run's token-keyed buffered signals — they are not run-scoped rows, so the store's
   * deleteRun can't cascade them. Without this every fire-and-forget child that was never joined leaks
   * its buffered `child:<id>` completion FOREVER (one row per spawn).
   */
  private async sweepRunBufferedSignals(runId: string): Promise<void> {
    for (const token of [`child:${runId}`]) {
      for (;;) {
        const buffered = await this.store.takeBufferedSignal(token).catch(() => null);
        if (!buffered) break;
      }
    }
  }

  /**
   * Hard-delete EVERY run matching `scope` — plus, by default, each one's whole child subtree — in
   * bounded batches: the "forget this tenant" / "drop this feature's history" operation. Where
   * {@link deleteRun} removes one tree you know the id of, this drains everything a scope selects
   * (`{ namespace: 'acme' }`, `{ tag: 'tenant:acme' }`, `{ workflows: [...] }`, attribute predicates…)
   * through the store API.
   *
   *  - **Live runs** in the scope are {@link cancel cancelled} first (plain cancel, no saga undo),
   *    which tells any worker holding one to stop, then deleted. `cancelLive: false` leaves live runs
   *    (and live descendants of finished ones) alone and deletes terminal history only.
   *  - **Children** go with their root even when they don't match the scope themselves (children
   *    inherit `namespace`, not `tags`); `children: false` deletes exactly the matching runs.
   *  - Each deletion sweeps the run's token-keyed buffered signals like {@link deleteRun}, and the
   *    {@link onEvict} archival hooks are NOT called (this is an explicit purge, not retention).
   *
   * An EMPTY scope is rejected — it would delete every run. Returns how many runs were deleted.
   */
  async purgeRuns(
    scope: RunScope,
    opts?: { batchSize?: number; cancelLive?: boolean; children?: boolean },
  ): Promise<number> {
    if (!isNonEmptyRunScope(scope)) {
      throw new Error(
        'purgeRuns: refusing an empty scope (it would delete every run) — pass at least one predicate, e.g. { namespace }',
      );
    }
    const size = Math.max(1, opts?.batchSize ?? 500);
    const cancelLive = opts?.cancelLive ?? true;
    const withChildren = opts?.children ?? true;
    const statuses = cancelLive ? undefined : [...TERMINAL_RUN_STATUSES];
    let deleted = 0;
    let previous = '';
    for (;;) {
      const batch = await this.store.listRuns(withoutBookkeepingRuns({ ...scope, statuses, size }));
      if (batch.length === 0) break;
      const fingerprint = batch.map((r) => r.id).join('\u0000');
      // Every listed run is deleted below, so the next page is new rows — the same page twice means
      // the store is not deleting; stop instead of spinning forever.
      if (fingerprint === previous) {
        throw new Error('purgeRuns: the store returned the same runs after deleting them');
      }
      previous = fingerprint;
      const known = new Map<string, RunStatus>(batch.map((r) => [r.id, r.status]));
      const ids: string[] = [];
      const seen = new Set<string>();
      const visit = async (id: string): Promise<void> => {
        if (seen.has(id)) return;
        seen.add(id);
        if (withChildren) for (const child of await this.getRunChildren(id)) await visit(child);
        ids.push(id); // post-order: children before their parent
      };
      for (const run of batch) await visit(run.id);
      const doomed: string[] = [];
      for (const id of ids) {
        const status = known.has(id) ? known.get(id) : (await this.store.getRun(id))?.status;
        if (status === undefined) continue; // already gone
        if (!TERMINAL_RUN_STATUSES.includes(status as TerminalRunStatus)) {
          if (!cancelLive) continue;
          await this.asEngine(() => this.cancel(id)).catch(() => undefined);
        }
        doomed.push(id);
      }
      // One batched delete per page (the store's `deleteRuns`), children before their parent.
      await this.deleteRunIds(doomed);
      for (const id of doomed) await this.sweepRunBufferedSignals(id);
      deleted += doomed.length;
      if (batch.length < size) break;
    }
    return deleted;
  }

  /**
   * {@link purgeRuns} for one namespace — every run (and child) a tenant/partition owns. Children
   * inherit their parent's namespace, so a namespace purge is complete by construction.
   */
  purgeNamespace(
    namespace: string,
    opts?: { batchSize?: number; cancelLive?: boolean },
  ): Promise<number> {
    return this.purgeRuns({ namespace }, opts);
  }

  /**
   * Re-execute a run's body (replaying its checkpoints). This is the EXPLICIT entry point: besides
   * driving a live run, it re-drives a `failed` run — the manual retry (prefer {@link requeue}, which
   * also resets the failure state so replay re-attempts the failed parts). Completed / cancelled /
   * dead runs are never re-executed. The engine's own implicit wake-ups (signals, step results,
   * timers, wait rechecks, redelivered dispatches) go through {@link resumeImplicit}, which treats
   * `failed` as terminal too.
   */
  resume(runId: string): Promise<RunResult> {
    return this.resumeRun(runId, true);
  }

  /**
   * {@link resume} for every IMPLICIT wake-up — a delivered signal/child completion, a late step
   * result, a due timer, a {@link recheckWaitSeqs} re-drive, a redelivered dispatch, a queue-slot
   * wake. A `failed` run is terminal to these: only an explicit retry ({@link requeue} /
   * {@link resume}) may re-drive it. Otherwise a stale waiter or a late result left behind by a
   * failed run silently re-executes its body.
   */
  private resumeImplicit(runId: string, fan?: FanWake): Promise<RunResult> {
    this.noteWakeReason(runId, fan);
    return this.resumeRun(runId, false);
  }

  /** Record why `runId` is being woken: a step fan's barrier opening, or (`undefined`) anything else. */
  private noteWakeReason(runId: string, fan: FanWake | undefined): void {
    const reason = this.wakeReasons.get(runId) ?? { generic: false, fans: new Map() };
    if (fan) reason.fans.set(fan.first, Math.max(reason.fans.get(fan.first) ?? fan.seq, fan.seq));
    else reason.generic = true;
    this.wakeReasons.set(runId, reason);
  }

  /**
   * One execution of a run at a time in this process. A resume that lands while the run executes
   * here neither joins that execution (the double-run) nor no-ops against its held lease (a lost
   * wake: its checkpoint may postdate the running turn's snapshot) — it is QUEUED, and re-drives the
   * run once the running execution has settled and released its lease, re-reading the run then
   * (terminal → echoed, never re-executed). Resumes landing while one is already queued coalesce
   * into it: it has not started yet, so it will observe every write they made. Their callers get
   * the queued execution's result, i.e. the run's state after their own wake was applied.
   *
   * Across processes, exclusion stays the lease's job: {@link execute} still `tryLockRun`s when it
   * does not hold the lease.
   */
  private resumeRun(runId: string, allowFailed: boolean): Promise<RunResult> {
    const gate = this.runGates.get(runId);
    if (!gate) {
      const tail = this.resumeRunNow(runId, allowFailed);
      const fresh: RunGate = { tail };
      this.runGates.set(runId, fresh);
      this.closeGateAfter(runId, fresh, tail);
      return tail;
    }
    let queued = gate.queued;
    if (queued) {
      queued.allowFailed ||= allowFailed;
    } else {
      const entry: { allowFailed: boolean; result?: Promise<RunResult> } = { allowFailed };
      const result = gate.tail
        .catch(() => undefined)
        .then(() => {
          // Now running: a resume landing from here on queues behind THIS execution.
          if (gate.queued === entry) gate.queued = undefined;
          return this.resumeRunNow(runId, entry.allowFailed);
        });
      entry.result = result;
      queued = entry as { allowFailed: boolean; result: Promise<RunResult> };
      gate.queued = queued;
      gate.tail = result;
      this.closeGateAfter(runId, gate, result);
      // Tracked for `drain()`: between the running execution settling (leaving `inflight`) and this
      // one re-entering it, nothing else would hold the queued re-drive.
      this.trackEffect(result);
    }
    // A resume issued from INSIDE this run's own execution (its ambient ctx is this run) can only be
    // satisfied once that execution ends — awaiting it there would deadlock. Queue it, answer now.
    if (workflowAls.getStore()?.runId === runId) {
      // Queued, not run: the wake is not served yet (see `resumeOwed`).
      return this.echoCurrentStatus(runId).then((echoed) => {
        leaseRefused.set(echoed, Promise.resolve('failed'));
        return echoed;
      });
    }
    return queued.result;
  }

  /** Drop `gate` once `tail` settles, unless another execution queued behind it meanwhile. */
  private closeGateAfter(runId: string, gate: RunGate, tail: Promise<RunResult>): void {
    void tail.then(
      () => {
        if (this.runGates.get(runId) === gate && gate.tail === tail) this.runGates.delete(runId);
      },
      () => {
        if (this.runGates.get(runId) === gate && gate.tail === tail) this.runGates.delete(runId);
      },
    );
  }

  private async resumeRunNow(runId: string, allowFailed: boolean): Promise<RunResult> {
    // A run just claimed for this turn (runPending) is held, and was read by the claim.
    const claimed = this.claimedRuns.get(runId);
    if (claimed) {
      this.claimedRuns.delete(runId);
      return this.resumeLoadedRun(claimed, runId, allowFailed);
    }
    // Take the lease and read the run in one round trip when the store can (with `beginTurn`, also
    // start a `pending` run and read its history): `execute` then finds the lease held for this turn.
    // Not when a caller already holds it for this turn (a leased sweep) or a turn of the run is in
    // flight here; a failed take reads the run as before.
    const leasing = this.leaseAndRead(runId, allowFailed ? FINISHED_STATUSES : FINISHED_OR_FAILED);
    const run = leasing ? await leasing : null;
    if (!run) return this.resumeLoadedRun(await this.store.getRun(runId), runId, allowFailed);
    this.lockedForTurn.add(runId);
    try {
      return await this.resumeLoadedRun(run, runId, allowFailed);
    } finally {
      this.turnHistory.delete(runId);
      this.turnStarted.delete(runId);
      // Still marked: the turn never started (a finished run, another namespace, a registration
      // that failed), so the lease taken above goes back.
      if (this.lockedForTurn.delete(runId)) {
        await this.store.releaseRunLock(runId, this.instanceId).catch(() => undefined);
      }
    }
  }

  /**
   * Take the lease of `runId` and read the run in one round trip, when the store can and no turn of
   * the run is in flight or leased here: {@link StateStore.beginTurn} (see {@link beginTurnFor}), or
   * else {@link StateStore.tryLockRunAndGet}. `undefined` when neither applies (the caller takes the
   * lease its own way); the promise resolves `null` when the lease was not taken.
   */
  private leaseAndRead(
    runId: string,
    skipStatuses: readonly RunStatus[] | undefined,
  ): Promise<WorkflowRun | null> | undefined {
    if (this.lockedForTurn.has(runId) || this.executionLeases.has(runId)) return undefined;
    if (this.store.beginTurn) return this.beginTurnFor(runId, skipStatuses);
    const lockAndGet = this.store.tryLockRunAndGet;
    if (!lockAndGet) return undefined;
    const nowMs = this.clock();
    return lockAndGet.call(this.store, runId, this.instanceId, nowMs + this.leaseMs, nowMs);
  }

  /**
   * {@link StateStore.beginTurn} for this instance: the lease, the start of a `pending` run of a
   * workflow it runs in-process (see {@link startableWorkflows}), and the history unless a warm
   * sticky continuation of the run is parked here. Keeps what the turn needs for
   * {@link runExecution}. Resolves the leased run, or `null` when the turn could not begin.
   */
  private async beginTurnFor(
    runId: string,
    skipStatuses: readonly RunStatus[] | undefined,
  ): Promise<WorkflowRun | null> {
    const begin = this.store.beginTurn as NonNullable<StateStore['beginTurn']>;
    const nowMs = this.clock();
    // A run with a sticky continuation here already ran a turn: it is not `pending`, so the turn
    // asks for neither a start nor its history (on SQLite that keeps it one statement).
    const fresh = this.sticky.peek(runId) === undefined;
    const start = fresh ? this.startableWorkflows() : [];
    const turn = await begin.call(this.store, runId, this.instanceId, nowMs + this.leaseMs, nowMs, {
      ...(start.length ? { startWorkflows: start } : {}),
      history: fresh,
      ...(skipStatuses !== undefined ? { skipStatuses } : {}),
    });
    if (!turn) return null;
    if (turn.history) {
      this.turnHistory.set(runId, {
        history: turn.history,
        frontier: turn.frontier ?? Number.MAX_SAFE_INTEGER,
      });
    }
    if (turn.started) this.turnStarted.add(runId);
    return turn.run;
  }

  /**
   * The workflows whose `pending` runs {@link StateStore.beginTurn} may start for this instance: the
   * in-process ones (`remote` workflows run elsewhere, a convention route resolves later) without a
   * singleton gate (whose start also tags the run, see `markStarted`). None for an engine with a
   * namespace: a run of another namespace is leased (and let go of by the namespace guard) as before,
   * and must not be started on the way. Encoded with {@link turnStartKey}.
   */
  private startableWorkflows(): string[] {
    if (this.startKeys === undefined) {
      const keys: string[] = [];
      if (this.namespace === undefined) {
        for (const def of this.workflows.values()) {
          if (def.remote || def.singleton || def.convention) continue;
          keys.push(turnStartKey(def.name, def.version));
        }
      }
      this.startKeys = keys;
    }
    return this.startKeys;
  }

  private async resumeLoadedRun(
    run: WorkflowRun | null,
    runId: string,
    allowFailed: boolean,
  ): Promise<RunResult> {
    if (!run) throw new Error(`run ${runId} not found`);
    // A definitively-finished run must not be re-executed (e.g. a worker result landing after the
    // run was cancelled, or a duplicate resume) — that would replay the body and clobber the
    // terminal state. `failed` is terminal too unless this is an explicit retry (see `resume`).
    if (
      run.status === 'cancelled' ||
      run.status === 'completed' ||
      run.status === 'dead' ||
      (run.status === 'failed' && !allowFailed)
    ) {
      return { runId, status: run.status, output: run.output, error: run.error };
    }
    // Namespace guard: release the lock and bail when this run belongs to a different worker pool.
    // Piggybacked on the existing store.getRun above — no extra async step on the happy path. An
    // undefined namespace (a store row created before the field existed) is treated as "belongs to
    // everyone" for back-compat: don't skip it. An operator (this.namespace undefined) belongs to
    // every namespace too, so the guard never applies to it — that is the whole point of the topology.
    if (
      this.namespace !== undefined &&
      run.namespace !== undefined &&
      run.namespace !== this.namespace
    ) {
      await this.store.releaseRunLock(runId, this.instanceId);
      throw new NamespaceMismatch();
    }
    // Pin to the version the run STARTED on — replay is positional, so running a changed
    // workflow body against old checkpoints would corrupt the run.
    let registered = this.workflows.get(versionKey(run.workflow, run.workflowVersion));
    // Convention dispatch: a run recovered on an instance that never registered this workflow (e.g. a
    // crash-recovery pickup) is re-routed to a live worker group of the same name, if one exists.
    if (!registered && (await this.ensureConventionWorkflow(run.workflow, run.namespace))) {
      registered =
        this.workflows.get(versionKey(run.workflow, run.workflowVersion)) ??
        this.latest.get(run.workflow);
    }
    if (!registered) throw new WorkflowNotRegistered(run.workflow, run.workflowVersion);
    return this.track(
      runId,
      this.inRunTenant(run, () => this.execute(run, registered.fn, allowFailed)),
    );
  }

  /**
   * Deferred re-drive after a suspended settle whose waited checkpoint(s) already settled — the
   * delivery's own resume no-oped against this turn's still-held lease (see the WorkflowSuspended
   * catch in runExecution). Deferred one macrotask so the caller's `finally` releases the lease
   * first; tracked so `drain()` waits for the re-driven turn's writes.
   *
   * With `settledHereResumes`, a step in {@link settledHere} needs no re-drive: the turn that
   * suspended on it read its snapshot before the settle, so the settle's resume queued behind that
   * turn or asked the lease holder for one. A remote workflow's decision is applied after the turn
   * that computed it ended, so the settle's resume may already have run, and it passes `false`.
   */
  private recheckWaitSeqs(runId: string, seqs: number[], settledHereResumes = false): void {
    this.trackEffect(
      (async () => {
        await new Promise((r) => setTimeout(r, 0));
        for (const seq of seqs) {
          if (await this.checkpointSettled(runId, seq).catch(() => false)) {
            if (settledHereResumes && this.settledHere.has(`${runId}:${seq}`)) return;
            await this.resumeImplicit(runId).catch(() => undefined);
            return;
          }
        }
      })(),
    );
  }

  /**
   * {@link recheckWaitSeqs} with the settled seqs already read (by the suspend's own write, see
   * `settleTurn`): the first of `seqs` that is settled re-drives the run, unless this
   * instance settled it (its resume queued behind the turn). Deferred and tracked the same way.
   */
  private redriveSettledWait(runId: string, seqs: number[], settledSeqs: number[]): void {
    const settled = new Set(settledSeqs);
    const seq = seqs.find((s) => settled.has(s));
    if (seq === undefined) return;
    this.trackEffect(
      (async () => {
        await new Promise((r) => setTimeout(r, 0));
        if (this.settledHere.has(`${runId}:${seq}`)) return;
        await this.resumeImplicit(runId).catch(() => undefined);
      })(),
    );
  }

  /**
   * {@link recheckWaitSeqs} for the step fans a suspended turn waits on: re-drive the run once a fan
   * has no step left `pending`. The last result of a fan may have opened the join barrier while this
   * turn held the lease, and its resume no-oped against it. A fan with a step still `pending` is left
   * to that step's result.
   */
  private recheckStepFans(runId: string, fans: StepFanRange[]): void {
    this.trackEffect(
      (async () => {
        await new Promise((r) => setTimeout(r, 0));
        for (const fan of fans) {
          const pending = await this.stepFanHasPending(runId, fan.from, fan.to).catch(() => true);
          if (!pending) {
            await this.resumeImplicit(runId).catch(() => undefined);
            return;
          }
        }
      })(),
    );
  }

  /** Whether the checkpoint at `seq` is settled: a `COUNT` when the store has one, else the row. */
  private async checkpointSettled(runId: string, seq: number): Promise<boolean> {
    if (this.store.countCheckpoints) {
      return (await this.store.countCheckpoints(runId, seq, seq, ['completed', 'failed'])) > 0;
    }
    const cp = await this.store.getCheckpoint(runId, seq);
    return cp?.status === 'completed' || cp?.status === 'failed';
  }

  /** Whether any step of a step fan's seq range is still `pending`. */
  private async stepFanHasPending(runId: string, from: number, to: number): Promise<boolean> {
    if (this.store.hasCheckpoints) {
      return this.store.hasCheckpoints(runId, from, to, ['pending']);
    }
    if (this.store.countCheckpoints) {
      return (await this.store.countCheckpoints(runId, from, to, ['pending'])) > 0;
    }
    return (await this.store.listCheckpoints(runId)).some(
      (c) => c.seq >= from && c.seq <= to && c.status === 'pending',
    );
  }

  /**
   * Track an in-flight execution so {@link drain} can wait for it.
   *
   * The bookkeeping chain must not re-raise: `p.finally(...)` returns a NEW promise that rejects
   * whenever `p` does, and nothing awaits it. So a turn whose store write failed (a dropped
   * connection, a missing table) became a process-level unhandled rejection even though the caller
   * awaiting `p` handled the very same error — fatal under Node's default `--unhandled-rejections`.
   * The rejection is reported once, to the caller that owns `p`.
   */
  private track(runId: string, p: Promise<RunResult>): Promise<RunResult> {
    this.inflight.set(p, runId);
    const untrack = (): void => {
      this.inflight.delete(p);
      // A turn may have parked the run on a timer: an idle worker loop re-reads when one is due.
      this.wakeIdle('activity');
    };
    p.then(untrack, untrack);
    return p;
  }

  /**
   * Track a post-settle side effect (parent notify, singleton wake) so {@link drain} waits for it,
   * WITHOUT the `execute()`/`settleRun` caller ever blocking on it — the run's result is returned
   * to its caller the moment its status is persisted; this only holds the effect for `drain()`.
   * Errors are swallowed (these are best-effort wakeups; the durable timer is the real fallback),
   * exactly as the original `void ....catch(() => undefined)` fire-and-forget did.
   */
  private trackEffect(p: Promise<unknown>): void {
    const tracked = p.catch(() => undefined);
    this.postSettle.add(tracked);
    void tracked.finally(() => this.postSettle.delete(tracked));
  }

  /**
   * Stop picking up new work without waiting: recovery, timer, pending, schedule and timeout sweeps
   * (and their per-run lock loops) start nothing once this is called, and {@link runOne} refuses
   * broker-delivered runs. Runs already started finish; their local steps see `log.signal` aborted.
   * {@link drain} calls it first; the worker loop calls it the moment a stop is requested, so a tick
   * still in flight stops leasing a backlog.
   *
   * `spentMs` is wait time ALREADY spent on this shutdown (the worker loop waiting for its in-flight
   * tick). It is deducted from the budget of a later {@link drain}, so that wait plus the drain stay
   * within one `drainTimeoutMs`; a drain already waiting is shortened. Only time actually spent
   * waiting is charged, and reports add up. Non-finite or negative values are ignored, so one bad
   * report can't turn every later drain into a 0 ms wait.
   */
  beginDrain(spentMs = 0): void {
    this.draining = true;
    // Parked bodies are only an optimization: the runs replay wherever they resume next.
    this.sticky.clear();
    // Tell the local steps still running: a long one can stop between units of work instead of
    // being cut off when the drain budget runs out.
    if (!this.drainAbort.signal.aborted)
      this.drainAbort.abort(new Error('durable engine draining'));
    // Take no more runs from the run queue; the ones in flight here finish (and are waited for).
    const stopRunConsumer = this.stopRunConsumer;
    this.stopRunConsumer = undefined;
    if (stopRunConsumer) this.trackEffect(stopRunConsumer());
    if (Number.isFinite(spentMs) && spentMs > 0) {
      this.drainSpentMs += spentMs;
      for (const rearm of this.drainRearms) rearm();
    }
  }

  /** True once {@link beginDrain} (or {@link drain}) has been called. */
  isDraining(): boolean {
    return this.draining;
  }

  /**
   * Graceful shutdown: stop picking up new runs (recovery/timer become no-ops) and wait for
   * in-flight executions to settle, up to `timeoutMs`. Call from your app's shutdown hook so a
   * deploy hands off cleanly instead of leaving runs to the lease timeout.
   *
   * Because an internal handoff ({@link handoffRun}) is finishing work already in flight, `drain()`
   * follows a `continue-as-new` chain across its links (and a deferred child through its parent's
   * resume). A HOT continue-as-new loop — one that hands off to a fresh link faster than it settles —
   * therefore keeps `postSettle`/`inflight` non-empty and consumes the ENTIRE `timeoutMs` before this
   * returns. That is by design (tearing down mid-continuation would orphan the continuation's writes);
   * on timeout the frontier link is left persisted with the lease released, so the next boot's recovery re-drives it
   * (no loss) — the cost is spending the full timeout on shutdown. Size `timeoutMs` accordingly.
   *
   * On return — whether the executions settled or the timeout won — `drain()` releases the recovery
   * locks of runs still tracked in-flight in this process (best-effort, swallowed per-run). This
   * process is going away, so a held lease would only delay the next pod's `recoverIncomplete` until
   * expiry; after release the next pod replays deterministically (a pending step re-dispatches the same
   * `stepId`, idempotent by the durable contract; a completed step short-circuits).
   *
   * `timeoutMs` is the TOTAL shutdown budget: wait already reported through {@link beginDrain}
   * (`spentMs`) is deducted, so a worker that first waited for its in-flight tick drains only for
   * what is left. With nothing reported, the full `timeoutMs` applies.
   */
  async drain(timeoutMs = 10_000): Promise<void> {
    this.beginDrain();
    // Runs waiting for an in-process slot are dropped: they are persisted, so the pending-run poll
    // (a start) or the parent's next turn (a child start) takes them up on another instance.
    this.localRuns.clear();
    this.childStarts.clear();
    for (const timer of this.leaseRetries.values()) clearTimeout(timer);
    this.leaseRetries.clear();
    for (const timer of this.timerWakes.values()) clearTimeout(timer);
    this.timerWakes.clear();
    // Runs buffered for the run queue go out now rather than on the next macrotask.
    this.flushRuns();
    // What this instance sent and is still out, so nobody has to wonder once it is gone.
    clearTimeout(this.confirmTimer);
    this.confirmTimer = undefined;
    if (this.unconfirmedSends.size > 0) this.trackEffect(this.confirmSends(0));
    if (this.inflight.size === 0 && this.postSettle.size === 0) return;
    // The deadline is `start + timeoutMs - spent`, re-read whenever `beginDrain(spentMs)` reports more
    // wait — so a shutdown that already waited for an in-flight tick only drains for the remainder.
    const start = Date.now();
    let timeout: ReturnType<typeof setTimeout> | undefined;
    let rearm = (): void => {};
    const timer = new Promise<'timeout'>((resolve) => {
      rearm = () => {
        clearTimeout(timeout);
        const remaining = Math.max(0, start + timeoutMs - this.drainSpentMs - Date.now());
        timeout = setTimeout(() => resolve('timeout'), remaining);
        (timeout as { unref?: () => void }).unref?.();
      };
      rearm();
    });
    this.drainRearms.add(rearm);
    try {
      await this.drainUntil(timer);
    } finally {
      this.drainRearms.delete(rearm);
      clearTimeout(timeout);
    }
  }

  /** The {@link drain} wait loop, bounded by `timer`. */
  private async drainUntil(timer: Promise<'timeout'>): Promise<void> {
    // Loop, don't snapshot-once: settling an in-flight run fires post-settle effects (parent notify,
    // singleton wake) that can resume — and thus re-inflight — another run, which settles and fires
    // more effects. Wait until BOTH sets reach steady-state empty, or the shared timer wins. The
    // `Promise<'timeout'>` sentinel is distinguishable from `allSettled`'s array so the race is
    // unambiguous even when everything resolves in the same tick.
    while (this.inflight.size > 0 || this.postSettle.size > 0) {
      const pending = Promise.allSettled([...this.inflight.keys(), ...this.postSettle]);
      const outcome = await Promise.race([pending, timer]);
      if (outcome === 'timeout') {
        await this.releaseInflightLocks();
        return;
      }
    }
    await this.releaseInflightLocks();
  }

  /**
   * Best-effort release of the recovery locks still held by in-flight executions. Called on `drain()`
   * return so a shutting-down process hands off fast. Never throws (swallowed per-run).
   */
  private async releaseInflightLocks(): Promise<void> {
    for (const runId of [...this.inflight.values()]) {
      try {
        // Owner-scoped: only clear leases THIS instance holds. Also fence the still-running turn —
        // the next pod may re-lease immediately, so this turn's eventual settle must become a no-op
        // echo instead of clobbering whatever the new owner writes (see settleRun's guard).
        this.leaseLostRuns.add(runId);
        await this.store.releaseRunLock(runId, this.instanceId);
      } catch {
        /* best-effort: drain() must never throw because of this */
      }
    }
  }

  /**
   * Cancel in-flight runs that have outlived their workflow's `executionTimeout`. Call it from the
   * timer poller alongside {@link resumeDueTimers}. A timed-out run is moved to `cancelled` with an
   * `execution_timeout` error (terminal, so a late step result can't resurrect it).
   */
  async sweepTimeouts(now: number = this.clock()): Promise<void> {
    for (const reg of new Set(this.latest.values())) {
      if (this.draining) return;
      if (reg.executionTimeoutMs == null) continue;
      // Push the age predicate into the store: only candidates already past the LATEST version's
      // timeout come back (bounded), instead of every in-flight run of the workflow per tick. A
      // run pinned to an older version with a SHORTER timeout is swept a little later (when it
      // crosses this bound) — the per-run check below still applies its own version's timeout.
      const inflight = await this.store.listRuns({
        workflow: reg.name,
        statuses: ['running', 'suspended'],
        namespace: this.namespace,
        createdBefore: now - reg.executionTimeoutMs,
        size: 200,
      });
      for (const run of inflight) {
        if (this.draining) return;
        // Time out against the version the run STARTED on when that registration is known — a fleet
        // mid-deploy must not sweep old-version runs by the newest version's (possibly shorter)
        // timeout. Falls back to the latest registration's timeout for an unknown version.
        const timeoutMs =
          this.workflows.get(versionKey(run.workflow, run.workflowVersion))?.executionTimeoutMs ??
          reg.executionTimeoutMs;
        if (timeoutMs == null || run.createdAt.getTime() > now - timeoutMs) continue;
        const error = { message: 'execution timeout', code: 'execution_timeout' };
        // Conditional on the exact statuses just queried: an await separates this loop's iterations
        // (and the listRuns calls above it), so this run could have settled on its own — via its own
        // in-flight turn, an operator cancel, or another sweep — in the gap. Only clobber it into
        // `cancelled` if it's still genuinely `running`/`suspended`.
        const applied = await this.store.updateRunIf(
          run.id,
          ['running', 'suspended'],
          this.withLifecycleMarker(run, {
            status: 'cancelled',
            error,
            updatedAt: new Date(),
          }),
        );
        if (!applied) continue;
        this.emit({
          type: 'run.failed',
          runId: run.id,
          workflow: run.workflow,
          namespace: run.namespace,
          error,
        });
        // A sweep is a cancellation — give it `cancel()`'s full semantics, not just the status write:
        // cascade to the child subtree (they'd otherwise keep running, orphaned but live), tell the
        // instance/worker actually executing the run to abort cooperatively, wake a waiting parent
        // (it consumes this like a failed child instead of hanging to its reconcile), and free a
        // singleton slot.
        await this.cancelChildren(run.id, undefined);
        this.notifyCancelled(run.id);
        if (this.controlPlane) {
          void this.controlPlane
            .publishControl(
              { kind: 'cancel', runId: run.id, from: this.instanceId },
              runTarget(run.namespace),
            )
            .catch(() => undefined);
        }
        this.notifyParent(run.id, { ok: false, error: error.message });
        this.trackEffect(this.singletons.wakeNext(run));
      }
    }
  }

  /**
   * Resume every run left incomplete by a crash or deploy. Called on boot. Completed steps
   * replay from their checkpoints, so only the work that had not finished runs again.
   */
  async recoverIncomplete(nowMs: number = this.clock()): Promise<RunResult[]> {
    if (this.draining) return [];
    const results: RunResult[] = [];
    // Ask the store for ORPHANS only (running + free/expired lease, bounded): on a healthy fleet
    // that's ~zero rows per tick, instead of fetching every running run and issuing one doomed
    // lock-probe UPDATE per row per worker per second. Falls back to the old full-list + in-process
    // filter for a custom store without the optimized method.
    //
    // Self-reclaim: for one lease window after boot, also ask for the runs still leased to THIS
    // instance id. Under a stable id (a pod name), a SIGKILLed/OOM-killed predecessor's leases read
    // as "held by me" and would otherwise sit out their full `leaseMs`. After that window no such
    // lease can still be live, so the extra predicate is dropped and the query is the orphan-only one.
    const incomplete = await asHeartbeat(async () => {
      const nowMs = this.clock();
      const owner = nowMs < this.bootedAt + this.leaseMs ? this.instanceId : undefined;
      if (this.store.listOrphanedRuns) {
        return owner === undefined
          ? this.store.listOrphanedRuns(nowMs, 100, this.namespace)
          : this.store.listOrphanedRuns(nowMs, 100, this.namespace, owner);
      }
      return (await this.store.listIncompleteRuns(this.namespace)).filter(
        (r) =>
          r.lockedUntil === undefined ||
          r.lockedUntil <= nowMs ||
          (owner !== undefined && r.lockedBy === owner),
      );
    });
    for (const listed of incomplete) {
      if (this.draining) break; // stop requested mid-sweep
      // A run still leased to this instance id: reclaimable only when a PREVIOUS process under the
      // same id left that lease behind — never one this process holds (see selfReclaimable). Give the
      // stale lease up so the normal orphan path below can take it; anything else is skipped.
      if (
        listed.lockedBy === this.instanceId &&
        listed.lockedUntil !== undefined &&
        listed.lockedUntil > nowMs &&
        !(await this.releaseStaleSelfLease(listed))
      ) {
        continue;
      }
      // An IN-PROCESS turn renews its lease, so an acquirable lease means no turn is executing this
      // run right now. Skip the ones still owned. That is NOT the same as "its worker crashed" — see
      // the dispatched-step guard below for the case it doesn't cover.
      const acquired = await this.store.tryLockRun(
        listed.id,
        this.instanceId,
        nowMs + this.leaseMs,
        nowMs,
      );
      if (!acquired) continue;
      // Decide on the run as it is NOW that the lease is held, never on the listing. The listing is a
      // snapshot taken before this loop reached the row, and a live run moves on in between: the turn
      // that was executing it settles and releases its lease, a fast step result resumes it, it may
      // even complete. Trusting the listed `running` reads that as a crashed turn — and the code below
      // counts a recovery attempt (or, past `maxRecoveryAttempts`, writes `dead` over a live or
      // finished run) and re-enqueues it for a second execution. Only a run that still reads
      // `running` under the lease is an orphan; release the lease taken just to look at anything else.
      const run = await this.store.getRun(listed.id);
      // A compensating cancel whose undo died with its pod (or never started: the pod that took the
      // cancel crashed before its resume ran). Re-drive it rather than re-pend it, which would drop
      // the cancel: any turn of a `cancelling` run unwinds the saga and settles it `cancelled`.
      if (run?.status === 'cancelling') {
        // Only a pod that has the workflow can run its compensations; past the grace, one that is
        // registered nowhere is dead-lettered like any orphan.
        if (!this.isRegisteredHere(run) && !(await this.canResolveWorkflow(run))) {
          const settled = await this.settleUnregistered(run, nowMs);
          if (settled) results.push(settled);
          else if (settled === undefined) this.logUnregisteredSkip(run);
          continue;
        }
        await this.store.releaseRunLock(listed.id, this.instanceId);
        this.trackEffect(
          Promise.resolve(this.wake(run.id)).catch((error: unknown) => {
            console.error(
              `[adonis-durable] could not re-drive cancelling run ${run.id}; retrying on a later tick:`,
              error,
            );
          }),
        );
        results.push({ runId: run.id, status: 'cancelling' });
        continue;
      }
      if (run?.status !== 'running') {
        await this.store.releaseRunLock(listed.id, this.instanceId);
        continue;
      }
      // NOT AN ORPHAN: a run with an in-flight (`pending`) remote step is not executed in process at
      // all — its work sits on the transport, run by a worker that holds NO run lease, so the free
      // lease proves nothing about it. By contract such a run is durably SUSPENDED (see
      // `StepCheckpoint.status`); reading `running` means a turn ended without restoring that. Counting
      // it as a crash would burn the poison-pill budget on a healthy run and, past
      // `maxRecoveryAttempts`, dead-letter it while its worker is still executing the step. Re-assert
      // the contract instead: park it `suspended` on the step's deadline or the reconcile timer. The
      // worker's result resumes it; `resumeDueTimers` is the safety net. A LOST dispatch stays the job
      // of `remoteRedispatchMs` / `redispatchPending`.
      // The durable marker of work on the transport: a `pending` remote checkpoint is written before
      // the dispatch and settled by the result.
      const checkpoints = await this.store.listCheckpoints(run.id);
      const dispatched = checkpoints.find((cp) => cp.kind === 'remote' && cp.status === 'pending');
      if (dispatched) {
        // `running` with a lapsed lease: the turn that wrote these checkpoints died before settling
        // the run, possibly before its dispatch reached the broker. Send what it may have lost.
        try {
          await this.redispatchCrashedTurnSteps(run, checkpoints, true);
        } catch (error) {
          // Not sent: leave the run `running` for the next pass rather than park it on a lost step.
          await this.store.releaseRunLock(run.id, this.instanceId).catch(() => undefined);
          console.error(
            `[adonis-durable] could not re-dispatch the steps of crashed run ${run.id}; retrying on a later tick:`,
            error,
          );
          continue;
        }
        // A REMOTE workflow reads `running` only while a turn is being computed or applied, so a free
        // lease here means that turn was lost — the call in flight is not what the run waits on next.
        // Park it on a near wake so the timer pass re-drives the turn promptly (never later than the
        // call's own deadline) instead of after the whole reconcile window.
        const registered =
          this.workflows.get(versionKey(run.workflow, run.workflowVersion)) ??
          this.latest.get(run.workflow);
        const stepWake = this.reconcileWakeAt(dispatched.wakeAt);
        const wakeAt = registered?.remote
          ? Math.min(stepWake ?? Number.POSITIVE_INFINITY, this.clock() + REMOTE_TURN_REDRIVE_MS)
          : stepWake;
        // Conditional on still-`running`: a lease-free `cancel()` may have settled it meanwhile.
        const parked = await this.store.updateRunIf(run.id, ['running'], {
          status: 'suspended',
          wakeAt,
          updatedAt: new Date(),
        });
        await this.store.releaseRunLock(run.id, this.instanceId);
        if (parked) results.push({ runId: run.id, status: 'suspended' });
        continue;
      }
      // An orphan of a workflow registered nowhere must not be counted or re-pended: both write
      // `updatedAt`, so it would never age past the grace (see settleUnregistered).
      if (!this.isRegisteredHere(run) && !(await this.canResolveWorkflow(run))) {
        const settled = await this.settleUnregistered(run, nowMs);
        if (settled) results.push(settled);
        else if (settled === undefined) this.logUnregisteredSkip(run);
        continue;
      }
      // Count the attempt / dead-letter a poison pill past maxRecoveryAttempts.
      const settled = await this.countRecovery(run);
      // `null`: the run left `running` between the re-read above and the dead-letter write (a
      // lease-free `cancel()`), so it is not ours to touch — countRecovery already released the lease.
      if (settled === null) continue;
      if (settled) {
        results.push(settled);
        continue;
      }
      // Re-enqueue rather than resume inline: recovery must NOT block (boot, or a poll tick) on a
      // long workflow step. A dispatcher/worker re-runs it, replaying its checkpoints.
      //
      // Conditional on still-`running`, WHILE the lease is held: a redelivered worker result (or any
      // other resume path) could have driven this run to a terminal state between the listing above
      // and here — an unconditional write would clobber `completed` back to `pending` and re-execute
      // the whole run (double `run.completed`, double parent notify). Same reasoning as every settle
      // path's SETTLE_ELIGIBLE_STATUSES guard. The lock is released only AFTER the flip (owner-scoped,
      // so a takeover can't be wiped), closing the release→flip gap the old order left open.
      const repended = new Date();
      const applied = await this.store.updateRunIf(run.id, ['running'], {
        status: 'pending',
        updatedAt: repended,
      });
      await this.store.releaseRunLock(run.id, this.instanceId);
      if (!applied) continue;
      await this.dispatchRun(run.id, 'start', { key: pendingKey(repended), run });
      results.push({ runId: run.id, status: 'pending' });
    }
    return results;
  }

  /**
   * Whether a lease held under this engine's own {@link instanceId} was left behind by a previous
   * process that ran under the same id, rather than held by this one. Both must hold:
   *  - nothing in this process executes the run: no execution in its run gate and no execution lease
   *    tracked for it;
   *  - the lease was written before this engine booted: every lease this process writes (acquire or
   *    renew) ends at `clock() + leaseMs >= bootedAt + leaseMs`, so an earlier end proves an earlier
   *    writer. This also covers the brief windows where a path of this process holds the lease
   *    without having entered the run gate yet (a sweep between `tryLockRun` and the resume).
   *
   * Sound only when no two LIVE processes share an instance id — the documented requirement.
   */
  private selfReclaimable(run: WorkflowRun, gated = this.runGates.has(run.id)): boolean {
    if (run.lockedBy !== this.instanceId || run.lockedUntil === undefined) return false;
    if (gated || this.executionLeases.has(run.id)) return false;
    return run.lockedUntil - this.leaseMs < this.bootedAt;
  }

  /**
   * Release a lease this instance's previous incarnation left on `listed` (see {@link selfReclaimable}),
   * so the recovery sweep can take the run like any orphan. The release runs inside the run's
   * in-process gate, so a resume landing meanwhile here queues behind it instead of executing on the
   * lease being given up; the run is re-read there and only released if it is still a stale `running`
   * self-lease. Returns whether the lease was released.
   */
  private async releaseStaleSelfLease(listed: WorkflowRun): Promise<boolean> {
    if (!this.selfReclaimable(listed)) return false;
    let released = false;
    await this.serializeOnRun(listed.id, async () => {
      const run = await this.store.getRun(listed.id);
      // The gate is ours now (serializeOnRun registered it before any other resume could queue).
      if (run?.status !== 'running' || !this.selfReclaimable(run, false)) return;
      await this.store.releaseRunLock(run.id, this.instanceId);
      released = true;
    });
    return released;
  }

  /**
   * {@link redispatchCrashedTurnSteps} for a `suspended` run a timer pass just leased, when the run as
   * listed shows the previous lease holder died holding it: a lease is released (both columns
   * cleared) by every path that ends normally, so one still set but lapsed is a holder that never
   * reached its release — a turn SIGKILLed mid-way, most likely. A resumed turn keeps the run
   * `suspended` while it executes, so this is the only trace such a crash leaves. Called with the
   * lease held; a failure is reported and does not stop the resume.
   */
  private async redispatchIfHolderCrashed(listed: WorkflowRun, nowMs: number): Promise<void> {
    if (listed.status !== 'suspended') return;
    if (listed.lockedBy === undefined || listed.lockedUntil === undefined) return;
    if (listed.lockedUntil > nowMs) return;
    try {
      await this.redispatchCrashedTurnSteps(listed, await this.store.listCheckpoints(listed.id));
    } catch (error) {
      console.error(
        `[adonis-durable] could not re-dispatch the steps of run ${listed.id} after its lease holder died; its turn proceeds:`,
        error,
      );
    }
  }

  /**
   * Re-dispatch the remote steps a CRASHED turn of `run` wrote `pending` and may never have sent.
   *
   * A turn persists a step's `pending` checkpoint BEFORE handing the job to the transport (so a fast
   * result always finds it), then settles the run. A process that dies between the two leaves a
   * `pending` step no worker ever received — and every later turn replays straight back to "pending,
   * keep waiting" (re-dispatching on replay is the opt-in `remoteRedispatchMs`, because a step may
   * legitimately run longer than any window). Observed under a SIGKILLed pod: runs stuck forever.
   *
   * The caller holds the run's lease and has evidence the turn died; this narrows it to the steps
   * THAT turn wrote: the ones enqueued at or after the run's last settle (`updatedAt` — a turn that
   * ends normally settles after its dispatches, so a step it sent is always older than its settle).
   * `sinceInclusive` is for a run still `running`: its `updatedAt` is that same turn's start.
   *
   * Each step goes out again under its own `stepId` and attempt, keyed like its original dispatch
   * (see `dispatch-key.ts`): a broker that deduplicates by key (BullMQ) adds nothing while the original
   * job still waits or runs, or has just finished. Elsewhere a step whose original dispatch did land
   * runs twice (at-least-once, as documented), and the second result finds the checkpoint settled and
   * is dropped. Only on a crash — a healthy run never gets here. Remote (polyglot) workflows are left to
   * their own turn re-drive. Returns how many steps were sent.
   */
  private async redispatchCrashedTurnSteps(
    run: WorkflowRun,
    checkpoints: StepCheckpoint[],
    sinceInclusive = false,
  ): Promise<number> {
    const registered =
      this.workflows.get(versionKey(run.workflow, run.workflowVersion)) ??
      this.latest.get(run.workflow);
    // No transport: nothing could have been dispatched, nothing can be sent again.
    if (registered?.remote || this.pool.size === 0) return 0;
    const since = run.updatedAt.getTime();
    const lost = checkpoints.filter((cp) => {
      if (cp.kind !== 'remote' || cp.status !== 'pending' || !cp.stepId) return false;
      const at = cp.enqueuedAt.getTime();
      return sinceInclusive ? at >= since : at > since;
    });
    for (const cp of lost) {
      await this.dispatchRemoteTask({
        runId: run.id,
        seq: cp.seq,
        name: cp.name,
        stepId: cp.stepId as string,
        group: cp.workerGroup ?? sanitizeQueueToken(cp.name),
        input: cp.input,
        attempt: cp.attempts,
        priority: run.priority,
        // The transport the step was pinned to, when it was one built on demand (recorded).
        transport: cp.transport,
        // The original dispatch's key: a broker that still holds that job adds nothing.
        enqueuedAt: cp.enqueuedAt,
      });
      this.emit({
        type: 'step.started',
        runId: run.id,
        seq: cp.seq,
        name: cp.name,
        kind: 'remote',
        redispatched: true,
      });
    }
    if (lost.length > 0) {
      console.warn(
        `[adonis-durable] re-dispatched ${lost.length} step(s) of run ${run.id} written by a turn that died before settling (a step that did reach a worker may run twice)`,
      );
    }
    return lost.length;
  }

  /**
   * Per-recovery bookkeeping (called once the lease is held): count the attempt, or — past
   * `maxRecoveryAttempts` — move a poison pill to the `dead` dead-letter state. Returns a terminal
   * result to skip the resume, `null` to skip it silently (the run is no longer `running`), or
   * `undefined` to proceed.
   */
  private async countRecovery(run: WorkflowRun): Promise<RunResult | null | undefined> {
    const attempts = (run.recoveryAttempts ?? 0) + 1;
    if (this.maxRecoveryAttempts != null && attempts > this.maxRecoveryAttempts) {
      // Conditional on still-`running`, like the `pending` flip in recoverIncomplete: the lease does
      // not fence `cancel()`, which writes `cancelled` without it, so a cancel landing after the
      // caller's re-read must not be overwritten with `dead`.
      return this.deadLetterLeased({ ...run, recoveryAttempts: attempts }, ['running'], {
        message: `run exceeded maxRecoveryAttempts (${this.maxRecoveryAttempts}) — moved to dead-letter`,
        code: 'max_recovery_attempts',
      });
    }
    // Count BEFORE resuming, so a crash mid-resume still advances the counter.
    await this.store.updateRun(run.id, { recoveryAttempts: attempts, updatedAt: new Date() });
    return undefined;
  }

  /**
   * Move a run whose lease this instance holds to `dead`, if it is still in one of `from`, and
   * release the lease. Returns the terminal result, or `null` when the run left `from` meanwhile
   * (e.g. a lease-free `cancel()`), so it is not ours to touch.
   */
  private async deadLetterLeased(
    run: WorkflowRun,
    from: RunStatus[],
    error: { message: string; code: string },
  ): Promise<RunResult | null> {
    const applied = await this.store.updateRunIf(
      run.id,
      from,
      this.withLifecycleMarker(run, {
        status: 'dead',
        error,
        updatedAt: new Date(),
      }),
    );
    await this.store.releaseRunLock(run.id, this.instanceId);
    if (!applied) return null;
    this.emit({
      type: 'run.failed',
      runId: run.id,
      workflow: run.workflow,
      namespace: run.namespace,
      error,
    });
    this.notifyDead({ ...run, status: 'dead', error });
    // `dead` is terminal like `failed`: a parent awaiting this run as a child (ctx.child, a ctx.all /
    // allSettled fan) must learn it now, as a failed child, not on its next reconcile wake.
    this.notifyParent(run.id, failedCompletion(error));
    return { runId: run.id, status: 'dead', error };
  }

  /** The synchronous half of {@link canResolveWorkflow}: callers check it first, so a registered run
   *  pays no await on the recovery and hand-off paths. */
  private isRegisteredHere(run: WorkflowRun): boolean {
    return this.workflows.has(versionKey(run.workflow, run.workflowVersion));
  }

  /**
   * Whether this instance can run `run`'s pinned `workflow@version`: registered here, or routed by
   * convention to a live worker group of the same name (the lookup {@link resumeRunNow} does).
   */
  private async canResolveWorkflow(run: WorkflowRun): Promise<boolean> {
    if (this.isRegisteredHere(run)) return true;
    return this.ensureConventionWorkflow(run.workflow, run.namespace);
  }

  /**
   * A run whose lease this instance holds but whose `workflow@version` nothing here can run (see
   * {@link WorkflowNotRegistered}). Within {@link unregisteredWorkflowGraceMs} of becoming due it is a
   * rolling deploy's skew: the lease is released at once so the pod that still has the version takes
   * the run now, not after the lease expires. Past it, the workflow is gone from the whole fleet (a
   * capable pod would have taken the run long ago): dead-letter it.
   *
   * The age is read off `updatedAt` / `wakeAt`, so every path that would touch either (a recovery
   * count, a re-pend, a hand-off's lease-long `wakeAt`) must call this BEFORE writing — otherwise an
   * orphan never ages.
   *
   * Returns the `dead` result, `null` when the run left its status meanwhile (a lease-free
   * `cancel()`: settled, not ours to touch), or `undefined` when it was left for later.
   */
  private async settleUnregistered(
    listed: WorkflowRun,
    nowMs: number,
  ): Promise<RunResult | null | undefined> {
    // Re-read under the lease: the listing is a snapshot (see recoverIncomplete).
    const run = await this.store.getRun(listed.id);
    if (!run || !UNREGISTERED_DEAD_LETTER_FROM.includes(run.status)) {
      await this.store.releaseRunLock(listed.id, this.instanceId);
      return null;
    }
    const dueSince = Math.max(run.updatedAt.getTime(), run.wakeAt ?? 0);
    if (
      this.unregisteredWorkflowGraceMs === 0 ||
      nowMs - dueSince < this.unregisteredWorkflowGraceMs
    ) {
      await this.store.releaseRunLock(run.id, this.instanceId);
      return undefined;
    }
    const dead = await this.deadLetterLeased(run, [run.status], {
      message: `workflow ${run.workflow}@${run.workflowVersion} is not registered on any live instance (unresumable for over ${this.unregisteredWorkflowGraceMs}ms) — moved to dead-letter`,
      code: 'workflow_not_registered',
    });
    if (dead) console.warn(`[adonis-durable] run ${run.id}: ${dead.error?.message}`);
    return dead;
  }

  /** Log a run skipped for an unregistered workflow — still there, still not progressing. */
  private logUnregisteredSkip(run: WorkflowRun): void {
    console.error(
      `[adonis-durable] could not resume run ${run.id} (${run.workflow}@${run.workflowVersion}); leaving it for another instance or a later tick:`,
      new WorkflowNotRegistered(run.workflow, run.workflowVersion),
    );
  }

  /**
   * Resume every suspended run whose durable timer is due — AND every run parked `blocked` (no
   * capable/compatible worker, design §7.5) whose recovery poll is due. Call periodically (a poller)
   * and on boot. A blocked run re-drives to re-check the live fleet: it dispatches the moment a
   * capable+compatible worker has appeared, else re-parks `blocked` with a fresh `wakeAt`. A run still
   * not due re-suspends cheaply without running new work.
   */
  async resumeDueTimers(nowMs: number = this.clock()): Promise<RunResult[]> {
    // Capped per tick (a backlog drains over several polls) — a store may ignore the cap. Shuffled:
    // every instance loads the same most-overdue batch, and walking it in the same order would have
    // them all contend for the same leases one row at a time.
    const due = shuffle(
      await asHeartbeat(() => this.store.listDueTimers(nowMs, this.namespace, this.timerBatchSize)),
    );
    const blocked = await this.dueBlockedRuns(nowMs);
    if (this.runQueue) return this.handOffDue([...due, ...blocked], nowMs);
    return this.resumeLeased([...due, ...blocked], nowMs);
  }

  /**
   * {@link resumeDueTimers} with a run queue: each due run is claimed here, then woken through the
   * queue, so the instance whose poll found it does not execute every due run itself. The claim (the
   * lease, held while the run's `wakeAt` moves {@link leaseMs} ahead) keeps every other instance's
   * poll from handing it off again meanwhile; a wake lost on the way comes due again then.
   */
  private markClaim(runId: string): void {
    this.claimsInFlight.set(runId, (this.claimsInFlight.get(runId) ?? 0) + 1);
    // Bounded by forgetting: a proof under way then reads a changed count, and locks the ordinary way.
    if (this.claimsMade.size >= 4096) this.claimsMade.clear();
    this.claimsMade.set(runId, (this.claimsMade.get(runId) ?? 0) + 1);
  }

  private unmarkClaim(runId: string): void {
    const left = (this.claimsInFlight.get(runId) ?? 1) - 1;
    if (left > 0) this.claimsInFlight.set(runId, left);
    else this.claimsInFlight.delete(runId);
  }

  /**
   * Whether this instance holds the run's lease for a turn, from the store and by owner. A renewal can land
   * on a claim marked after it was sent, and that claim is about to be released, so any claim begun while
   * the renewal was out, even one already over, leaves it unproved.
   */
  private async proveOwnLease(runId: string, nowMs: number): Promise<boolean> {
    if (this.claimsInFlight.has(runId)) return false;
    const before = this.claimsMade.get(runId);
    const renewed = await this.store.renewRunLock(runId, this.instanceId, nowMs + this.leaseMs);
    return renewed && !this.claimsInFlight.has(runId) && this.claimsMade.get(runId) === before;
  }

  private async handOffDue(runs: WorkflowRun[], nowMs: number): Promise<RunResult[]> {
    if (this.draining) return [];
    const results: RunResult[] = [];
    let next = 0;
    const worker = async (): Promise<void> => {
      for (;;) {
        const run = runs[next];
        next += 1;
        if (!run || this.draining) return;
        // Marked before the lock, so no turn of this instance can take this claim for its own lease.
        this.markClaim(run.id);
        try {
          if (
            !(await this.store.tryLockRun(run.id, this.instanceId, nowMs + this.leaseMs, nowMs))
          ) {
            continue;
          }
          // Checked before the lease-long `wakeAt` below, which would keep the orphan from aging.
          if (!this.isRegisteredHere(run) && !(await this.canResolveWorkflow(run))) {
            const settled = await this.settleUnregistered(run, nowMs);
            if (settled) results.push(settled);
            else if (settled === undefined) this.logUnregisteredSkip(run);
            continue;
          }
          try {
            // The lease-long `wakeAt` keeps the run due if the wake is lost on the way, so a refused
            // wake's request it answers is not needed any more (and would keep it due every poll).
            const claimed = await this.store.updateRunIf(run.id, [run.status], {
              wakeAt: nowMs + this.leaseMs,
              ...(run.wakeRequestedAt !== undefined ? { wakeRequestedAt: undefined } : {}),
            });
            if (!claimed) continue;
            await this.redispatchIfHolderCrashed(run, nowMs);
          } finally {
            await this.store.releaseRunLock(run.id, this.instanceId);
          }
          this.enqueueRun(
            {
              runId: run.id,
              reason: 'wake',
              ...(run.priority !== undefined ? { priority: run.priority } : {}),
            },
            this.namespace,
          );
          results.push({ runId: run.id, status: run.status });
        } catch (error) {
          console.error(
            `[adonis-durable] could not hand off due run ${run.id}; leaving it for another instance or a later tick:`,
            error,
          );
        } finally {
          this.unmarkClaim(run.id);
        }
      }
    };
    await Promise.all(Array.from({ length: Math.min(8, runs.length) }, () => worker()));
    return results;
  }

  /**
   * Lease and execute one run by id — the worker side of dispatch. Acquires the recovery lease (so
   * exactly one instance runs it), then resumes the body. Returns the result, or null if another
   * instance holds the lease or the engine is draining. The default in-process dispatcher calls this;
   * a broker-backed worker calls it per consumed run id.
   */
  async runOne(runId: string): Promise<RunResult | null> {
    if (this.draining) return null;
    return this.leaseAndResume(runId);
  }

  /**
   * Lease and resume a run WITHOUT the {@link runOne} draining guard. The guard's job is to stop
   * picking up NEW work once shutdown began; but an internal handoff ({@link handoffRun}) completing a
   * continue-as-new continuation or a deferred child is finishing work already in flight — the very
   * work {@link drain} is waiting on — so it must run even while draining, exactly as a signal-driven
   * resume ({@link deliverSignal}) already does. Returns null if another instance holds the lease.
   */
  private async leaseAndResume(runId: string, recheck = false): Promise<RunResult | null> {
    const nowMs = this.clock();
    // Lease and read the run in one round trip when the store can (and no turn of it is in flight
    // or leased here): the turn then starts from that read (see `claimedRuns`) instead of reading
    // the run again.
    const leasing = this.leaseAndRead(runId, undefined);
    let loaded: WorkflowRun | null = null;
    let acquired: boolean;
    if (leasing) {
      loaded = await leasing;
      acquired = loaded !== null;
    } else {
      acquired = await this.store.tryLockRun(runId, this.instanceId, nowMs + this.leaseMs, nowMs);
    }
    // Held by a lifecycle publish of the settled run (a retry landing right after its settle): wait
    // for that publish to let go, as a turn does (see lockRunPastLifecyclePublish), then read the run.
    if (!acquired && (await this.lockRunPastLifecyclePublish(runId, this.clock()))) {
      loaded = await this.store.getRun(runId);
      acquired = loaded !== null;
      if (!loaded) await this.store.releaseRunLock(runId, this.instanceId).catch(() => undefined);
    }
    if (!acquired) {
      // A wake (not a start) that lost the lease race may postdate the holder's snapshot.
      if (recheck) this.trackEffect(this.requestWake(runId, undefined));
      return null;
    }
    // resume() checks the namespace and throws NamespaceMismatch when it doesn't match (releasing the
    // lease) — a foreign run leased here is simply skipped rather than run.
    this.lockedForTurn.add(runId);
    const claimed = loaded;
    if (claimed) this.claimedRuns.set(runId, claimed);
    return this.resumeImplicit(runId)
      .finally(() => {
        this.lockedForTurn.delete(runId);
        if (claimed && this.claimedRuns.get(runId) === claimed) this.claimedRuns.delete(runId);
        this.turnHistory.delete(runId);
        this.turnStarted.delete(runId);
      })
      .catch(async (err) => {
        if (err instanceof NamespaceMismatch) return null;
        if (err instanceof WorkflowNotRegistered) {
          const run = await this.store.getRun(runId);
          const settled = run ? await this.settleUnregistered(run, nowMs) : null;
          if (settled !== undefined) return settled;
        }
        throw err;
      });
  }

  /**
   * Re-enqueue a run for a worker to (re-)execute — the dispatch-model **retry**. Sets it back to
   * `pending`, clears any stale lease, and dispatches; a worker resumes it (replaying its checkpoints,
   * re-attempting the failed step). Returns the enqueued state immediately — never runs the body
   * inline — or null if the run is unknown. The dashboard "retry" goes through here so it can't block
   * the HTTP request on workflow execution.
   */
  async requeue(runId: string, _seen?: Set<string>): Promise<RunResult | null> {
    const seen = _seen ?? new Set<string>();
    if (seen.has(runId)) return null;
    if (_seen === undefined && (await this.runHidden(runId))) return null;
    seen.add(runId);
    const run = await this.store.getRun(runId);
    if (!run) return null;
    // A run undoing its saga for a compensating cancel is not retried over: re-pending it would drop
    // the cancel. It ends `cancelled`, and can be requeued from there.
    if (run.status === 'cancelling') return { runId, status: 'cancelling' };
    // A FAILED/DEAD run's replay deterministically re-throws its recorded failures — an exhausted
    // failed checkpoint rethrows, and an awaited child's failure completion rethrows through
    // unwrapCompletion — so "retry" without resetting that state is a no-op that re-fails in
    // milliseconds. Reset the failure state first so replay RE-EXECUTES the failed parts:
    // - a `failed` checkpoint becomes retryable-now (attempts 0, wake immediately, `retryable`
    //   forced back on): the durable-retry machinery re-dispatches it as a fresh first attempt;
    // - an awaited-child `signal:child:` checkpoint holding a FAILURE completion returns to its
    //   live `running` placeholder with its `child:<id>` waiter put back — a separately retried
    //   child's completion (already buffered, or still to come) then resumes this run.
    //   Retry child and parent in either order; signal buffering makes it converge.
    // - the run-level `recoveryAttempts` budget goes back to zero (see the final `updateRun`).
    const resurrecting = run.status === 'failed' || run.status === 'dead';
    if (resurrecting) {
      const isFailureCompletion = (v: unknown): boolean =>
        typeof v === 'object' && v !== null && (v as { ok?: unknown }).ok === false;
      for (const cp of await this.store.listCheckpoints(runId)) {
        // A retry runs the body again, so a failure it handed to an onError handler is retired: kept in
        // the timeline under another name, never followed again, and the handler is not retried. Its
        // `onError:<code>` tag goes too: the tag says how the run ended, and that is being redone.
        const handlerId = handoffHandlerId(runId, cp);
        if (handlerId !== undefined) {
          await this.store.takeSignalWaiter(`child:${handlerId}`);
          await this.store.saveCheckpoint({
            ...cp,
            name: retiredHandoffName(handlerId),
            status: 'completed',
          });
          const tags = run.tags?.filter((t) => !t.startsWith('onError:'));
          if (tags && tags.length !== run.tags?.length) {
            await this.store.updateRun(runId, { tags, updatedAt: new Date() });
            run.tags = tags;
          }
          continue;
        }
        if (cp.status === 'failed') {
          await this.store.saveCheckpoint({
            ...cp,
            attempts: 0,
            wakeAt: this.clock(),
            ...(cp.error ? { error: { ...cp.error, retryable: true } } : {}),
          });
        } else if (
          cp.kind === 'signal' &&
          cp.name.startsWith('signal:child:') &&
          cp.status === 'completed' &&
          isFailureCompletion(cp.output)
        ) {
          // CASCADE: retrying only the parent is useless in a live engine — the reconciler
          // re-delivers the child's still-FAILED terminal state within seconds, re-failing the
          // parent with the same error. Requeue the failed child too so the pair converges:
          // whichever finishes the handshake last (waiter registered vs completion buffered)
          // resumes the parent.
          //
          // Exception: a SUCCESS already buffered on this token (a completed `~retry~` fix of the
          // child — see notifyParent's origin delivery) is the outcome, so re-running the failed
          // origin would be pure waste: settle the checkpoint with it right here.
          const childId = cp.name.slice('signal:child:'.length);
          // Drain-and-restore keeps relative order (a partial take+re-buffer would rotate it).
          const parked: unknown[] = [];
          for (;;) {
            const buffered = await this.store.takeBufferedSignal(`child:${childId}`);
            if (!buffered) break;
            parked.push(buffered.payload);
          }
          const successAt = parked.findIndex(
            (payload) =>
              typeof payload === 'object' &&
              payload !== null &&
              (payload as { ok?: unknown }).ok === true,
          );
          const success = successAt === -1 ? undefined : parked.splice(successAt, 1)[0];
          for (const payload of parked) await this.store.bufferSignal(`child:${childId}`, payload);
          const bufferedSuccess = success !== undefined;
          if (bufferedSuccess) {
            await this.store.saveCheckpoint({ ...cp, output: success });
          } else {
            // Back to a live `running` placeholder. Its waiter goes first: replay reads a
            // placeholder as proof its waiter exists and never re-puts it.
            await this.store.putSignalWaiter({
              token: `child:${childId}`,
              runId,
              seq: cp.seq,
              parallelGroup: cp.parallelGroup,
            });
            await this.store.saveCheckpoint({ ...cp, status: 'running', output: undefined });
          }
          if (!bufferedSuccess) {
            const child = await this.store.getRun(childId);
            if (child && (child.status === 'failed' || child.status === 'dead')) {
              await this.requeue(childId, seen);
            }
          }
        }
      }
    }
    await this.store.releaseRunLock(runId);
    // Explicit `error: undefined` CLEARS the stale failure (the store spreads the patch over the
    // run) — otherwise the dashboard keeps showing the old error while the run is re-executing.
    //
    // RESURRECTING a `failed`/`dead` run also resets `recoveryAttempts`, or the retry is a lie: a run
    // dead-lettered AT `maxRecoveryAttempts` comes back `pending`, and the next `recoverIncomplete`
    // pass that finds it orphaned computes `cap + 1` and kills it again with the same
    // `max_recovery_attempts` error. The budget bounds ONE crash-loop episode; resurrecting a run that
    // came to rest starts a new one. `0`, not `undefined`, so every store writes a real value.
    // Gated on `resurrecting`: requeueing a still-live run is not a resurrection, and zeroing there
    // would let a retry loop keep a crash-looping run alive forever.
    //
    // It also drops a stale singleton admission marker (a terminal settle clears it; this covers a
    // row written before that), so the resurrected run competes for a slot like any waiter.
    //
    // And it clears a remote workflow turn's decision marker (`awaitingDecisionTaskId`): the requeued
    // run dispatches a FRESH turn, so a late decision of the old one must find no marker to match.
    // A run executed again owes its parent a new completion: drop the stamp that says it was delivered.
    const requeuedAt = new Date();
    const kept = resurrecting ? (withoutAdmission(run.tags) ?? run.tags) : run.tags;
    const staleAdmission =
      kept !== run.tags || kept?.includes(CHILD_DELIVERED_TAG)
        ? (kept ?? []).filter((t) => t !== CHILD_DELIVERED_TAG)
        : undefined;
    await this.store.updateRun(runId, {
      status: 'pending',
      error: undefined,
      awaitingDecisionTaskId: undefined,
      ...(resurrecting ? { recoveryAttempts: 0 } : {}),
      ...(staleAdmission ? { tags: staleAdmission } : {}),
      updatedAt: requeuedAt,
    });
    await this.dispatchRun(runId, 'start', { key: pendingKey(requeuedAt), run });
    return { runId, status: 'pending' };
  }

  /**
   * Explicitly re-dispatch every remote step of `runId` stuck `pending` — the OPERATOR escape hatch for
   * a run whose dispatched step job was LOST (worker crashed with no result, or a transport that dropped
   * the job). No automatic recovery re-drives these: a reconcile re-drive re-suspends a still-pending
   * step by design (unless `remoteRedispatchMs` is set), `recoverIncomplete` parks a run with an
   * in-flight `pending` remote step back to `suspended` instead of re-driving it, and `requeue` just
   * replays back to the pending guard. This re-enqueues the same `stepId` so the
   * (idempotent) step re-runs and its result resumes the run. Safe to call on a healthy run — it re-runs
   * only in-flight `pending` remote steps, which are idempotent by the durable contract. Returns the
   * run's current status (with the count re-dispatched), or null if the run is unknown.
   */
  async redispatchPending(runId: string): Promise<(RunResult & { redispatched: number }) | null> {
    const run = await this.store.getRun(runId);
    if (!run || !this.runVisibleNow(run)) return null;
    const pending = (await this.store.listCheckpoints(runId)).filter(
      (cp) => cp.kind === 'remote' && cp.status === 'pending',
    );
    let redispatched = 0;
    for (const cp of pending) {
      if (!cp.stepId) continue;
      const reAttempt = cp.attempts + 1;
      const reEnqueuedAt = new Date();
      await this.store.saveCheckpoint({
        ...cp,
        attempts: reAttempt,
        enqueuedAt: reEnqueuedAt,
        startedAt: reEnqueuedAt,
        finishedAt: reEnqueuedAt,
      });
      await this.dispatchRemoteTask({
        runId,
        seq: cp.seq,
        name: cp.name,
        stepId: cp.stepId,
        group: cp.workerGroup ?? sanitizeQueueToken(cp.name),
        input: cp.input,
        attempt: reAttempt,
        enqueuedAt: reEnqueuedAt,
      });
      redispatched += 1;
    }
    return { runId, status: run.status, redispatched };
  }

  /**
   * **Fix-and-replay**: re-run a run (typically a `dead`/`failed` one) with a corrected `input`, as a
   * fresh run with clean history. It's a NEW run — `newRunId` defaults to `<runId>~retry~<uuid>` — so
   * the original stays inspectable. Returns the new run's id, or null if `runId` is unknown.
   */
  async retryWithInput(
    runId: string,
    input: unknown,
    newRunId?: string,
  ): Promise<{ runId: string } | null> {
    const run = await this.store.getRun(runId);
    if (!run || !this.runVisibleNow(run)) return null;
    const id = newRunId ?? `${runId}~retry~${globalThis.crypto.randomUUID().slice(0, 8)}`;
    // Inherit the original run's namespace so a retry lands in the SAME worker-pool partition (an
    // operator-routed run keeps its pool on retry, rather than falling back to the engine's own),
    // and its tenant (or none).
    await this.start(run.workflow, input, id, {
      tags: run.tags,
      namespace: run.namespace,
      tenantId: run.tenantId ?? null,
      ...(run.tenantKind ? { tenantKind: run.tenantKind } : {}),
    });
    return { runId: id };
  }

  /**
   * Pick up and execute every `pending` run — the poll-based side of dispatch for a worker pod with
   * no broker. Runs enqueued by other pods (or by a caller using a no-op dispatcher) sit `pending`
   * in the store until polled; leasing ensures exactly one pod runs each. Call periodically alongside
   * {@link resumeDueTimers}.
   */
  async runPending(nowMs: number = this.clock()): Promise<RunResult[]> {
    // Oldest-first (FIFO), capped per call so a backlog drains over several polls without one sweep
    // fetching unboundedly. A run not picked up this tick is picked up the next.
    // A store that can claims a batch in one statement (rows another instance is claiming are
    // skipped, not raced for), and the batch runs concurrently, within this engine's run budget.
    const claim = this.store.claimPendingRuns;
    if (claim) {
      if (this.draining) return [];
      const room = Math.min(PENDING_POLL_BATCH, LOCAL_RUN_CONCURRENCY - this.inflight.size);
      if (room <= 0) return [];
      const claimed = await asHeartbeat(() =>
        claim.call(this.store, room, this.instanceId, nowMs + this.leaseMs, nowMs, this.namespace),
      );
      return this.runClaimed(claimed, nowMs);
    }
    const pending = await asHeartbeat(() =>
      this.store.listPendingRuns(PENDING_POLL_BATCH, this.namespace),
    );
    return this.resumeLeased(pending, nowMs);
  }

  /**
   * Run `claimed` (pending runs this instance just leased, read as locked): every turn starts at
   * once, and each re-enters the lease taken for it without reading the run again. A run this
   * instance cannot resume is skipped and logged, as {@link resumeLeased} does; its lease lapses.
   */
  private async runClaimed(claimed: WorkflowRun[], nowMs: number): Promise<RunResult[]> {
    const turns = claimed.map(async (run): Promise<RunResult | undefined> => {
      if (this.draining) {
        // Drain began after the claim: give the lease back; the run stays for another instance.
        await this.store.releaseRunLock(run.id, this.instanceId).catch(() => undefined);
        return undefined;
      }
      this.lockedForTurn.add(run.id);
      this.claimedRuns.set(run.id, run);
      try {
        return await this.resumeImplicit(run.id);
      } catch (error) {
        if (error instanceof NamespaceMismatch) return undefined;
        if (error instanceof WorkflowNotRegistered) {
          const settled = await this.settleUnregistered(run, nowMs).catch(() => undefined);
          if (settled) return settled;
          if (settled !== undefined) return undefined;
        }
        console.error(
          `[adonis-durable] could not resume run ${run.id} (${run.workflow}@${run.workflowVersion}); leaving it for another instance or a later tick:`,
          error,
        );
        return undefined;
      } finally {
        this.lockedForTurn.delete(run.id);
        this.claimedRuns.delete(run.id);
      }
    });
    return (await Promise.all(turns)).filter((r): r is RunResult => r !== undefined);
  }

  /**
   * Resolve once `runId` reaches a settled state — terminal (completed/failed/cancelled/dead) or
   * suspended (handed off to a timer/signal/event). The async counterpart to dispatch: pair it with
   * `start` when a call site needs the outcome — `await start(...); const r = await waitForRun(id)`.
   *
   * Pass `{ terminal: true }` to wait for a strictly TERMINAL state only (completed/failed/cancelled/
   * dead) — a `suspended` run (e.g. one parked on `ctx.sleep`/`ctx.waitForSignal`) does NOT resolve;
   * the wait continues until the run reaches an end state. This is what `BaseWorkflow.start` needs so
   * "I want the result" blocks through a suspension instead of returning early with no output. The
   * default (`terminal` unset/false) resolves on any settled state, suspended included.
   *
   * A `blocked` run (no live worker can take its next dispatch) is NOT settled in either mode: the
   * engine re-drives it as soon as a capable worker appears, so the wait continues. Bound it with
   * `timeoutMs`.
   *
   * The wait wakes on this run's lifecycle events, and also re-reads the run every `pollMs` (default
   * the engine's `waitForRunPollMs`, 250 ms), so it sees a run that settles on another instance even
   * without a control plane. `pollMs: 0` turns the re-read off.
   */
  waitForRun(
    runId: string,
    opts?: { timeoutMs?: number; terminal?: boolean; pollMs?: number },
  ): Promise<RunResult> {
    const isTerminal = (s: RunStatus): boolean =>
      s === 'completed' || s === 'failed' || s === 'cancelled' || s === 'dead';
    // A run `suspended` while it awaits a dispatched remote workflow turn's decision
    // (`awaitingDecisionTaskId` set) is mid-turn, not settled: that suspend is the engine's re-drive
    // marker, not a sleep/signal the body asked for. Keep waiting until the decision lands. A `blocked`
    // run is parked on the fleet, not on anything the body asked for, and is re-driven on its own.
    // A `cancelling` run is still undoing its saga: it settles once it is `cancelled`.
    const isSettled = (run: WorkflowRun): boolean =>
      run.status !== 'cancelling' &&
      (isTerminal(run.status) ||
        (run.status === 'suspended' && run.awaitingDecisionTaskId === undefined));
    const shouldResolve = (run: WorkflowRun): boolean =>
      opts?.terminal ? isTerminal(run.status) : isSettled(run);
    const toResult = (run: WorkflowRun): RunResult => ({
      runId,
      status: run.status,
      output: run.output,
      error: run.error,
    });
    const pollMs = validPollMs(opts?.pollMs) ?? this.waitForRunPollMs;
    return new Promise<RunResult>((resolve, reject) => {
      let done = false;
      let off: () => void = () => {};
      let poller: ReturnType<typeof setInterval> | undefined;
      let reading = false;
      let timer: ReturnType<typeof setTimeout> | undefined;
      const stop = (): void => {
        done = true;
        if (timer) clearTimeout(timer);
        if (poller) clearInterval(poller);
        off();
      };
      if (opts?.timeoutMs != null) {
        timer = setTimeout(() => {
          if (done) return;
          stop();
          reject(new Error(`waitForRun(${runId}) timed out after ${opts.timeoutMs}ms`));
        }, opts.timeoutMs);
      }
      const finish = (run: WorkflowRun): void => {
        if (done) return;
        stop();
        resolve(toResult(run));
      };
      // Swallow a transient store error: the next event or poll re-checks, and the timeout still
      // bounds the wait. Unhandled, one hiccup here was a process-fatal unhandled rejection.
      const read = (): Promise<void> =>
        this.store
          .getRun(runId)
          .then((run) => {
            if (run && shouldResolve(run)) finish(run);
          })
          .catch(() => undefined);
      const check = (): void => {
        if (!done) void read();
      };
      // The poll skips a tick while its previous read is still out, so a slow store never stacks reads.
      const poll = (): void => {
        if (done || reading) return;
        reading = true;
        void read().finally(() => {
          reading = false;
        });
      };
      // React only to this run's settling events (not its every step event), and subscribe BEFORE the
      // initial read so a run that settles in between isn't missed.
      off = this.subscribe((ev) => {
        if (
          ev.runId === runId &&
          (ev.type === 'run.completed' || ev.type === 'run.failed' || ev.type === 'run.suspended')
        ) {
          check();
        }
      });
      // Events only reach this instance for runs it executes (or over a control plane, best-effort):
      // the poll is what sees a run that settles on another pod.
      if (pollMs > 0) {
        poller = setInterval(poll, pollMs);
        (poller as { unref?: () => void }).unref?.();
      }
      check();
    });
  }

  /**
   * Resume each run only if this instance can acquire its recovery lease — so when several
   * replicas recover or poll at once, each run is picked up by exactly one of them.
   *
   * A run this instance cannot resume is SKIPPED (and logged), never allowed to abort the batch: a
   * leased batch is a mixed bag during a rolling deploy (a pod without a run's workflow throws for
   * it by design) and a store hiccup can fail one row, but the rest of the batch is runs it can drive
   * — and every caller is a recovery/poll sweep. The skipped run stays locked only until its lease
   * expires, then another instance (or a later tick) picks it up.
   */
  private async resumeLeased(
    runs: WorkflowRun[],
    nowMs: number = this.clock(),
    onLocked?: (run: WorkflowRun) => Promise<RunResult | undefined>,
  ): Promise<RunResult[]> {
    if (this.draining) return []; // shutting down — don't pick up new runs
    const results: RunResult[] = [];
    // Bounded parallelism: one slow turn (a long local step) must not serialize the other 99 picked
    // up this tick behind it. The lease acquire stays inside each task, so exactly-one-executor is
    // unchanged; 8 concurrent turns is enough to hide one straggler without stampeding the store.
    const CONCURRENCY = 8;
    let next = 0;
    const worker = async (): Promise<void> => {
      for (;;) {
        const run = runs[next];
        next += 1;
        if (!run) return;
        // Re-check per run: a stop requested mid-tick must not lock/start the rest of the backlog.
        if (this.draining) return;
        const acquired = await this.store.tryLockRun(
          run.id,
          this.instanceId,
          nowMs + this.leaseMs,
          nowMs,
        );
        if (!acquired) continue;
        if (this.draining) {
          // Drain began while the lock was being taken. Starting the run now would hand `drain()` work
          // it may already have stopped waiting for, and an exit would strand the lease until expiry.
          // Give the lease back; the run stays for the next instance.
          await this.store.releaseRunLock(run.id, this.instanceId).catch(() => undefined);
          return;
        }
        try {
          await this.redispatchIfHolderCrashed(run, nowMs);
          // A per-run hook (recovery counting / dead-lettering) may settle the run terminally instead.
          const settled = onLocked ? await onLocked(run) : undefined;
          if (!settled) this.lockedForTurn.add(run.id);
          results.push(settled ?? (await this.resumeImplicit(run.id)));
        } catch (error) {
          // A foreign-namespace run is simply not ours (resume released its lease) — skip quietly.
          if (error instanceof NamespaceMismatch) continue;
          if (error instanceof WorkflowNotRegistered) {
            const settled = await this.settleUnregistered(run, nowMs).catch(() => undefined);
            if (settled) results.push(settled);
            if (settled !== undefined) continue;
          }
          // Loud: a skip is not nothing — the run is still there and not progressing, and the reason
          // (a version skew, a store outage) is what tells an operator which.
          console.error(
            `[adonis-durable] could not resume run ${run.id} (${run.workflow}@${run.workflowVersion}); leaving it for another instance or a later tick:`,
            error,
          );
        } finally {
          this.lockedForTurn.delete(run.id);
        }
      }
    };
    await Promise.all(Array.from({ length: Math.min(CONCURRENCY, runs.length) }, () => worker()));
    return results;
  }

  /**
   * Deliver an external signal to the run waiting on `token` and resume it with `payload`.
   * Returns the run result, or null if no run is waiting for that token.
   */
  /**
   * Publish a named event. It does two things, and returns how many runs it touched (the sum):
   *  1. **Resumes** every in-flight run waiting on it via `ctx.waitForEvent(name, { match })` whose
   *     match the payload satisfies (fan-out, vs `signal`'s point-to-point token).
   *  2. **Starts** a fresh run of every workflow registered with `onEvent: [name]`, passing the
   *     payload as input. Idempotent by `evt:<id>:<workflow>` — pass `opts.id` to dedupe redeliveries
   *     of the same logical event (default: a fresh uuid, so each publish triggers once). A workflow
   *     a non-Node worker announces as subscribing to `name` (a Python `on_event=[...]`) is started
   *     the same way, by name, when this engine can reach it (see {@link announcedRemoteSubscribers}).
   *
   * Reliable (buffered) delivery — mirrors `signalWithStart`'s reliability contract, so document it
   * exactly: a publish that resumes ≥1 live waiter, OR routes into an `eventBatch` accumulator /
   * starts ≥1 subscriber, is NOT buffered (fan-out stays live-only). A publish that touches NEITHER
   * buffers ONE copy (via {@link StateStore.bufferEvent}) unless `opts.buffer === false`, so it isn't
   * silently dropped just because nobody was listening yet. That buffered copy is consumed by the
   * FIRST future `ctx.waitForEvent(name, { match })` whose match accepts its payload — point-to-point
   * on redelivery, never by a later-registered onEvent subscriber. Right after buffering, this
   * re-checks `listSignalWaiters` ONCE (sandwich parity with `signal`'s take → buffer → re-check) so a
   * waiter that registers in the sliver between the initial miss and the buffer write is still paired
   * instead of leaving both rows stranded (`waitForEvent`'s post-registration scan is the mirror half).
   */
  async publishEvent(
    name: string,
    payload: unknown,
    opts?: { id?: string; buffer?: boolean },
  ): Promise<number> {
    let touched = 0;
    const waiters = await this.store.listSignalWaiters(eventPrefix(name));
    for (const w of waiters) {
      if (eventMatches(payload, eventMatchOf(w.token))) {
        // With tenancy on, a tenant's event reaches its own runs only.
        if (await this.runHidden(w.runId)) continue;
        await this.asEngine(() => this.signal(w.token, payload));
        touched += 1;
      }
    }
    await this.freshAnnouncedSubscriptions();
    const remote = await this.announcedRemoteSubscribers(name);
    if (this.eventTriggers.get(name)?.size || remote.length > 0) {
      const eventId = opts?.id ?? globalThis.crypto.randomUUID();
      const { reached, failed } = await this.startSubscribers(
        name,
        payload,
        (workflow) => `evt:${eventId}:${workflow}`,
        undefined,
        remote,
      );
      touched += reached.length;
      for (const { workflow, error } of failed) {
        console.warn(`[adonis-durable] event ${name}: subscriber ${workflow} not started:`, error);
      }
    }
    // Nobody received it live (no waiter matched, no subscriber exists/started) — buffer ONE copy
    // unless the caller opted out. `touched > 0` covers BOTH the waiter fan-out and the subscriber loop.
    if (touched > 0 || opts?.buffer === false) return touched;
    // A buffered copy carries no tenant and would reach whichever run waits next, so a publisher
    // scoped to one tenant (or to none) does not buffer: its event reaches live waiters only.
    if (this.tenancy) {
      const mode = this.tenantFilterNow().mode;
      if (mode === 'tenant' || mode === 'tenantless') return touched;
    }
    const bufferedId = globalThis.crypto.randomUUID();
    await this.store.bufferEvent({ name, payload, id: bufferedId, publishedAt: this.clock() });
    // Re-check: a waiter may have registered in the window between the miss above and this buffer
    // write (the events-side mirror of engine.signal's interleaving proof). Only the FIRST
    // late-registered matching waiter matters — only one buffered copy exists.
    const lateWaiters = await this.store.listSignalWaiters(eventPrefix(name));
    const lateWaiter = lateWaiters.find((w) => eventMatches(payload, eventMatchOf(w.token)));
    if (!lateWaiter) return touched;
    if (!(await this.store.removeBufferedEvent(bufferedId))) return touched; // claimed elsewhere already
    // `takeSignalWaiter` is safe here even though it deletes ANY row for the token: an event token
    // embeds this ONE `waitForEvent` call's own `runId#seq` (see eventToken in events.ts), so no other
    // registration could ever share it.
    const waiter = await this.store.takeSignalWaiter(lateWaiter.token);
    if (waiter) {
      const settled = await this.deliverSignal(waiter, payload);
      if (settled) touched += 1;
    }
    // If `waiter` is null, that exact registration resolved itself some other way in the interim (most
    // likely its own timeout deadline) — the buffered copy is already spent, so drop it rather than
    // resuming a run a second time or re-buffering for a THIRD, unrelated waiter to pick up later.
    return touched;
  }

  /**
   * Deliver a signal to an already-known waiter: write its resolving `signal:<token>` checkpoint and
   * resume the run. Shared by {@link signal}'s direct hit and its post-buffer re-check reclaim — both
   * resolve a waiter the exact same way.
   */
  private async deliverSignal(waiter: SignalWaiter, payload: unknown): Promise<RunResult | null> {
    await this.store.saveCheckpoint(
      instantCheckpoint({
        runId: waiter.runId,
        seq: waiter.seq,
        name: `signal:${waiter.token}`,
        kind: 'signal',
        output: payload,
        // Carry the awaiting command's fan group (set when a `ctx.gather_children`/`ctx.all` fan-out
        // registered this waiter) onto the resolving `signal:child:<id>` checkpoint, so the dashboard
        // groups the child fan-out vertically instead of rendering it as a sequential chain. Undefined
        // for an ordinary (non-fan) signal/child await.
        parallelGroup: waiter.parallelGroup,
      }),
    );
    if (await this.fanStillWaiting(waiter, payload)) {
      return { runId: waiter.runId, status: 'suspended' };
    }
    return this.wake(waiter.runId);
  }

  /**
   * The `ctx.all` join barrier: true when `waiter` was one child of a fan (or of one wave of it)
   * whose siblings are still out, so waking the parent now would only replay the fan and re-suspend.
   * Skipping that wake is what keeps a fan of N children at O(N) work instead of N replays of N items.
   *
   * Safe because the LAST sibling to settle always wakes the parent: each child consumes its own
   * waiter before it asks, so whichever asks last sees none left. A failed child of a failFast fan
   * always wakes it. Anything that is not a `ctx.all` waiter, or a store that cannot answer the
   * question cheaply, wakes the parent as before.
   */
  private async fanStillWaiting(waiter: SignalWaiter, payload: unknown): Promise<boolean> {
    if (!this.store.hasSignalWaiter) return false;
    const fan = fanOfWaiter(waiter);
    if (!fan) return false;
    if (fan.failFast && isFailedCompletion(payload)) return false;
    return this.store.hasSignalWaiter(waiter.runId, fan.waiterPrefix);
  }

  /**
   * Re-drive a run that just suspended on awaited children (a `ctx.all` fan or wave, a `ctx.child`)
   * which, by now, have settled.
   *
   * A wake that finds the run's lease held is dropped. So if a child settles while the parent is
   * still executing (the turn that dispatched it, or one woken by an earlier child), that wake is
   * spent, and the turn suspends on a snapshot that predates the child. With the `ctx.all` barrier
   * that wake was the only one the fan would get, and nothing would wake the run until the
   * `reconcileMs` sweep.
   *
   * Runs after the turn released its lease, so any child that settles from here on wakes the run
   * itself. Only re-drives for a group whose checkpoints are all settled, which the next turn is
   * then guaranteed to see, so it cannot loop. A group that still has a waiter is skipped without
   * reading its checkpoints.
   */
  private async redriveSettledChildren(runId: string, fan: FanJoin): Promise<void> {
    for (const wait of fan.waits) {
      if (await this.store.hasSignalWaiter?.(runId, wait.waiterPrefix)) continue;
      const checkpoints = this.store.listCheckpointsByNamePrefix
        ? await this.store.listCheckpointsByNamePrefix(runId, [wait.checkpointPrefix])
        : (await this.store.listCheckpoints(runId)).filter((cp) =>
            cp.name.startsWith(wait.checkpointPrefix),
          );
      const group = checkpoints.filter((cp) => cp.name.startsWith(wait.checkpointPrefix));
      if (group.length > 0 && group.every((cp) => cp.status === 'completed')) {
        await this.resumeImplicit(runId);
        return;
      }
    }
  }

  /**
   * Deliver an external signal to the run waiting on `token`, resume it with `payload`, and return
   * the run result — or null if no run is (or ends up) waiting for it.
   *
   * Race with the waiter side (`waitForSignal`'s check → `putSignalWaiter` → re-check): a waiter can
   * register in the sliver between this method's initial `takeSignalWaiter` miss and its
   * `bufferSignal` write, and the naive old flow (buffer and return) would then leave BOTH a buffered
   * payload and a registered waiter sitting in the store with nothing left to pair them — a lost wake,
   * forever suspended. The interleaving proof: the waiter side does check → put → re-check, this side
   * does take → buffer → re-check; whichever side's SECOND look runs last always observes the other
   * side's write, and the destructive `take*` ops arbitrate so a signal is never delivered twice.
   */
  async signal(token: string, payload: unknown): Promise<RunResult | null> {
    if (await this.signalHidden(token)) return null;
    const waiter = await this.store.takeSignalWaiter(token);
    if (waiter) return this.deliverSignal(waiter, payload);
    // No one was waiting yet — buffer it so the next `waitForSignal(token)` consumes it instead of
    // dropping it (reliable signals; the basis of `signalWithStart`).
    await this.store.bufferSignal(token, payload);
    // Re-check: a waiter may have registered in the window between the miss above and this buffer
    // write (see the interleaving proof above).
    const lateWaiter = await this.store.takeSignalWaiter(token);
    if (!lateWaiter) return null;
    const reclaimed = await this.store.takeBufferedSignal(token);
    if (!reclaimed) {
      // The waiter side won the race to consume the buffer itself (its own checkpoint+resume already
      // delivered the payload) in the sliver between our takeSignalWaiter and takeBufferedSignal just
      // above. We've already (destructively) taken `lateWaiter` off the store, but there is nothing
      // left to deliver — drop it deliberately rather than resuming the run a second time.
      return null;
    }
    return this.deliverSignal(lateWaiter, reclaimed.payload);
  }

  /** Whether a run another tenant owns is the one waiting on `token` (an app-facing signal is dropped). */
  private async signalHidden(token: string): Promise<boolean> {
    if (!this.tenancy) return false;
    const filter = this.tenantFilterNow();
    if (filter.mode === 'system' || filter.mode === 'all') return false;
    const waiters = await this.store.listSignalWaiters(token);
    for (const waiter of waiters) {
      if (waiter.token !== token) continue;
      const run = await this.store.getRun(waiter.runId);
      if (run && !runVisible(filter, run, this.tenancy.nullRows)) return true;
    }
    return false;
  }

  /**
   * Wake the run parked on `token` with `payload`, if there is one; otherwise do nothing — unlike
   * {@link signal}, it never buffers. For a wake-up whose real payload is ALREADY buffered on the
   * token (an entity op, see `Entities.kick`): a run that isn't parked reads that buffer at its next
   * wait, so there is nothing to keep.
   */
  private async wakeSignalWaiter(token: string, payload: unknown): Promise<RunResult | null> {
    const waiter = await this.store.takeSignalWaiter(token);
    return waiter ? this.deliverSignal(waiter, payload) : null;
  }

  /**
   * Ensure a run exists for `runId`, then deliver a signal to it — atomically race-free thanks to
   * signal buffering: if the run is new (or busy / not yet waiting), the signal is buffered and
   * consumed when it reaches `waitForSignal(token)`. The canonical **durable-entity / accumulator**
   * pattern: one long-lived run per key (the `runId`) that loops on `waitForSignal`, fed events by
   * many `signalWithStart` calls. `start` is idempotent by `runId`, so concurrent callers converge on
   * one run. (Use a per-run `token`, e.g. derived from `runId`, so the signal targets this entity.)
   */
  async signalWithStart(
    workflow: WorkflowRef,
    input: unknown,
    runId: string,
    signal: { token: string; payload?: unknown },
    opts?: StartOptions,
  ): Promise<{ runId: string }> {
    // `start` is overloaded per ref kind (class | string); a `WorkflowRef` union fits neither
    // overload, so resolve to the string overload (the engine handles both at runtime).
    await this.start(workflow as string, input, runId, opts); // idempotent: no-op if run exists
    await this.signal(signal.token, signal.payload);
    return { runId };
  }

  /**
   * Report the result of a `ctx.task(name, …)` back to its run (async completion). The external
   * worker that the task dispatched to calls this when done; the run resumes with `result`. Returns
   * null if no run is waiting on the task (e.g. a duplicate/late delivery) — a safe no-op.
   */
  async completeTask(runId: string, name: string, result: unknown): Promise<RunResult | null> {
    if (await this.runHidden(runId)) return null;
    return this.asEngine(() =>
      this.signal(`task:${runId}:${name}`, {
        ok: true,
        value: result,
      } satisfies Completion<unknown>),
    );
  }

  /** Report that a `ctx.task` failed — the run resumes and throws a FatalError at the task. */
  async failTask(runId: string, name: string, error: string): Promise<RunResult | null> {
    if (await this.runHidden(runId)) return null;
    return this.asEngine(() =>
      this.signal(`task:${runId}:${name}`, { ok: false, error } satisfies Completion<never>),
    );
  }

  /**
   * Notify a parent that's waiting on `runId` as a child of its terminal outcome (the `ctx.child`
   * rendezvous). A no-op when no parent is waiting, so `execute()` can call it on every run without
   * knowing about the child feature.
   */
  private notifyParent(runId: string, completion: Completion<unknown>): void {
    // Tracked, not bare fire-and-forget: `signal` can wake a suspended parent, issuing store writes
    // `drain()` must wait for even though the settling child returned already. The child is already
    // persisted terminal, so a lost delivery leaves its parent waiting until the parent's next turn
    // re-derives the completion from the child's run row: hence the retries.
    this.trackEffect(this.deliverToParent(`child:${runId}`, completion, runId));
    // A fix-and-replay run (`<origin>~retry~<hash>`) is standalone, but its SUCCESS is the
    // origin's outcome for all practical purposes: deliver it on the ORIGIN's token too, so a
    // parent that failed on that child and is retried later consumes this success (buffered or
    // live) instead of waiting on a child nobody re-runs. Failures stay retry-only — a failed
    // fix attempt must not poison the origin's token.
    const at = runId.lastIndexOf('~retry~');
    if (at !== -1 && completion.ok) {
      this.trackEffect(this.deliverToParent(`child:${runId.slice(0, at)}`, completion));
    }
  }

  /**
   * {@link signal} a child's completion to its parent, retrying a store error with backoff
   * ({@link PARENT_NOTIFY_ATTEMPTS} tries). A waiter already taken is delivered to directly on a
   * retry, so the completion is not buffered for a waiter that no longer exists.
   */
  private async deliverToParent(
    token: string,
    completion: Completion<unknown>,
    childId?: string,
  ): Promise<void> {
    // The terminal write found no waiter on the token: nothing to take (a waiter registered since is
    // taken by `signal` below, which looks again before it buffers).
    let waiter: SignalWaiter | null | undefined =
      childId !== undefined && this.turnWaiters.get(childId)?.token === false ? null : undefined;
    for (let attempt = 1; ; attempt += 1) {
      try {
        if (waiter === undefined) waiter = await this.store.takeSignalWaiter(token);
        if (waiter) {
          await this.deliverSignal(waiter, completion);
          return;
        }
        // No waiter, and no parent that could consume a buffered copy (a root run): nothing to do.
        if (parentRunIdOf(token.slice(CHILD_TOKEN_PREFIX.length)) === undefined) return;
        // No waiter: the parent may already have settled this child from its run row (see
        // `markChildDelivered`); a buffered copy would then never be consumed.
        const delivered = async () =>
          childId !== undefined &&
          ((await this.store.getRun(childId))?.tags?.includes(CHILD_DELIVERED_TAG) ?? false);
        if (await delivered()) return;
        // Buffer it only for a parent that can still consume it (see childCompletionNeedsBuffer): a
        // root run, a child whose parent is gone, finished for good or already holds the outcome
        // would leave a row nothing ever takes.
        if (
          !(await childCompletionNeedsBuffer(
            this.store,
            token.slice(CHILD_TOKEN_PREFIX.length),
            completion,
          ))
        ) {
          return;
        }
        const resumed = await this.asEngine(() => this.signal(token, completion));
        // The parent may settle the child from its run row between the look above and the buffer
        // write (a join that registers its waiter only now): it then stamped the child first, and the
        // copy just buffered would never be read.
        if (resumed === null && (await delivered())) {
          await this.store.takeBufferedSignal(token);
        }
        return;
      } catch (err) {
        if (err instanceof NamespaceMismatch) return;
        if (attempt >= PARENT_NOTIFY_ATTEMPTS) {
          console.warn(
            `[adonis-durable] failed to deliver child completion on ${token} (the parent recovers on its next turn): ${
              err instanceof Error ? err.message : String(err)
            }`,
          );
          return;
        }
        await new Promise<void>((resolve) => {
          const timer = setTimeout(resolve, PARENT_NOTIFY_BACKOFF_MS * 4 ** (attempt - 1));
          (timer as { unref?: () => void }).unref?.();
        });
      }
    }
  }

  /**
   * Deferred child start shared by the in-process ctx host and the remote `startChild` command.
   * Deferred (microtask) so a fast child can't reentrantly resume a still-suspending parent. A start
   * that THROWS (unregistered/unroutable workflow, input validation, singleton back-pressure, store
   * failure) must NOT be swallowed: the parent is already suspended on `child:<childId>` (the waiter
   * is put BEFORE start on every path), so a silent drop parks it in suspended-forever, invisibly
   * re-attempting on every recovery wake — a misconfigured remote child looks exactly like a healthy
   * long wait. Instead the failure is delivered to that waiter like a failed child (notifyParent):
   * the parent resumes and fails loudly with the cause. For a fire-and-forget `ctx.startChild`
   * (spawn — no waiter) the completion is buffered; a later join by the same id consumes it and
   * correctly observes the failed start.
   */
  private startChildDeferred(
    workflow: string,
    input: unknown,
    childId: string,
    opts?: StartOptions,
  ): void {
    // Tracked handoff (see {@link handoffRun}): the deferral + reentrancy guard are preserved, but the
    // start is now held in `postSettle` so `drain()` waits for the child to enter `inflight` and settle
    // rather than slipping through the gap before the deferred start ran.
    this.handoffRun(
      workflow,
      input,
      childId,
      opts,
      (err: unknown) => {
        const message = err instanceof Error ? err.message : String(err);
        this.notifyParent(childId, {
          ok: false,
          error: `child workflow "${workflow}" failed to start: ${message}`,
        });
      },
      (settled) => this.redeliverSettledChild(childId, settled),
      // Bounded: a fan's starts wait here instead of all hitting the store at once. A start still
      // waiting at shutdown is dropped, not failed: the parent's placeholder remains, and its next
      // turn starts every child that has no run yet.
      this.childStarts,
    );
  }

  /**
   * A child start that found the child already terminal: its completion may never reach the waiter
   * the parent just put (it was buffered before that waiter existed, or lost between the child's
   * terminal write and its notify). Deliver it again, preferring a buffered copy, so the awaiting
   * parent does not need a run lookup per child to notice.
   */
  private async redeliverSettledChild(childId: string, settled: RunResult): Promise<void> {
    const token = `child:${childId}`;
    const buffered = await this.store.takeBufferedSignal(token);
    const completion: unknown = buffered
      ? buffered.payload
      : settled.status === 'completed'
        ? { ok: true, value: settled.output }
        : failedCompletion(settled.error ?? { message: settled.status });
    await this.asEngine(() => this.signal(token, completion));
  }

  /**
   * Cancel a run (e.g. from the dashboard). Returns null if the run does not exist. Pass
   * `{ compensate: true }` to undo the saga first: the suspended run is resumed so its completed
   * steps' compensations run in reverse (visible as `compensate:<step>` events), then it's marked
   * cancelled. Without it, cancellation is immediate (no undo).
   */
  async cancel(runId: string, opts?: { compensate?: boolean }): Promise<RunResult | null> {
    if (await this.runHidden(runId)) return null;
    return this.asEngine(() => this.cancelOnce(runId, opts, true));
  }

  private async cancelOnce(
    runId: string,
    opts: { compensate?: boolean } | undefined,
    mayRetry: boolean,
  ): Promise<RunResult | null> {
    const run = await this.store.getRun(runId);
    if (!run) return null;
    // Terminal runs are IMMUTABLE: cancelling one is a no-op that echoes its current state. That
    // covers EVERY terminal status — `failed` included (a timed-out run is persisted terminal too).
    // It must never rewrite the run (a `failed` run silently becoming `cancelled` loses its real
    // outcome) and must never reach the child cascade below: a finished parent's children can be
    // live, unrelated work — e.g. the next queued chat turn an agent queue already started as a
    // child of the turn that just failed. This also stops the cascade from looping.
    if ((TERMINAL_RUN_STATUSES as readonly string[]).includes(run.status)) {
      return { runId, status: run.status, output: run.output, error: run.error };
    }
    // A compensating cancel is already undoing the saga: a repeat cancel, with or without
    // `compensate`, echoes it. Taking the instant path below would mark it `cancelled` and skip the
    // undo still in flight. Recovery re-drives a `cancelling` run whose undo died.
    if (run.status === 'cancelling') return { runId, status: 'cancelling' };
    // Compensating cancel: resume the run with a cancellation pending — replay re-registers the saga,
    // and at the suspension point execute() runs the undo and marks it cancelled. Run that resume in
    // the BACKGROUND so the caller (e.g. an HTTP request) never blocks on replaying the workflow +
    // compensations. `execute` holds the run's lease, so this can't double-run one a live worker owns
    // (its lease acquire fails and it no-ops); the broadcast tells that worker to abort cooperatively.
    if (opts?.compensate && (run.status === 'suspended' || run.status === 'running')) {
      // DURABLE cancel intent: the persisted `cancelling` status. It survives a crash or a pod
      // handoff (any turn of a `cancelling` run unwinds it, a turn already executing on another pod
      // finds it when its settle loses the status race, and crash recovery re-drives one whose undo
      // died), and shows the dashboard/API that an undo is in progress. Conditional: a run that
      // moved meanwhile (settled, parked) is re-read and cancelled for what it is now.
      const marked = await this.store.updateRunIf(runId, ['suspended', 'running'], {
        status: 'cancelling',
        updatedAt: new Date(),
      });
      if (!marked) {
        if (mayRetry) return this.cancelOnce(runId, opts, false);
        const current = await this.store.getRun(runId);
        return current
          ? { runId, status: current.status, output: current.output, error: current.error }
          : null;
      }
      this.cancelRequested.add(runId);
      if (this.controlPlane) {
        void this.controlPlane
          .publishControl(
            { kind: 'cancel', runId, from: this.instanceId },
            runTarget(run.namespace),
          )
          .catch(() => undefined);
      }
      // Tracked (see {@link trackEffect}): the background resume replays the run and drives its saga
      // compensations to the terminal `cancelled` write. As a bare `queueMicrotask` that whole sequence
      // ran untracked — and because `resume()` only enters `inflight` once it is actually called (a
      // microtask later), `drain()` could observe both registries empty in the gap and return BEFORE the
      // compensation writes, letting them land on a torn-down connection ("Transaction query already
      // complete"). Holding the deferred resume in `postSettle` closes that gap; `resume()` then also
      // tracks its own execution in `inflight`, so the run is briefly in both sets (harmless — the drain
      // loop re-snapshots each iteration). NOT a `handoffRun`: that STARTS a new run via `startCore`;
      // here an EXISTING run is resumed, whose execution already self-tracks — only the pre-call gap
      // needed covering. The one-microtask defer is preserved; the promise is registered synchronously.
      this.trackEffect(
        Promise.resolve().then(() =>
          this.resumeImplicit(runId).then(() => this.notifyCancelled(runId)),
        ),
      );
      await this.cancelChildren(runId, opts);
      return { runId, status: 'cancelling' };
    }
    const error = { message: 'cancelled' };
    // Clears a remote turn's decision marker too: a cancelled run awaits no decision.
    await this.store.updateRun(
      runId,
      this.withLifecycleMarker(run, {
        status: 'cancelled',
        error,
        awaitingDecisionTaskId: undefined,
        updatedAt: new Date(),
      }),
    );
    this.emit({
      type: 'run.failed',
      runId,
      workflow: run.workflow,
      namespace: run.namespace,
      error,
    });
    await this.cancelChildren(runId, opts);
    // A parent awaiting this run as a child learns now, as a failed child, not on its next turn.
    this.notifyParent(runId, failedCompletion(error));
    // Notify local cancel listeners now (a worker on this pod), and broadcast so the instance/worker
    // actually running this run learns of it and can abort cooperatively (the store already records
    // `cancelled`, but a busy worker won't re-read it).
    this.notifyCancelled(runId);
    if (this.controlPlane) {
      void this.controlPlane
        .publishControl({ kind: 'cancel', runId, from: this.instanceId }, runTarget(run.namespace))
        .catch(() => undefined);
    }
    // A cancelled singleton run frees its slot — wake the next gated waiter now (notify-on-release).
    this.trackEffect(this.singletons.wakeNext(run));
    return { runId, status: 'cancelled', error };
  }

  /**
   * Bulk-cancel every run matching a filter — e.g. cancel all `order` runs tagged `vip`, or every run
   * whose `tier` search attribute is `free`. The filter is a {@link RunQuery} (workflow / status / tag
   * / search-attribute predicates), so it reuses the same matching the dashboard list uses. Each match
   * is run through {@link cancel}, so the same plumbing applies per run: child cascade, the optional
   * saga `compensate`, local cancel listeners, and the control-plane broadcast that tells the owning
   * worker to abort. Returns one {@link RunResult} per matched run (already-finished matches report
   * their terminal status — `cancel` is a no-op on them, never clobbering a completed/dead run).
   */
  async cancelWhere(
    filter: Omit<RunQuery, 'page' | 'size'>,
    opts?: { compensate?: boolean },
  ): Promise<RunResult[]> {
    const runs = await this.store.listRuns(filter);
    const results: RunResult[] = [];
    for (const run of runs) {
      const r = await this.cancel(run.id, opts);
      if (r) results.push(r);
    }
    return results;
  }

  /**
   * Cascade cancellation to a run's children — both awaited (`ctx.child`, found via its live
   * `child:<id>` waiter) and fire-and-forget (`ctx.startChild`, found via its `spawn:<id>`
   * checkpoint). Recursive, so a whole subtree is cancelled; the terminal guard in `cancel` stops it
   * at finished / already-cancelled runs (no loops, no re-cancel).
   */
  private async cancelChildren(
    parentRunId: string,
    opts?: { compensate?: boolean },
  ): Promise<void> {
    for (const id of await this.getRunChildren(parentRunId)) {
      await this.asEngine(() => this.cancel(id, opts)).catch(() => undefined);
    }
  }

  /**
   * The ids of the runs a run spawned — both awaited (`ctx.child`) and fire-and-forget
   * (`ctx.startChild`, found via its `spawn:<id>` checkpoint). The canonical parent→children edge,
   * used for both cancellation cascades and the dashboard run-tree.
   *
   * An awaited child is discovered two ways, because the live `child:<id>` waiter only exists WHILE
   * the parent is suspended on it: the waiter resolves and is consumed the moment the child settles,
   * so a completed parent (or a completed awaited child) would otherwise drop out of the tree. The
   * `signal:child:<id>` checkpoint (the placeholder written when the parent first awaits the child,
   * overwritten as completed/failed when it settles) persists across completion, so we read both and
   * dedupe — the edge stays stable for a finished run, not just a live one. A settled `ctx.all`
   * group folded into one `fan:` checkpoint stands for every child in it.
   */
  async getRunChildren(parentRunId: string): Promise<string[]> {
    return runChildrenFromStore(this.store, parentRunId);
  }

  /**
   * Bulk-list current signal waiters by token prefix (`''` for every waiter) — a thin passthrough to
   * the store, exposed so a caller with no store reference of its own (e.g. the dashboard's
   * `storeDashboardEngine` adapter) can do the SAME bulk scan {@link getRunChildren} already does for
   * `child:` waiters, but for `run-waiting.ts`'s `resolveRunWaiting`/`indexWaitersByRun` — naming what
   * a `suspended` run in a list row is parked on (signal/webhook/child/breakpoint) without a per-run
   * timeline fetch.
   */
  listSignalWaiters(prefix: string): Promise<SignalWaiter[]> {
    return this.store.listSignalWaiters(prefix);
  }

  /**
   * Targeted per-run waiter lookup (`run_id IN (...)`) for the dashboard's page-scoped `waiting`
   * stamp. Prefers the store's indexed method; falls back to filtering the full scan for a custom
   * store without it.
   */
  listSignalWaitersByRunIds(runIds: string[]): Promise<SignalWaiter[]> {
    return listSignalWaitersOfRuns(this.store, runIds);
  }

  /**
   * How many runs match `query`: an exact `COUNT` through the store's `countRuns`, or the length of
   * the full listing for a store without one.
   */
  countRuns(query: Omit<RunQuery, 'page' | 'size'>): Promise<number> {
    return countRuns(this.store, withoutBookkeepingRuns(this.tenantScoped(query)));
  }

  /**
   * Every workflow the live fleet can execute in this engine's partition: what workers DECLARE in
   * their descriptors, plus the live routing tokens no descriptor explains (a worker too old to
   * describe itself). Each entry says which kind of evidence it rests on. See
   * {@link workflowDirectory} for why the list is the length it is.
   */
  async announcedWorkflows(): Promise<AnnouncedWorkflow[]> {
    return (await this.workflowDirectory()).workflows;
  }

  /**
   * {@link announcedWorkflows}, plus why it is empty when it is: no transport here can read the fleet
   * (`supported: false`), nothing is live, or workers are live only on OTHER partitions
   * (`otherPartitions`), which otherwise reads exactly like an empty fleet. Two live reads, neither
   * retained: the descriptor advertisement and the heartbeat keyspace. Only the BullMQ transport reads
   * them today.
   */
  async workflowDirectory(): Promise<WorkflowDirectory> {
    const supported = this.pool.introspectsFleet;
    const [descriptors, heartbeats] = supported
      ? await Promise.all([
          this.pool.readAllWorkerDescriptors(),
          this.pool.readAllWorkerHeartbeats(),
        ])
      : [[], []];
    return buildWorkflowDirectory({
      descriptors,
      heartbeats,
      namespace: this.namespace,
      supported,
      sanitize: sanitizeQueueToken,
    });
  }

  /** The worker groups this engine dispatches to: every registered remote workflow's group, plus any
   *  `extra` the caller declares. Local-step groups (a group consumed by in-process `@DurableStep`
   *  workers, e.g. `pipeline`) aren't derivable from registrations — pass them via `extra` so a group
   *  with backlog and ZERO workers is still reported (the alert case has no heartbeat to discover). */
  knownGroups(extra: string[] = []): string[] {
    const groups = new Set<string>(extra);
    for (const def of this.workflows.values()) {
      if (def.remote?.group) groups.add(def.remote.group);
    }
    return [...groups];
  }

  /** Per-group worker health (queue backlog + live worker heartbeats). Covers {@link knownGroups}
   *  (so a registered group with backlog and ZERO workers still reports — the alert case) UNION the
   *  groups discovered from live heartbeats (so a local-step group like `pipeline`, not derivable
   *  from registrations, shows once its workers beat). Empty when no transport can introspect health
   *  (only the BullMQ, queue and db transports implement `groupHealth`). */
  async workerHealth(extra: string[] = []): Promise<GroupHealth[]> {
    const groups = new Set([...this.knownGroups(extra), ...(await this.pool.listWorkerGroups())]);
    // One round per group, in parallel — the dashboard polls this, and each group's health is an
    // independent SCAN + job-count query; serial rounds made /workers latency scale linearly.
    const healths = await Promise.all([...groups].map((group) => this.pool.groupHealth(group)));
    return healths.filter((h): h is GroupHealth => h != null);
  }

  /**
   * Persist a streamed local-step lifecycle event from a remote workflow worker (see
   * {@link WorkflowStepEvent}). A Python `@workflow` runs its `ctx.step`s inline over one turn that
   * can last minutes; the worker streams each step's start/finish so the engine checkpoints it LIVE —
   * a step shows `running` the moment its body begins, then resolves to `completed`/`failed` with its
   * real wall-clock window and sub-process events — instead of every step appearing at once when the
   * turn ends. The turn's final `recordStep` command re-persists the same (runId, seq) checkpoint
   * idempotently, so this is purely additive observability and never changes the run's outcome.
   */
  private async persistStepEvent(event: WorkflowStepEvent): Promise<void> {
    const startedAt = new Date(event.startedAt);
    if (event.phase === 'running') {
      await this.store.saveCheckpoint(
        stepCheckpoint({
          runId: event.runId,
          seq: event.seq,
          name: event.name,
          kind: 'local',
          status: 'running',
          events: event.events,
          attempts: 1,
          enqueuedAt: startedAt,
          startedAt,
          finishedAt: startedAt, // placeholder until the step settles
        }),
      );
      this.emit({
        type: 'step.started',
        runId: event.runId,
        seq: event.seq,
        name: event.name,
        kind: 'local',
      });
      return;
    }
    const failed = event.phase === 'failed';
    await this.store.saveCheckpoint(
      stepCheckpoint({
        runId: event.runId,
        seq: event.seq,
        name: event.name,
        kind: 'local',
        status: failed ? 'failed' : 'completed',
        output: failed ? undefined : event.output,
        error: failed ? event.error : undefined,
        events: event.events,
        attempts: 1,
        enqueuedAt: startedAt,
        startedAt,
        finishedAt: event.finishedAt != null ? new Date(event.finishedAt) : new Date(),
      }),
    );
    this.emit({
      type: failed ? 'step.failed' : 'step.completed',
      runId: event.runId,
      seq: event.seq,
      name: event.name,
      kind: 'local',
      output: failed ? undefined : event.output,
      error: failed ? event.error : undefined,
    });
  }

  /**
   * Announce a local step's body has begun and (when `trackStepStart`) checkpoint it as `running`,
   * so it's visible in flight rather than appearing only on completion. The checkpoint is a
   * placeholder overwritten by {@link completeStep}/{@link failStep}; it never short-circuits replay
   * (only `completed` does), so a crash mid-body just re-runs the step. The `step.started` event
   * fires regardless — the live SSE view sees the start even with persistence off.
   */
  private async startStep(step: StepRecord): Promise<void> {
    const mode = this.trackStepStart;
    if (mode !== false) {
      const marker = (): StepCheckpoint =>
        stepCheckpoint({
          runId: step.runId,
          seq: step.seq,
          name: step.name,
          kind: step.kind,
          status: 'running',
          input: step.input,
          events: step.events,
          attempts: step.attempts,
          workerGroup: step.workerGroup,
          enqueuedAt: step.enqueuedAt,
          startedAt: step.startedAt,
          finishedAt: step.startedAt, // placeholder until the body settles
        });
      if (mode === true) {
        await this.store.saveCheckpoint(marker());
      } else {
        // Deferred: written only when the body is still running after `afterMs`, as an
        // insert-if-absent, so a marker whose timer fires late never overwrites the settled row; the
        // settle waits for an in-flight marker write first.
        const entry: {
          timer: ReturnType<typeof setTimeout> | undefined;
          write: Promise<unknown> | undefined;
        } = { timer: undefined, write: undefined };
        entry.timer = setTimeout(() => {
          entry.timer = undefined;
          const cp = marker();
          entry.write = (
            this.store.insertCheckpointIfAbsent
              ? this.store.insertCheckpointIfAbsent(cp)
              : this.store.saveCheckpoint(cp)
          ).catch(() => undefined);
        }, mode.afterMs);
        (entry.timer as { unref?: () => void }).unref?.();
        let markers = this.runningMarkers.get(step.runId);
        if (!markers) {
          markers = new Map();
          this.runningMarkers.set(step.runId, markers);
        }
        markers.set(step.seq, entry);
      }
    }
    this.emit({
      type: 'step.started',
      runId: step.runId,
      seq: step.seq,
      name: step.name,
      kind: step.kind,
    });
  }

  /** Cancel a local step's deferred `running` marker, or wait for its write if it already began. */
  private async settleRunningMarker(runId: string, seq: number): Promise<void> {
    const markers = this.runningMarkers.get(runId);
    const entry = markers?.get(seq);
    if (!markers || !entry) return;
    markers.delete(seq);
    if (markers.size === 0) this.runningMarkers.delete(runId);
    if (entry.timer !== undefined) clearTimeout(entry.timer);
    if (entry.write) await entry.write;
  }

  /** Cancel the deferred markers still scheduled for `runId`: its turn ended without settling them. */
  private dropRunningMarkers(runId: string): void {
    const markers = this.runningMarkers.get(runId);
    if (!markers) return;
    this.runningMarkers.delete(runId);
    for (const entry of markers.values()) if (entry.timer !== undefined) clearTimeout(entry.timer);
  }

  /** Checkpoint a finished step and announce it — the two things that must always happen together. */
  private async completeStep(step: StepRecord & { output: unknown }): Promise<void> {
    await this.settleRunningMarker(step.runId, step.seq);
    await this.store.saveCheckpoint(
      stepCheckpoint({
        runId: step.runId,
        seq: step.seq,
        name: step.name,
        kind: step.kind,
        status: 'completed',
        input: step.input,
        output: step.output,
        events: step.events,
        attempts: step.attempts,
        workerGroup: step.workerGroup,
        enqueuedAt: step.enqueuedAt,
        startedAt: step.startedAt,
        finishedAt: new Date(),
      }),
    );
    this.emit({
      type: 'step.completed',
      runId: step.runId,
      seq: step.seq,
      name: step.name,
      kind: step.kind,
      output: step.output,
      queueMs: step.startedAt.getTime() - step.enqueuedAt.getTime(),
      durationMs: Date.now() - step.startedAt.getTime(),
    });
  }

  /** Checkpoint a step that failed terminally, so the failure point is visible (not just the run). */
  private async failStep(step: StepRecord & { error: StepError }): Promise<void> {
    await this.settleRunningMarker(step.runId, step.seq);
    await this.store.saveCheckpoint(
      stepCheckpoint({
        runId: step.runId,
        seq: step.seq,
        name: step.name,
        kind: step.kind,
        status: 'failed',
        input: step.input,
        error: step.error,
        events: step.events,
        attempts: step.attempts,
        workerGroup: step.workerGroup,
        enqueuedAt: step.enqueuedAt,
        startedAt: step.startedAt,
        finishedAt: new Date(),
      }),
    );
    this.emit({
      type: 'step.failed',
      runId: step.runId,
      seq: step.seq,
      name: step.name,
      kind: step.kind,
      error: step.error,
      queueMs: step.startedAt.getTime() - step.enqueuedAt.getTime(),
      durationMs: Date.now() - step.startedAt.getTime(),
    });
  }

  /**
   * The durable half of {@link requestWake}: keep the wake's reason, then stamp
   * {@link WorkflowRun.wakeRequestedAt} on the run. `stamped`; `gone` when the run is no longer live
   * (nothing to wake); `failed` when the stamp could not be kept (a schema without the column, a store
   * error). Never rejects.
   */
  private async stampWakeRequest(runId: string, reason: WakeReason): Promise<WakeStamp> {
    try {
      // The reason first, the stamp second: a holder that finds the stamp finds the reason too.
      await this.store
        .bufferEvent({
          name: wakeRequestName(runId),
          payload: reason.generic ? null : { fans: [...reason.fans] },
          id: globalThis.crypto.randomUUID(),
          publishedAt: this.clock(),
        })
        .catch(() => undefined);
      const marked = await this.store.updateRunIf(runId, WAKEABLE_RUN_STATUSES, {
        wakeRequestedAt: this.clock(),
      });
      return marked ? 'stamped' : 'gone';
    } catch {
      return 'failed';
    }
  }

  /**
   * A wake that found the run leased by another instance (its turn is executing) asks for another
   * turn, durably: it stamps {@link WorkflowRun.wakeRequestedAt} on the run. The holder does not let
   * go of the lease while the stamp is there ({@link releaseSuspendedLease}) and runs another turn,
   * which sees what the wake wrote; and a `suspended` run carrying it is due for the timer poll, so
   * the request survives both this instance and the holder going down.
   *
   * The holder may have let go between the refused lease and the stamp: nobody but the timer poll
   * would see it then, so the lease is tried once more here. The in-memory re-check
   * ({@link recheckAfterLease}) runs too, as the fast path when the holder goes down mid-turn; it
   * stops as soon as a turn served the request.
   */
  private async requestWake(
    runId: string,
    lockedUntil: number | undefined,
    reason: WakeReason = { generic: true, fans: new Map() },
    stamping?: Promise<WakeStamp>,
  ): Promise<void> {
    if (!stamping && this.draining) return;
    const stamp = await (stamping ?? this.stampWakeRequest(runId, reason));
    if (stamp === 'failed') {
      // Not kept (a schema without the column, a store error): the in-memory re-check is all there is.
      this.recheckAfterLease(runId, lockedUntil);
      return;
    }
    if (stamp === 'gone') return;
    // The fast path for a holder that went down mid-turn: look again in memory too (it stops once a
    // turn served the request).
    this.recheckAfterLease(runId, lockedUntil, 1, true);
    const nowMs = this.clock();
    if (!(await this.store.tryLockRun(runId, this.instanceId, nowMs + this.leaseMs, nowMs))) return;
    const fresh = await this.store.getRun(runId);
    if (!fresh || !PARKED_RUN_STATUSES.includes(fresh.status)) {
      await this.store.releaseRunLock(runId, this.instanceId);
      return;
    }
    await this.resumeImplicit(runId).catch((err) => {
      if (!(err instanceof NamespaceMismatch)) throw err;
    });
  }

  /**
   * Let go of the lease of a run this instance's turn just suspended ({@link releaseSuspendedLease}),
   * unless a wake refused during the turn asked for another one. A wake whose every kept reason this
   * turn already saw (a step fan's barrier opening for a fan the turn read settled at least that far,
   * or a reason the turn found kept when it started) is spent instead: its reasons are deleted, its
   * stamp cleared, and the lease let go of again. That is the second instance that saw a wave settle
   * at the same moment: the turn holding the lease already ran it. Resolves `false` when another turn
   * is owed.
   */
  private async letGoOfSuspendedTurn(runId: string): Promise<boolean> {
    const served = this.turnServedWakes.get(runId) ?? new Set<string>();
    const settledFans = this.turnSettledFans.get(runId) ?? new Map<number, number>();
    for (let round = 0; round < 5; round += 1) {
      if (await this.releaseSuspendedLease(runId)) {
        if (served.size > 0) this.trackEffect(this.dropWakeReasons(runId, served));
        return true;
      }
      const kept = await this.store.listBufferedEvents(wakeRequestName(runId), WAKE_REQUEST_SCAN);
      const seen = kept.filter((k) => served.has(k.id) || wakeReasonSeen(k.payload, settledFans));
      // No reason kept (an older engine stamped it), or one this turn has not seen: run again.
      if (kept.length === 0 || seen.length < kept.length) return false;
      await Promise.all(seen.map((k) => this.store.removeBufferedEvent(k.id).catch(() => false)));
      await this.store.updateRun(runId, { wakeRequestedAt: undefined });
      // A reason kept after the look above may have had its stamp cleared just now: look again.
      const spent = new Set(seen.map((k) => k.id));
      const later = await this.store.listBufferedEvents(wakeRequestName(runId), WAKE_REQUEST_SCAN);
      if (later.some((k) => !spent.has(k.id) && !wakeReasonSeen(k.payload, settledFans))) {
        await this.store.updateRun(runId, { wakeRequestedAt: this.clock() });
        return false;
      }
    }
    return false;
  }

  /**
   * Let go of the lease of a run this instance's turn just suspended, unless a wake refused during
   * the turn asked for another one ({@link requestWake}): then keep it and resolve `false`, and the
   * caller runs that turn. Through the store's conditional release when it has one; otherwise
   * release, then read the run back and wake it if a request landed meanwhile.
   */
  private async releaseSuspendedLease(runId: string): Promise<boolean> {
    const conditional = this.store.releaseRunLockUnlessWakeRequested;
    if (conditional) return conditional.call(this.store, runId, this.instanceId);
    const before = await this.store.getRun(runId);
    if (before?.wakeRequestedAt !== undefined && before.lockedBy === this.instanceId) return false;
    await this.store.releaseRunLock(runId, this.instanceId);
    const after = await this.store.getRun(runId);
    if (after?.wakeRequestedAt !== undefined) this.trackEffect(this.wake(runId));
    return true;
  }

  /**
   * The in-memory half of a refused wake, for a store that cannot keep the request durably (see
   * {@link requestWake}): look again every {@link LEASE_RECHECK_MAX_MS} at most for as long as the
   * run is leased, whatever its status (a wake that lands mid-turn finds it `running`). Once the lease
   * is free, a run that is `suspended` or `blocked` is woken. A holder that already moved the run on
   * makes this one spare replay that re-parks.
   */
  private recheckAfterLease(
    runId: string,
    lockedUntil: number | undefined,
    attempt = 1,
    stamped = false,
  ): void {
    if (this.draining || this.leaseRetries.has(runId)) return;
    const remaining = Math.max(0, (lockedUntil ?? this.clock()) - this.clock());
    const timer = setTimeout(() => {
      this.leaseRetries.delete(runId);
      this.trackEffect(this.retryDroppedWake(runId, attempt, stamped));
    }, Math.min(remaining, LEASE_RECHECK_MAX_MS) + LEASE_RECHECK_SLACK_MS);
    (timer as { unref?: () => void }).unref?.();
    this.leaseRetries.set(runId, timer);
  }

  private async retryDroppedWake(runId: string, attempt: number, stamped: boolean): Promise<void> {
    if (this.draining) return;
    const run = await this.store.getRun(runId);
    if (!run || isTerminalRun(run.status)) return;
    // A turn that started after the request served it (it cleared the stamp). Only when the request
    // was stamped: a wake whose stamp could not be written has nothing else looking for it.
    if (stamped && run.wakeRequestedAt === undefined) return;
    const nowMs = this.clock();
    // Still leased: the holder's turn is still executing (status `running`), or another wake's turn
    // took it. Look again; giving up here is how a wake that landed mid-turn was lost.
    if (run.lockedUntil !== undefined && run.lockedUntil > nowMs) {
      this.recheckAfterLease(runId, run.lockedUntil, attempt + 1, stamped);
      return;
    }
    // Free, and `pending` (its dispatch or the pending-run poll runs it) or `running` with no lease
    // (a holder that died mid-turn: crash recovery takes it): nothing for a wake to do.
    if (!PARKED_RUN_STATUSES.includes(run.status)) return;
    if (this.runQueue) {
      this.enqueueRun(
        {
          runId,
          reason: 'wake',
          ...(run.priority !== undefined ? { priority: run.priority } : {}),
        },
        this.namespace,
      );
      return;
    }
    if (!(await this.store.tryLockRun(runId, this.instanceId, nowMs + this.leaseMs, nowMs))) return;
    const fresh = await this.store.getRun(runId);
    if (!fresh || !PARKED_RUN_STATUSES.includes(fresh.status)) {
      await this.store.releaseRunLock(runId, this.instanceId);
      return;
    }
    await this.resumeImplicit(runId).catch((err) => {
      if (!(err instanceof NamespaceMismatch)) throw err;
    });
  }

  /**
   * Run a turn with the run's own tenant active, so a resume driven by a timer, a signal or recovery
   * (no request around it) sees the tenant the run was started under, and what the turn starts or
   * dispatches carries it. A run with no tenant runs as before.
   */
  private inRunTenant<T>(run: WorkflowRun, fn: () => Promise<T>): Promise<T> {
    const tenant = runTenantOf(run);
    if (!this.tenancy || !tenant) return fn();
    const tenancy = this.tenancy;
    return engineInternal.run(false, () => tenancy.run(tenant, fn));
  }

  private async execute(run: WorkflowRun, fn: WorkflowFn, allowFailed = false): Promise<RunResult> {
    const registered = this.workflows.get(versionKey(run.workflow, run.workflowVersion));
    // Hold the lease for the WHOLE execution — whatever path got us here (leased sweep, a signal, a
    // remote result, a dashboard action). The leased sweeps already own it; the event-driven paths
    // don't, so acquire it here. If another instance owns it, don't double-run. While we run, renew
    // the lease periodically so a long run keeps it (a crashed worker's lease still expires and is
    // reclaimed by periodic recovery).
    const lockNow = this.clock();
    // The wakes this turn answers: it reads the store after they were recorded.
    const reason = this.wakeReasons.get(run.id) ?? { generic: true, fans: new Map() };
    this.wakeReasons.delete(run.id);
    // `run` may have been read while this instance held only a short claim that is now released, or is
    // about to be. So a re-entry is proved against the store, by owner, never read off the snapshot: a
    // turn holding nothing runs beside whoever locks next.
    const lockedForTurn = this.lockedForTurn.delete(run.id);
    const reentered =
      run.lockedBy === this.instanceId &&
      (run.lockedUntil ?? 0) > lockNow &&
      (lockedForTurn || (await this.proveOwnLease(run.id, lockNow)));
    // With `beginTurn`, the lease and the read under it (and the history) are one round trip.
    const fresh =
      !reentered && this.store.beginTurn
        ? await this.beginTurnFor(run.id, FINISHED_STATUSES)
        : null;
    if (fresh) {
      if (fresh.status === 'failed' && run.status !== 'failed' && !allowFailed) {
        // Failed by another turn since `run` was read: only an explicit retry runs a failed run.
        this.turnHistory.delete(run.id);
        this.turnStarted.delete(run.id);
        await this.store.releaseRunLock(run.id, this.instanceId).catch(() => undefined);
        return { runId: run.id, status: fresh.status, output: fresh.output, error: fresh.error };
      }
      Object.assign(run, fresh);
    } else if (!reentered) {
      if (!(await this.lockRunPastLifecyclePublish(run.id, lockNow))) {
        // Stamped even while draining: the durable request is what keeps a refused wake alive when
        // this instance goes away right after refusing it (drain waits for the write).
        const stamping = this.stampWakeRequest(run.id, reason);
        this.trackEffect(this.requestWake(run.id, run.lockedUntil, reason, stamping));
        const refused: RunResult = { runId: run.id, status: run.status };
        leaseRefused.set(refused, stamping);
        return refused;
      }
      // `run` was read before this lease: the turn runs on the row as it reads once leased, never on
      // that earlier read. A run another instance's turn finished in between is reported, not run
      // again (a failed one is run when this is an explicit retry).
      const current = await this.store.getRun(run.id);
      if (
        !current ||
        (isTerminalRun(current.status) &&
          current.status !== run.status &&
          !(current.status === 'failed' && allowFailed))
      ) {
        await this.store.releaseRunLock(run.id, this.instanceId).catch(() => undefined);
        return {
          runId: run.id,
          status: current?.status ?? 'cancelled',
          output: current?.output,
          error: current?.error,
        };
      }
      Object.assign(run, current);
    }
    // This turn reads the run's checkpoints after this point, so it sees whatever the wakes that
    // asked for it wrote: their request is served. Cleared before the reasons are read, so a request
    // whose reason this misses has its stamp land after the clear (see `requestWake`).
    const served = new Set<string>();
    this.turnServedWakes.set(run.id, served);
    this.turnSettledFans.set(run.id, new Map());
    if (run.wakeRequestedAt !== undefined) {
      // The history `beginTurn` read predates this clear: the turn reads it again after it, so a
      // wake whose stamp the clear erases is in what the turn reads.
      this.turnHistory.delete(run.id);
      await this.store.updateRun(run.id, { wakeRequestedAt: undefined });
      for (const kept of await this.store
        .listBufferedEvents(wakeRequestName(run.id), WAKE_REQUEST_SCAN)
        .catch(() => [])) {
        served.add(kept.id);
      }
    }
    const lease = { handedOff: false };
    this.executionLeases.set(run.id, lease);
    const renew = setInterval(
      () => {
        // A lease this execution gave away on purpose (see releaseTurnLease) is not renewed, and its
        // `false` renew is not a takeover.
        if (lease.handedOff) return;
        // A renew that returns FALSE means the lease was taken over (this turn stalled past expiry
        // and another instance reclaimed the run) — this executor is now a zombie. Fence it: mark
        // the run so its eventual settle degrades to a no-op echo instead of clobbering the new
        // owner's writes. A renew that THROWS (transient store error) is not evidence of takeover,
        // so it stays swallowed — the next interval retries.
        void this.store
          .renewRunLock(run.id, this.instanceId, this.clock() + this.leaseMs)
          .then((renewed) => {
            if (!renewed && !lease.handedOff) this.leaseLostRuns.add(run.id);
          })
          .catch(() => undefined);
      },
      Math.max(50, Math.floor(this.leaseMs / 2)),
    );
    renew.unref?.();
    try {
      // A remote (e.g. Python) workflow is advanced by dispatching workflow tasks, not by running an
      // in-process body — but everything around it (lease, recovery, timers, the resume that lands us
      // here on a step result) is identical, so it branches here under the same lease.
      // A `cancelling` run is a compensating cancel in flight, maybe re-driven by crash recovery or
      // by another pod that never saw the in-memory flag: re-derive the intent from the status, so
      // this turn unwinds the saga and settles `cancelled` at whichever exit it reaches.
      if (run.status === 'cancelling') this.cancelRequested.add(run.id);
      const result = registered?.remote
        ? await this.runRemoteExecution(run, registered)
        : await this.runExecution(run, fn, registered);
      // Notify-on-release: a singleton run that just reached a terminal state freed a slot — wake the
      // next gated waiter(s) now instead of waiting for the ~1s retry timer. Fire-and-forget so it
      // never blocks the settling run; the durable timer is still the cross-instance/crash fallback.
      if (
        registered?.singleton &&
        (result.status === 'completed' ||
          result.status === 'failed' ||
          result.status === 'cancelled' ||
          result.status === 'dead')
      ) {
        this.trackEffect(this.singletons.wakeNext(run));
      }
      // A finished run takes no more turns: the reasons kept for one are spent.
      // None were kept when its terminal write found no wake ever requested and this turn served none.
      if (
        isTerminalRun(result.status) &&
        (this.turnWoken.get(run.id) !== false || served.size > 0)
      ) {
        this.trackEffect(this.dropWakeReasons(run.id));
      }
      return result;
    } finally {
      clearInterval(renew);
      this.leaseLostRuns.delete(run.id);
      if (this.executionLeases.get(run.id) === lease) this.executionLeases.delete(run.id);
      if (this.turnServedWakes.get(run.id) === served) this.turnServedWakes.delete(run.id);
      this.turnSettledFans.delete(run.id);
      this.turnWoken.delete(run.id);
      this.turnWaiters.delete(run.id);
    }
  }

  /** Delete the kept wake reasons of `runId` (all, or the ones in `only`). */
  private async dropWakeReasons(runId: string, only?: ReadonlySet<string>): Promise<void> {
    const kept = await this.store.listBufferedEvents(wakeRequestName(runId), WAKE_REQUEST_SCAN);
    await Promise.all(
      kept
        .filter((k) => !only || only.has(k.id))
        .map((k) => this.store.removeBufferedEvent(k.id).catch(() => false)),
    );
  }

  /**
   * Advance a remote (cross-SDK) workflow one turn: hand its history to the executor (which dispatches
   * a workflow task to the worker and awaits its replay) and apply the decision. Mirrors
   * {@link runExecution}'s settle/suspend; the lease is held by {@link execute}. The result that lands
   * us back here (a remote step finished, a timer fired) goes through `resume` like any TS workflow.
   */
  /**
   * The registered onError routes whose handler workflow nothing can run: not registered on this
   * engine, and no live worker group serves it. Meant for a boot-time warning: a typo in a handler's
   * name would otherwise surface only when the first run fails.
   */
  async unservedOnErrorRoutes(): Promise<{ workflow: string; route: OnErrorRoute }[]> {
    const unserved: { workflow: string; route: OnErrorRoute }[] = [];
    let groups: string[] | undefined;
    for (const registered of this.workflows.values()) {
      for (const route of registered.onError ?? []) {
        if (this.latest.has(route.workflow)) continue;
        groups ??= await this.pool.listWorkerGroups().catch(() => []);
        if (groups.some((g) => g === route.workflow || g.startsWith(`${route.workflow}@`)))
          continue;
        unserved.push({ workflow: registered.name, route });
      }
    }
    return unserved;
  }

  /**
   * The onError routes the live workers on `token` announce for a workflow the engine serves by
   * convention: the one set they agree on, or none when they state none or cannot be read. Workers
   * that announce different sets (a rollout in progress) route nothing, and the run's failure is
   * reported as a `run.unrouted` event. Announcers of another version of the workflow are ignored. The
   * read is cached for {@link ANNOUNCED_ROUTES_TTL_MS}, so a burst of failures costs one read.
   */
  private async announcedRoutes(
    run: WorkflowRun,
    token: string,
    error: StepError,
  ): Promise<OnErrorRoute[] | undefined> {
    const key = `${token}\n${run.workflow}\n${run.workflowVersion}`;
    const now = this.clock();
    let cached = this.announcedRoutesCache.get(key);
    if (!cached || now - cached.at > ANNOUNCED_ROUTES_TTL_MS) {
      const sets = new Map<string, OnErrorRoute[]>();
      for (const announced of aggregateAnnouncements(await this.liveDescriptorsFor(token))) {
        if (announced.name !== run.workflow) continue;
        if (announced.version !== undefined && announced.version !== run.workflowVersion) continue;
        for (const routes of announced.onError) sets.set(JSON.stringify(routes), routes);
      }
      cached = { at: now, sets: [...sets.values()] };
      this.announcedRoutesCache.set(key, cached);
    }
    if (cached.sets.length > 1) {
      this.emit({
        type: 'run.unrouted',
        runId: run.id,
        workflow: run.workflow,
        namespace: run.namespace,
        error,
        reason: `live workers announce ${cached.sets.length} different onError route sets`,
      });
      return undefined;
    }
    return cached.sets[0];
  }

  /** Validate a workflow's {@link OnErrorRoute}s at registration. */
  private checkedRoutes(
    name: string,
    routes: OnErrorRoute[] | undefined,
  ): OnErrorRoute[] | undefined {
    if (!routes?.length) return undefined;
    assertRoutes(name, routes);
    return routes;
  }

  /**
   * Route a failed run to its {@link OnErrorRoute} handler. Starts the handler run and waits for it the
   * way a parent waits for a `ctx.child`: a `child:<handlerId>` waiter plus a `running` placeholder
   * checkpoint carrying the handler's name and input, so the handler's terminal state wakes the run
   * (buffered and reconciled like any child). From then on every execution of the run only follows the
   * handler ({@link followHandoff}); the body never runs again. Undefined when no route matches: the
   * run fails as usual.
   *
   * The placeholder sits past every seq the body used and is left out of {@link remoteHistory}.
   */
  private async routeFailure(
    run: WorkflowRun,
    error: StepError,
  ): Promise<HandoffOutcome | undefined> {
    const registered = this.workflows.get(versionKey(run.workflow, run.workflowVersion));
    const routes = registered?.convention
      ? await this.announcedRoutes(run, conventionGroup(run.workflow, run.namespace), error)
      : registered?.onError;
    const route = routeFor(routes, error);
    if (!route) return undefined;
    const checkpoints = await this.handoffCheckpoints(run.id);
    const live = liveHandoff(run.id, checkpoints);
    if (live) return this.followHandoff(run, live);
    // One handoff per attempt: a retry retires the previous one, so the next sits past it.
    const attempt = checkpoints.length;
    const seq = HANDOFF_SEQ_BASE + attempt;
    const handlerId = onErrorRunId(run.id, attempt);
    const handler = {
      workflow: route.workflow,
      input: { runId: run.id, workflow: run.workflow, input: run.input, error },
    };
    await this.store.putSignalWaiter({ token: `child:${handlerId}`, runId: run.id, seq });
    await this.store.saveCheckpoint({
      ...instantCheckpoint({
        runId: run.id,
        seq,
        name: handoffName(handlerId),
        kind: 'signal',
        status: 'running',
      }),
      input: handler,
    });
    // Tagged, so the runs whose failures were handed off are a filter away in the console.
    const tag = `onError:${route.code ?? '*'}`;
    if (!run.tags?.includes(tag)) {
      const tags = [...(run.tags ?? []), tag];
      await this.store.updateRun(run.id, { tags, updatedAt: new Date() });
      run.tags = tags;
    }
    this.emit({
      type: 'run.routed',
      runId: run.id,
      workflow: run.workflow,
      namespace: run.namespace,
      name: route.workflow,
      error,
    });
    this.startChildDeferred(handler.workflow, handler.input, handlerId, {
      namespace: run.namespace,
    });
    return { kind: 'suspended' };
  }

  /** A run's handoff checkpoints, live and retired: the only ones at {@link HANDOFF_SEQ_BASE} and up. */
  private async handoffCheckpoints(runId: string): Promise<StepCheckpoint[]> {
    const handoffs = await this.store.listCheckpointsByNamePrefix?.(runId, [
      `signal:child:${runId}.onError.`,
      `onError:retried:${runId}.onError.`,
    ]);
    return (handoffs ?? (await this.store.listCheckpoints(runId))).filter(
      (cp) => cp.seq >= HANDOFF_SEQ_BASE,
    );
  }

  /**
   * Where a run that handed its failure off stands: the handler's outcome once it settled (from the
   * wake's checkpoint, or off the handler run when the wake never arrived), else still waiting. Starts
   * the handler if the turn that handed off crashed before its deferred start ran.
   */
  private async followHandoff(run: WorkflowRun, handoff: StepCheckpoint): Promise<HandoffOutcome> {
    if (handoff.status === 'completed') {
      const outcome = handoff.output as Completion<unknown>;
      return outcome.ok
        ? { kind: 'completed', output: outcome.value }
        : { kind: 'failed', error: completionError(outcome) };
    }
    const handlerId = handoffHandlerId(run.id, handoff) as string;
    const handlerRun = await this.store.getRun(handlerId);
    if (handlerRun?.status === 'completed') return { kind: 'completed', output: handlerRun.output };
    if (handlerRun && TERMINAL_RUN_STATUSES.includes(handlerRun.status as TerminalRunStatus)) {
      return {
        kind: 'failed',
        error: handlerRun.error ?? { message: `onError handler ${handlerId} ${handlerRun.status}` },
      };
    }
    if (!handlerRun) {
      const handler = handoff.input as { workflow: string; input: unknown };
      this.startChildDeferred(handler.workflow, handler.input, handlerId, {
        namespace: run.namespace,
      });
    }
    return { kind: 'suspended' };
  }

  /**
   * Apply a terminal/suspended transition once: persist the new run status, emit the matching
   * lifecycle event, and (on completion/failure) wake a waiting parent. Both the TS and remote
   * executors funnel their completed/failed/suspended outcomes through here so a status update can
   * never drift from its event or `notifyParent` call. Does NOT touch the run lock — each executor
   * keeps its own lease handling (the TS executor's `finally`, the remote path's caller).
   */
  private async settleRun(
    run: WorkflowRun,
    outcome: RunOutcome,
    release?: SuspendReleaseAsk,
    terminalRelease?: TerminalReleaseAsk,
  ): Promise<RunResult> {
    // Zombie fence: this turn's lease was lost mid-execution (renew returned false, or drain
    // released it on timeout) — another instance owns and is (re)executing the run. This outcome
    // was computed by a stale executor; report the store's current state instead of writing. The
    // status-CAS below would NOT catch this case: the new owner's run is legitimately back in a
    // settle-eligible status while it executes.
    if (this.leaseLostRuns.has(run.id)) return this.echoCurrentStatus(run.id);
    const updatedAt = new Date();
    // A finished run takes no timer wake.
    if (outcome.kind !== 'suspended') this.disarmTimerWake(run.id);
    if (outcome.kind === 'completed') {
      // This outcome was computed by a turn that started from a possibly-stale run snapshot. If the
      // run reached `cancelled`/`completed`/`dead` WHILE that turn was still executing (e.g. an
      // operator's `cancel`, or `sweepTimeouts`), this now-stale "completed" outcome must not
      // resurrect/clobber it — the conditional write (status still one of SETTLE_ELIGIBLE_STATUSES) is
      // the guard; the database, not a prior JS read, arbitrates. Also clears any error from an
      // earlier failed-then-retried attempt — a completed run is a success.
      const patch = this.withLifecycleMarker(run, {
        status: 'completed',
        output: outcome.output,
        error: undefined,
        updatedAt,
      });
      const applied = await this.writeTerminal(
        run.id,
        SETTLE_ELIGIBLE_STATUSES,
        patch,
        terminalRelease,
      );
      if (!applied) return this.echoCurrentStatus(run.id);
      this.emit({
        type: 'run.completed',
        runId: run.id,
        workflow: run.workflow,
        namespace: run.namespace,
        output: outcome.output,
      });
      this.notifyParent(run.id, { ok: true, value: outcome.output });
      return { runId: run.id, status: 'completed', output: outcome.output };
    }
    if (outcome.kind === 'failed') {
      const handed = await this.routeFailure(run, outcome.error);
      if (handed && handed.kind !== 'failed') {
        return this.settleRun(run, handed, undefined, terminalRelease);
      }
      const error = handed?.error ?? outcome.error;
      // Same race as the `completed` branch above — guard identically. ADDITIONALLY exclude
      // `failed`: a stray resume of an already-failed run (a redelivered signal, the settle-recheck
      // re-drive) replays and deterministically re-fails — re-applying the settle would re-emit
      // `run.failed` and RE-NOTIFY the parent, whose waiter the first notify already consumed, so
      // the duplicate gets BUFFERED as a stale failure that poisons a later retry's rendezvous
      // (observed: a cascade-requeued child's fresh success lost to the stale buffered failure). A
      // legitimate retry always transitions through `pending`/`running` first (requeue flips the
      // status), so it is unaffected.
      const patch = this.withLifecycleMarker(run, {
        status: 'failed',
        error,
        updatedAt,
      });
      const applied = await this.writeTerminal(
        run.id,
        SETTLE_ELIGIBLE_STATUSES.filter((s) => s !== 'failed'),
        patch,
        terminalRelease,
      );
      if (!applied) return this.echoCurrentStatus(run.id);
      this.emit({
        type: 'run.failed',
        runId: run.id,
        workflow: run.workflow,
        namespace: run.namespace,
        error,
      });
      this.notifyParent(run.id, failedCompletion(error));
      return { runId: run.id, status: 'failed', error };
    }
    // This outcome was computed by a turn that started from a possibly-stale run snapshot. If the run
    // was cancelled WHILE that turn was still executing (e.g. `ctx.all`'s failFast cancelling a
    // sibling mid-turn — plain `cancel()` writes `cancelled` directly, without waiting for the target's
    // in-flight turn to notice), this now-stale "suspended" outcome must not resurrect it. The
    // conditional write IS the guard — it subsumes the read-then-write this branch used to do (that
    // was itself a narrower, TOCTOU-prone version of the same check, and only looked for `cancelled`;
    // this now also catches `completed`/`dead` reached via any other path mid-turn).
    // Strictly later than the row this turn read: a parked body is recognized by the exact stamp its
    // suspend wrote (see takeContinuation), so no later settle, by any instance with any clock, may
    // write that same stamp again, even within the same millisecond.
    const stamp = new Date(Math.max(updatedAt.getTime(), run.updatedAt.getTime() + 1));
    let patch = await this.withRunTrace(run, {
      status: 'suspended',
      wakeAt: this.reconcileWakeAt(outcome.wakeAt),
      updatedAt: stamp,
    });
    // A turn's own suspend lets go of its lease and re-checks what it waits on in the same write when
    // the store can (see `StateStore.settleTurn`); `release.done` tells the turn it happened.
    const carries = release !== undefined && this.store.settleTurn !== undefined;
    this.carryingTurns.delete(run.id);
    const held = this.heldSteps.has(run.id) ? await this.takeHeldSteps(run.id, carries) : [];
    if (held.length > 0) {
      // The rows commit before their steps are sent. Until that send is confirmed (the result, or
      // `confirmSends`) they carry a deadline, and the run wakes at it: a process that dies in between
      // leaves a run any instance finds one lease later, and sends the step for (see `callRemote`).
      const deadline = this.clock() + this.leaseMs;
      for (const step of held) step.checkpoint.wakeAt = deadline;
      patch = { ...patch, wakeAt: Math.min(patch.wakeAt ?? deadline, deadline) };
    }
    const combined =
      release && this.store.settleTurn
        ? await this.store.settleTurn(run.id, this.instanceId, SETTLE_ELIGIBLE_STATUSES, patch, {
            ...(held.length > 0 ? { insert: held.map((step) => step.checkpoint) } : {}),
            release: 'unlessWakeRequested',
            ...(release.waitSeqs.length ? { waitSeqs: release.waitSeqs } : {}),
          })
        : undefined;
    const applied = combined
      ? combined.applied
      : await this.store.updateRunIf(run.id, SETTLE_ELIGIBLE_STATUSES, patch);
    if (!applied) return this.echoCurrentStatus(run.id);
    if (combined && release) {
      release.done = combined;
      // A lease given away on purpose: its renewals stop, and a failing one is not a takeover.
      const lease = this.executionLeases.get(run.id);
      if (lease && combined.released) lease.handedOff = true;
      const sent: Promise<void>[] = [];
      for (const step of held) {
        const { seq } = step.checkpoint;
        if (combined.inserted?.includes(seq)) {
          sent.push(
            step.send().then((taken) => {
              // Not taken: its deadline stays, in case the failure is not recorded either.
              if (taken) this.noteUnconfirmedSend(step.checkpoint);
            }),
          );
        }
        // A row this turn did not see is already there: the next turn reads it, now.
        else combined.settledSeqs = [...combined.settledSeqs, seq];
      }
      // The turn ends with its steps on their way, as when each was sent on its own.
      if (sent.length > 0) await Promise.all(sent);
    }
    // A timer this turn parked on: resume when it is due, here, rather than on the next timer poll.
    if (outcome.wakeAt != null) this.armTimerWake(run.id, outcome.wakeAt);
    run.updatedAt = stamp;
    if (this.turnContinuations.has(run.id)) this.suspendStamps.set(run.id, stamp.getTime());
    this.emit({
      type: 'run.suspended',
      runId: run.id,
      workflow: run.workflow,
      namespace: run.namespace,
    });
    return { runId: run.id, status: 'suspended' };
  }

  /**
   * A turn's terminal write: {@link StateStore.updateRunIf}, or, when the turn asked for it
   * (`release`) and the store can, {@link StateStore.settleTurn}: the same write letting go of this
   * instance's lease (`release.released` then says the lease went), and answering whether the run
   * was ever asked for a wake and whether a waiter of its completion exists (the settle's notify skips
   * the lookups the answer makes needless).
   */
  private async writeTerminal(
    runId: string,
    expected: RunStatus[],
    patch: Partial<WorkflowRun>,
    release: TerminalReleaseAsk | undefined,
  ): Promise<boolean> {
    this.carryingTurns.delete(runId);
    if (this.heldSteps.has(runId)) await this.takeHeldSteps(runId, false);
    if (!release || !this.store.settleTurn) return this.store.updateRunIf(runId, expected, patch);
    return this.writeTerminalReleasing(runId, expected, patch, release);
  }

  private async writeTerminalReleasing(
    runId: string,
    expected: RunStatus[],
    patch: Partial<WorkflowRun>,
    release: TerminalReleaseAsk,
  ): Promise<boolean> {
    const done = await (this.store.settleTurn as NonNullable<StateStore['settleTurn']>).call(
      this.store,
      runId,
      this.instanceId,
      expected,
      patch,
      {
        release: 'always',
        waiterProbe: { token: `${CHILD_TOKEN_PREFIX}${runId}`, prefix: runWaitChainPrefix(runId) },
      },
    );
    if (!done.applied) return false;
    if (done.waiters) this.turnWaiters.set(runId, done.waiters);
    if (done.woken !== undefined) this.turnWoken.set(runId, done.woken);
    if (done.released) {
      release.released = true;
      // A lease given away on purpose: its renewals stop, and a failing one is not a takeover.
      const lease = this.executionLeases.get(runId);
      if (lease) lease.handedOff = true;
    }
    return true;
  }

  /**
   * What a run's terminal write found of the waiters its settle notifies (see
   * {@link SettleTurnOptions.waiterProbe}): none means the notify needs no lookup. Kept for the
   * turn that wrote it (cleared when the turn ends).
   */
  private readonly turnWaiters = new Map<string, { token: boolean; prefix: boolean }>();
  /** Whether a run's terminal write found a wake ever requested (see {@link TurnSettle.woken}). */
  private readonly turnWoken = new Map<string, boolean>();

  /**
   * Runs whose terminal write left their lifecycle owed set unresolved (see
   * {@link withLifecycleMarker}): their live publish resolves it whatever the fleet read says by
   * then. An entry whose write did not apply is dropped by the run's next terminal event, and the
   * set is bounded.
   */
  private readonly unresolvedSettles = new Set<string>();

  /**
   * Arm this instance's wake for `runId`, suspended on a timer due at `wakeAt` (replacing any wake it
   * had): when it fires, the run is resumed like any wake (through the run queue when there is one)
   * — the lease arbitrates, and a turn that finds its timer not yet due (or the run moved on) parks
   * again. Only within {@link WorkflowEngineDeps.timerWakeHorizonMs}; later timers are the poll's.
   */
  private armTimerWake(runId: string, wakeAt: number): void {
    // Only on the real clock: a real-time delay means nothing against a custom (test) clock, whose
    // timers stay the poll's.
    if (this.draining || this.timerWakeHorizonMs === 0 || this.customClock) return;
    const delay = wakeAt - this.clock();
    if (delay > this.timerWakeHorizonMs) return;
    this.disarmTimerWake(runId);
    const timer = setTimeout(
      () => {
        this.timerWakes.delete(runId);
        if (this.draining) return;
        if (this.runQueue) {
          this.trackEffect(
            Promise.resolve(this.dispatchRun(runId, 'wake', { lookup: true })).catch(
              () => undefined,
            ),
          );
          return;
        }
        this.trackEffect(
          this.resumeImplicit(runId).then(
            () => undefined,
            () => undefined,
          ),
        );
      },
      // A millisecond past due, so the turn's own clock reads the timer as due.
      Math.max(0, delay) + 1,
    );
    (timer as { unref?: () => void }).unref?.();
    this.timerWakes.set(runId, timer);
  }

  private disarmTimerWake(runId: string): void {
    const timer = this.timerWakes.get(runId);
    if (timer === undefined) return;
    clearTimeout(timer);
    this.timerWakes.delete(runId);
  }

  /**
   * Re-read a run's CURRENT persisted state and report it as a `RunResult` — called when an
   * `updateRunIf` write lost the race (the run reached a terminal state via a different path while
   * this turn's outcome was being computed from a stale snapshot). No emit, no `notifyParent`: the
   * path that actually won the race already did its own emit/notify when it wrote.
   */
  private async echoCurrentStatus(runId: string): Promise<RunResult> {
    const latest = await this.store.getRun(runId);
    // A store only reports `updateRunIf` as non-applied for a row that still exists (the predicate
    // just didn't match its status) OR a row that's gone — the latter isn't reachable via any path
    // this engine takes concurrently with an in-flight turn, but report the safest terminal reading
    // (never a fabricated success) rather than throw out of a settle path.
    return {
      runId,
      status: latest?.status ?? 'cancelled',
      output: latest?.output,
      error: latest?.error,
    };
  }

  /**
   * A wakeAt to persist on a suspend: the natural timer if the turn produced one (a `ctx.sleep`, a
   * remote-step deadline), else the {@link reconcileMs} fallback so an event-waiting run (child/signal/
   * timeout-less remote step) can't be orphaned forever if its wake is lost. `undefined` only when the
   * fallback is disabled (`reconcileMs: 0`). See {@link WorkflowEngineDeps.reconcileMs}.
   */
  private reconcileWakeAt(wakeAt: number | undefined): number | undefined {
    if (wakeAt != null) return wakeAt;
    return this.reconcileMs != null ? this.clock() + this.reconcileMs : undefined;
  }

  /**
   * The result of a turn the singleton gate denied. The store already parked the run `suspended` on
   * its retry timer INSIDE the admission claim (or left it alone, when a concurrent cancel had
   * settled it), so report what is persisted rather than writing over it.
   */
  /**
   * A run's first execution: `pending` -> `running`, resolving whether it moved it (a run cancelled
   * or deleted since it was read did not move). A singleton run not yet admitted is stamped
   * {@link SINGLETON_TRACKED_TAG} in the same write, BEFORE it competes for a slot, so a run this
   * replica is about to admit or deny is never mistaken for a holder admitted by a replica older than
   * 0.51 (see `legacySingletonHolders`).
   */
  private async markStarted(run: WorkflowRun, singleton: boolean): Promise<boolean> {
    const tags = singleton ? withSingletonTracked(run.tags) : run.tags;
    const retag = tags !== run.tags;
    // A compare-and-set on `pending`: the run was read before this turn took it, and a cancel (or a
    // delete) landing in between must not be overwritten with `running`, which would resurrect it.
    const started = await this.store.updateRunIf(run.id, ['pending'], {
      status: 'running',
      ...(retag ? { tags } : {}),
      updatedAt: new Date(),
    });
    if (!started) return false;
    run.status = 'running';
    if (retag) run.tags = tags;
    return true;
  }

  private async singletonWaitResult(run: WorkflowRun): Promise<RunResult> {
    const current = await this.store.getRun(run.id);
    await this.store.releaseRunLock(run.id, this.instanceId);
    if (!current) throw new Error(`run ${run.id} was deleted during singleton admission`);
    if (current.status === 'suspended') {
      this.emit({
        type: 'run.suspended',
        runId: current.id,
        workflow: current.workflow,
        namespace: current.namespace,
      });
    }
    return {
      runId: current.id,
      status: current.status,
      output: current.output,
      error: current.error,
    };
  }

  private async runRemoteExecution(
    run: WorkflowRun,
    registered: RegisteredWorkflow,
  ): Promise<RunResult> {
    const remote = registered.remote as NonNullable<RegisteredWorkflow['remote']>;
    // A compensating cancel (`cancel(id, { compensate: true })`) resumes the run to unwind it. A remote
    // workflow registers no engine-side saga compensations, so the unwind is just the `cancelled`
    // settle — and it must happen even while a dispatched turn is still out (the hold below would
    // otherwise swallow the cancel's resume, and the in-flight turn's decision would carry the run on
    // as if it was never cancelled). The late decision then finds the run cancelled and is dropped.
    if (this.takeCancelIntent(run.id)) return this.compensateAndCancel(run, []);
    // A dispatched turn is still out and within its liveness window: whatever woke the run (a step
    // result, a signal, a wait recheck) must not dispatch a second turn over it — that would supersede
    // the first and drop its decision, re-running whatever local steps that turn ran. Everything such a
    // wake wrote is durable already; the in-flight turn's decision is applied as usual and its suspend
    // rechecks what it waits on (the `reconcileMs` wake is the fallback). Only a LAPSED window (the
    // timer poller, `wakeAt` due) re-drives the turn below.
    if (
      run.status === 'suspended' &&
      run.awaitingDecisionTaskId !== undefined &&
      (run.wakeAt == null || run.wakeAt > this.clock())
    ) {
      await this.releaseTurnLease(run.id);
      return { runId: run.id, status: 'suspended' };
    }
    if (run.status === 'pending') {
      if (!(await this.markStarted(run, registered?.singleton !== undefined))) {
        // No longer `pending` (cancelled or deleted since it was read): nothing to run.
        await this.store.releaseRunLock(run.id, this.instanceId).catch(() => undefined);
        return await this.echoCurrentStatus(run.id);
      }
      this.emit({
        type: 'run.started',
        runId: run.id,
        workflow: run.workflow,
        namespace: run.namespace,
        ...(await this.sourceTraceOf(run)),
      });
    }
    if (registered.singleton && !(await this.singletons.admit(run, registered.singleton))) {
      return this.singletonWaitResult(run);
    }

    // Capability/protocol guard (design §7.5): a remote workflow's turn dispatches a WorkflowTask to
    // its group — if no live worker on that group can run it, park `blocked` before advancing rather
    // than handing the task to the executor to enqueue into a void. Re-checked each turn (recovery).
    const routeToken = registered.convention
      ? conventionGroup(run.workflow, run.namespace)
      : remote.group;
    let routePlan = await this.planRoute(routeToken, registered.requires);
    // As in ensureRoutable: re-read before parking, never park on reused descriptors.
    if (routePlan?.status === 'blocked') {
      routePlan = await this.planRoute(routeToken, registered.requires, true);
    }
    if (routePlan?.status === 'blocked') return this.parkBlocked(run, routePlan);

    const checkpoints = await this.replayCheckpoints(run.id);
    const handoff = liveHandoff(run.id, checkpoints);
    if (handoff) {
      // A run that handed its failure to an onError handler only follows the handler from here on.
      return this.settleRun(run, await this.followHandoff(run, handoff));
    }
    const history = await this.remoteHistory(run.id, checkpoints);
    // The remote body gets the parsed input too, re-parsed here each turn like an inline one. It
    // travels as JSON, so a value JSON can't carry arrives as its JSON form — but coercions and
    // defaults do apply. Only the TASK carries it: `run` (and so the store) keeps the input as sent.
    let turnRun: WorkflowRun;
    try {
      turnRun = registered.inputSchema
        ? { ...run, input: await this.turnInput(run, registered) }
        : run;
    } catch (err) {
      return this.settleRun(run, {
        kind: 'failed',
        error: {
          message: err instanceof Error ? err.message : String(err),
          ...codeAndDetails(err),
        },
      });
    }
    // Broker-backed executors: dispatch the turn and suspend on it. The decision is applied by
    // whichever replica consumes it (completeRemoteDecision), never awaited here.
    if (remote.executor.dispatch) return this.dispatchRemoteTurn(turnRun, registered, history);

    // INLINE advance (an executor that produces the decision in-process): await it under the lease.
    const advance = remote.executor.advance;
    if (!advance) {
      throw new Error(
        `workflow ${run.workflow}@${run.workflowVersion}: its executor implements neither advance nor dispatch`,
      );
    }
    let decision: WorkflowDecision;
    try {
      const silenceMs = this.remoteAdvanceSilenceMs;
      const pending = advance.call(remote.executor, turnRun, history);
      decision =
        silenceMs != null
          ? await this.awaitTurnWithSilence(run.id, pending, silenceMs)
          : await pending;
    } catch (err) {
      // A timed-out advance is not a failure: the decision may have been lost while the work completed.
      // Failing the run would notify its parent of a failure that never happened. Leave it `running`
      // with its lease released, so crash recovery re-drives it (replaying completed steps; bounded by
      // `maxRecoveryAttempts`).
      if (err instanceof RemoteWorkflowTimeout) {
        const reset = await this.store
          .updateRunIf(run.id, ['running', 'suspended'], {
            status: 'running',
            updatedAt: new Date(),
          })
          .catch(() => false);
        await this.releaseTurnLease(run.id);
        // Not reset: the run moved on meanwhile (a compensating cancel made it `cancelling`, or it
        // settled). Report what it is now, not a `running` it no longer reads.
        if (!reset) return this.echoCurrentStatus(run.id);
        return { runId: run.id, status: 'running' };
      }
      const error = {
        message: err instanceof Error ? err.message : String(err),
        stack: err instanceof Error ? err.stack : undefined,
      };
      await this.store.updateRun(
        run.id,
        this.withLifecycleMarker(run, { status: 'failed', error, updatedAt: new Date() }),
      );
      this.emit({
        type: 'run.failed',
        runId: run.id,
        workflow: run.workflow,
        namespace: run.namespace,
        error,
      });
      return { runId: run.id, status: 'failed', error };
    }

    return this.applyDecision(run, decision);
  }

  /**
   * Apply a remote workflow turn's {@link WorkflowDecision}: persist the local steps it ran, then settle
   * (completed/failed/cancelled) or dispatch its blocking ops and suspend (continue). Shared by the
   * INLINE advance path ({@link runRemoteExecution}, under the execution's lease) and the dispatched
   * path ({@link completeRemoteDecision}, which holds the lease itself and has already checked that
   * this is the decision of the turn the run awaits).
   */
  private async applyDecision(run: WorkflowRun, decision: WorkflowDecision): Promise<RunResult> {
    if (decision.status === 'completed') {
      // Persist the local steps THIS turn ran before marking the run done. A workflow that runs
      // straight to completion in a single turn (every step inline, never suspending — e.g. a Python
      // @workflow whose body is a sequence of ctx.step calls) emits ALL its recordStep commands on
      // this terminal turn; without applying them the run shows `completed` with zero recorded steps.
      // Only this turn's NEW steps are present (prior turns' steps replay as `found`, emitting no
      // command), so there's no duplication.
      await this.applyCommands(run, decision.commands);
      return this.settleRun(run, { kind: 'completed', output: decision.output });
    }
    if (decision.status === 'failed') {
      // Same as completed: persist the steps this turn ran — including the failed one (the worker
      // records a failed-step command before raising) — so the dashboard shows WHERE it failed.
      await this.applyCommands(run, decision.commands);
      return this.settleRun(run, {
        kind: 'failed',
        error: decision.error ?? { message: 'workflow failed' },
      });
    }

    if (decision.status === 'cancelled') {
      // The worker bailed at an op boundary because the run was cancelled mid-turn — `cancel` already
      // set status=cancelled, cascaded to children and emitted the lifecycle event. Persist the steps
      // that DID run this turn (partial progress / where it stopped) and reassert `cancelled`
      // (idempotent with `cancel`'s write; preserves the existing error). The point is to NOT resurrect
      // the run to `suspended` or flip it to `failed` — both of which a normal turn result would do.
      await this.applyCommands(run, decision.commands);
      await this.store.updateRun(run.id, { status: 'cancelled', updatedAt: new Date() });
      return { runId: run.id, status: 'cancelled' };
    }

    // continue: persist any local steps the replay ran, dispatch the blocking ops, then suspend. When
    // those resolve (a result lands, a timer fires) `resume` brings us back for the next turn.
    const wakeAt = await this.applyCommands(run, decision.commands, true);
    const suspended = await this.settleRun(run, { kind: 'suspended', wakeAt });
    // The SAME settle-vs-delivery race the local path closes with `recheckWaitSeqs`, on the remote
    // path: a turn is computed from a snapshot, and the calls it declares can all have settled while
    // its decision was in flight — the canonical case being a `gather_calls` fan-out whose last call
    // lands while this turn holds the lease, so its resume no-ops against ours. This settle then
    // parks the run on a `call` that is already complete, and nothing is left to wake it.
    const waitSeqs = decision.commands.filter((cmd) => cmd.kind === 'call').map((cmd) => cmd.seq);
    if (suspended.status === 'suspended' && waitSeqs.length > 0) {
      this.recheckWaitSeqs(run.id, waitSeqs);
    }

    return suspended;
  }

  /**
   * The dispatched-turn path of {@link runRemoteExecution}: SUSPEND, then ENQUEUE. The engine mints a
   * globally unique turn `taskId`, records it on the run as the awaited marker, and releases the lease,
   * all BEFORE the turn is enqueued, so a worker's decision, however fast and on whichever replica it
   * lands, always finds both its marker and a free lease (see {@link completeRemoteDecision}). The
   * deadline is the turn's liveness window ({@link decisionWindowMs}); when it lapses with no decision
   * and no run-scoped heartbeat, the timer poller re-drives the run, which dispatches a fresh turn.
   */
  private async dispatchRemoteTurn(
    run: WorkflowRun,
    registered: RegisteredWorkflow,
    history: HistoryEvent[],
  ): Promise<RunResult> {
    const executor = (registered.remote as NonNullable<RegisteredWorkflow['remote']>).executor;
    const dispatch = executor.dispatch as NonNullable<WorkflowExecutor['dispatch']>;
    // Zombie fence, as settleRun's: a lost lease means another instance owns the run now.
    if (this.leaseLostRuns.has(run.id)) return this.echoCurrentStatus(run.id);
    // Random, not a per-process counter: two replicas re-driving the same run must never mint the same
    // id (the `db` transport dedupes a turn by it, and the marker gates the decision on it).
    const taskId = `${run.id}:wf:${globalThis.crypto.randomUUID()}`;
    const windowMs = this.decisionWindowMs(registered);
    const marked = await this.store.updateRunIf(
      run.id,
      SETTLE_ELIGIBLE_STATUSES,
      await this.withRunTrace(run, {
        status: 'suspended',
        awaitingDecisionTaskId: taskId,
        wakeAt: windowMs != null ? this.clock() + Math.min(windowMs, MAX_BACKOFF_MS) : undefined,
        updatedAt: new Date(),
      }),
    );
    if (!marked) {
      // Cancelled / completed / dead while this turn was being prepared: nothing to dispatch.
      await this.releaseTurnLease(run.id);
      return this.echoCurrentStatus(run.id);
    }
    this.emit({
      type: 'run.suspended',
      runId: run.id,
      workflow: run.workflow,
      namespace: run.namespace,
    });
    await this.releaseTurnLease(run.id);
    try {
      await turnDispatchAls.run(run.id, () => dispatch.call(executor, run, history, taskId));
    } catch (err) {
      return this.failUndispatchedTurn(run, taskId, err);
    }
    return { runId: run.id, status: 'suspended' };
  }

  /**
   * The turn could not be enqueued (the transport cannot carry workflow turns, or the broker refused the
   * write): fail the run, as an advance that throws does — but only while it still awaits THIS turn, so
   * a cancel or a re-drive that landed meanwhile wins.
   */
  private async failUndispatchedTurn(
    run: WorkflowRun,
    taskId: string,
    err: unknown,
  ): Promise<RunResult> {
    const error = {
      message: err instanceof Error ? err.message : String(err),
      stack: err instanceof Error ? err.stack : undefined,
    };
    const current = await this.store.getRun(run.id);
    if (current?.awaitingDecisionTaskId !== taskId) return this.echoCurrentStatus(run.id);
    const failed = await this.store.updateRunIf(
      run.id,
      ['suspended'],
      this.withLifecycleMarker(run, {
        status: 'failed',
        error,
        awaitingDecisionTaskId: undefined,
        wakeAt: undefined,
        updatedAt: new Date(),
      }),
    );
    if (!failed) return this.echoCurrentStatus(run.id);
    this.emit({
      type: 'run.failed',
      runId: run.id,
      workflow: run.workflow,
      namespace: run.namespace,
      error,
    });
    return { runId: run.id, status: 'failed', error };
  }

  /**
   * Give the run lease away mid-execution on purpose: stop the execution's renew loop from renewing it
   * (or reading the release as a takeover), then release it. Owner-scoped, so a lease another instance
   * already holds is left alone.
   */
  private async releaseTurnLease(runId: string): Promise<void> {
    const lease = this.executionLeases.get(runId);
    if (lease) lease.handedOff = true;
    await this.store.releaseRunLock(runId, this.instanceId);
  }

  /**
   * The liveness window of a dispatched turn: the engine's `remoteAdvanceSilenceMs` and the executor's
   * own `decisionTimeoutMs` (a `RemoteWorkflowExecutor`'s `timeoutMs`), the shorter of the two when both
   * are set. `undefined` = no deadline: the run waits for its decision.
   */
  private decisionWindowMs(registered: RegisteredWorkflow | undefined): number | undefined {
    const own = registered?.remote?.executor.decisionTimeoutMs || undefined;
    const silence = this.remoteAdvanceSilenceMs;
    if (own != null && silence != null) return Math.min(own, silence);
    return own ?? silence;
  }

  /**
   * Await an INLINE advance, rejecting with {@link RemoteWorkflowTimeout} once `silenceMs` passes with
   * neither a decision nor a run-scoped heartbeat for `runId`. Each beat rearms the window. The beat
   * hook is registered before this returns, so a beat can't slip in unseen.
   */
  private awaitTurnWithSilence(
    runId: string,
    advance: Promise<WorkflowDecision>,
    silenceMs: number,
  ): Promise<WorkflowDecision> {
    const key = turnBeatKey(runId);
    const windowMs = Math.min(silenceMs, MAX_BACKOFF_MS);
    return new Promise<WorkflowDecision>((resolve, reject) => {
      let timer: ReturnType<typeof setTimeout>;
      const cleanup = () => {
        clearTimeout(timer);
        if (this.heartbeatResets.get(key) === reset) this.heartbeatResets.delete(key);
      };
      const arm = () => {
        timer = setTimeout(() => {
          cleanup();
          reject(new RemoteWorkflowTimeout(runId, silenceMs));
        }, windowMs);
        (timer as { unref?: () => void }).unref?.();
      };
      const reset = () => {
        clearTimeout(timer);
        arm();
      };
      this.heartbeatResets.set(key, reset);
      arm();
      advance.then(
        (decision) => {
          cleanup();
          resolve(decision);
        },
        (err) => {
          cleanup();
          reject(err);
        },
      );
    });
  }

  /** Whether `run` is awaiting exactly `decision`'s turn (and so may still apply it). */
  private awaitsDecision(run: WorkflowRun | null, decision: WorkflowDecision): run is WorkflowRun {
    return (
      run !== null &&
      run.status === 'suspended' &&
      run.awaitingDecisionTaskId !== undefined &&
      run.awaitingDecisionTaskId === decision.taskId
    );
  }

  /**
   * Apply a remote workflow-turn {@link WorkflowDecision} durably, on WHICHEVER replica consumes it: the
   * dispatching replica may be gone, or a point-to-point decisions queue handed the decision to a
   * sibling. The durable twin of {@link completeRemoteResult} for a workflow TURN: look the run up by
   * `decision.runId`, check that it still awaits this `taskId` (a stale, duplicate, foreign or
   * superseded decision is dropped, so a decision applies at most once), lease it, and apply it.
   * Serialized with this replica's own executions of the run through the run gate.
   */
  private async completeRemoteDecision(decision: WorkflowDecision): Promise<void> {
    if (!decision?.runId || !decision.taskId) return;
    const run = await this.store.getRun(decision.runId);
    if (!this.awaitsDecision(run, decision)) return;
    // A scoped engine leaves another pool's runs to that pool (an operator applies everyone's).
    if (
      this.namespace !== undefined &&
      run.namespace !== undefined &&
      run.namespace !== this.namespace
    ) {
      return;
    }
    await this.serializeOnRun(decision.runId, () => this.applyRemoteDecision(decision));
  }

  /**
   * Run `fn` in the run's in-process execution gate (see {@link resumeRun}): after the execution in
   * flight here, before any resume that lands later. A resume already queued (not started) runs first.
   */
  private serializeOnRun(runId: string, fn: () => Promise<void>): Promise<void> {
    let gate = this.runGates.get(runId);
    const prior: Promise<unknown> = gate ? gate.tail.catch(() => undefined) : Promise.resolve();
    const done = prior.then(fn);
    const tail: Promise<RunResult> = done.then(
      () => ({ runId, status: 'suspended' }),
      () => ({ runId, status: 'suspended' }),
    );
    if (!gate) {
      gate = { tail };
      this.runGates.set(runId, gate);
    } else {
      gate.tail = tail;
    }
    this.closeGateAfter(runId, gate, tail);
    this.trackEffect(done);
    return done;
  }

  /** {@link completeRemoteDecision} inside the run gate: lease, re-check, claim the turn, apply. */
  private async applyRemoteDecision(decision: WorkflowDecision): Promise<void> {
    const runId = decision.runId;
    if (!(await this.leaseForDecision(decision))) return;
    const renew = setInterval(
      () => {
        void this.store
          .renewRunLock(runId, this.instanceId, this.clock() + this.leaseMs)
          .then((renewed) => {
            if (!renewed) this.leaseLostRuns.add(runId);
          })
          .catch(() => undefined);
      },
      Math.max(50, Math.floor(this.leaseMs / 2)),
    );
    renew.unref?.();
    try {
      const fresh = await this.store.getRun(runId);
      if (!this.awaitsDecision(fresh, decision)) return;
      // Claim the turn: clear the marker and its deadline, and flip to `running` while the decision is
      // applied. Under the lease the marker cannot move (only a leased dispatch or re-drive rewrites
      // it); the status predicate loses to a lease-free cancel/requeue. If this instance dies
      // mid-apply, the run is a plain `running` orphan that crash recovery re-drives.
      const claimed = await this.store.updateRunIf(runId, ['suspended'], {
        status: 'running',
        awaitingDecisionTaskId: undefined,
        wakeAt: undefined,
        updatedAt: new Date(),
      });
      if (!claimed) return;
      this.decisionDeadlineRearms.delete(runId);
      const run: WorkflowRun = {
        ...fresh,
        status: 'running',
        awaitingDecisionTaskId: undefined,
        wakeAt: undefined,
      };
      const registered =
        this.workflows.get(versionKey(run.workflow, run.workflowVersion)) ??
        this.latest.get(run.workflow);
      const result = await this.applyDecision(run, decision);
      // Notify-on-release, as execute does for a turn it settles.
      if (
        registered?.singleton &&
        (result.status === 'completed' ||
          result.status === 'failed' ||
          result.status === 'cancelled' ||
          result.status === 'dead')
      ) {
        this.trackEffect(this.singletons.wakeNext(run));
      }
    } finally {
      clearInterval(renew);
      this.leaseLostRuns.delete(runId);
      await this.store.releaseRunLock(runId, this.instanceId).catch(() => undefined);
    }
  }

  /**
   * Acquire the run lease to apply `decision`. The dispatcher released it before enqueueing, so this
   * normally succeeds at once; another replica may still hold it briefly (its wake found the turn in
   * flight and is releasing), so retry until the lease frees, the run stops awaiting this turn, or one
   * lease window passes (a crashed holder's lease expires within it). A lease THIS instance holds is
   * reused: we are inside the run gate, so no execution of it is running here.
   */
  private async leaseForDecision(decision: WorkflowDecision): Promise<boolean> {
    const runId = decision.runId;
    // Real time, not `this.clock`: a test clock may stand still.
    const giveUpAt = Date.now() + this.leaseMs + 1_000;
    let delayMs = 10;
    for (;;) {
      const run = await this.store.getRun(runId);
      if (!this.awaitsDecision(run, decision)) return false;
      const now = this.clock();
      if (run.lockedBy === this.instanceId && (run.lockedUntil ?? 0) > now) return true;
      if (await this.store.tryLockRun(runId, this.instanceId, now + this.leaseMs, now)) return true;
      if (Date.now() >= giveUpAt) {
        console.warn(
          `[adonis-durable] could not lease run ${runId} to apply the decision of turn ${decision.taskId}; the turn's liveness window re-drives it`,
        );
        return false;
      }
      await new Promise((r) => setTimeout(r, delayMs));
      delayMs = Math.min(delayMs * 2, 250);
    }
  }

  /**
   * A run-scoped heartbeat for a run awaiting a dispatched turn's decision: push its re-drive deadline
   * (`wakeAt`) forward so a worker still replaying the turn is not re-driven. The durable counterpart
   * of an inline advance's in-memory rearm, and the run-scoped sibling of {@link rearmStepLease}.
   *
   * Throttled the same way: a renewal buys at most one window, so it is only worth a write once the
   * window is half spent. A beat that finds more than half of it left writes nothing and records the
   * half-spent mark, so later beats skip even the read until then. That bounds the cost at one read and
   * one write per half window per awaited turn, whatever the beat cadence. The mark is in memory only
   * (cold on another replica, which re-derives the same answer from the run's `wakeAt`). Best-effort:
   * it runs inside the transport's serial beat handler, so a store error is swallowed, and the mark only
   * moves after a write commits, so the next beat retries.
   */
  private async rearmDecisionDeadline(runId: string): Promise<void> {
    // No window anywhere: nothing ever re-drives a turn, so there is no deadline to defend.
    if (!runId || (this.remoteAdvanceSilenceMs == null && !this.anyDecisionTimeout)) return;
    const now = this.clock();
    const lookAgainAt = this.decisionDeadlineRearms.get(runId);
    if (lookAgainAt !== undefined && now < lookAgainAt) return;
    try {
      const run = await this.store.getRun(runId);
      if (run?.status !== 'suspended' || run.awaitingDecisionTaskId === undefined) {
        this.decisionDeadlineRearms.delete(runId);
        return;
      }
      const windowMs = this.decisionWindowMs(
        this.workflows.get(versionKey(run.workflow, run.workflowVersion)) ??
          this.latest.get(run.workflow),
      );
      if (windowMs == null) return;
      const halfWindow = Math.ceil(windowMs / 2);
      if (run.wakeAt != null && run.wakeAt > now + halfWindow) {
        this.decisionDeadlineRearms.set(runId, run.wakeAt - halfWindow);
        return;
      }
      const renewed = now + Math.min(windowMs, MAX_BACKOFF_MS);
      // Only while the same turn is still awaited: a decision applied (or a re-drive) meanwhile wins.
      const applied = await this.store.updateRunIf(runId, ['suspended'], {
        wakeAt: renewed,
        updatedAt: new Date(),
      });
      if (!applied) return;
      if (this.decisionDeadlineRearms.size > 1024) this.decisionDeadlineRearms.clear();
      this.decisionDeadlineRearms.set(runId, renewed - halfWindow);
    } catch {
      // Best-effort liveness: a store blip costs one skipped renewal, never the beat loop.
    }
  }

  /**
   * A polyglot workflow's re-emitted `call` whose checkpoint already exists: decide whether the step is
   * still out for delivery, or whether its dispatch was LOST and has to be re-driven. Returns the
   * deadline to park the run on (so the next decision lands exactly when it's due), or `undefined` when
   * there is nothing to wait for.
   *
   * WHY THIS EXISTS. A worker process killed mid-step (an OOM kill, exit 137 — a pod's memory ceiling,
   * not a bug in anyone's code) takes its in-flight job with it, and the transport cannot always put it
   * back: the `bullmq` transport's terminal-failure bridge (`worker.on('failed')`) only exists inside a
   * JS consumer, so a first-class Python fleet (see `docs/python.mdx`) has none; the `queue` transport's
   * reclaim sweep gives up past `maxStalledCount`, and never runs at all on an adapter without
   * `recoverStalledJobs`. NOTHING then settles the checkpoint. It stays `pending` — "out for delivery" —
   * and the `applyCommands` idempotency guard, which exists so a `ctx.gather_calls` fan-out doesn't
   * double-dispatch its still-in-flight siblings on every partial resume, skips it on every later turn.
   * The run wakes on the reconcile sweep, dispatches a turn, has the call re-emitted, skips it again,
   * and sleeps. Forever — `pending`, `attempts = 1`, `wakeAt` NULL.
   *
   * THE POLICY (mirrors {@link callRemote}'s `ctx.step` self-heal, which this path silently did not
   * share — so `remoteRedispatchMs` simply did not apply to a fan-out):
   *  - a SETTLED checkpoint always wins: a step that completed just before the crash is never re-run;
   *  - `remoteRedispatchMs` unset (the default) keeps the by-design "re-suspend, never re-dispatch";
   *  - otherwise the pending checkpoint carries a LEASE in `wakeAt` — a result or a step heartbeat
   *    ({@link rearmStepLease}) renews it, so a live worker still holding the step is never
   *    double-dispatched — and only a LAPSED lease re-dispatches, bounded by `remoteRedispatchMax`;
   *  - past the bound the step is failed `remote_step_lost` and the failure enters the run's history
   *    (see {@link remoteHistory}), so the workflow's own error path surfaces it on the next turn
   *    instead of the engine looping. The run is parked to wake immediately for exactly that turn.
   */
  private async redriveLostCall(run: WorkflowRun, cp: StepCheckpoint): Promise<number | undefined> {
    // Settled (or a non-remote seq): the checkpoint is the truth, nothing to re-drive.
    if (cp.kind !== 'remote' || cp.status !== 'pending') return undefined;
    if (this.remoteRedispatchMs == null) return undefined;
    // First sight of this pending step under the self-heal: stamp its lease (clock-space, persisted,
    // stable across replays and crashes) and park the run on it.
    if (cp.wakeAt == null) {
      const lease = this.clock() + this.remoteRedispatchMs;
      await this.store.saveCheckpoint({ ...cp, wakeAt: lease });
      return this.stepLeaseWakeAt(lease);
    }
    if (this.clock() < cp.wakeAt) return this.stepLeaseWakeAt(cp.wakeAt);
    // The lease lapsed with no result and no heartbeat: the dispatch is presumed lost.
    if (cp.attempts >= this.remoteRedispatchMax) {
      const error = {
        message: `remote step "${cp.name}" lost — no result after ${cp.attempts} dispatch(es)`,
        code: 'remote_step_lost',
        retryable: false,
      };
      const now = new Date();
      await this.store.saveCheckpoint({
        ...cp,
        status: 'failed',
        error,
        wakeAt: undefined,
        finishedAt: now,
        events: [...(cp.events ?? []), lostStepEvent(this.clock(), cp.attempts, 'lost')],
      });
      this.emit({
        type: 'step.failed',
        runId: run.id,
        seq: cp.seq,
        name: cp.name,
        kind: 'remote',
        error,
      });
      // Wake now: the failure is in history, so the very next turn's replay raises it inside the
      // gather and the run settles on the workflow's own error path.
      return this.clock();
    }
    const attempts = cp.attempts + 1;
    const lease = this.clock() + this.remoteRedispatchMs;
    const at = new Date();
    await this.store.saveCheckpoint({
      ...cp,
      attempts,
      wakeAt: lease,
      // The re-dispatch restarts the step's wall-clock window; the old one measured a worker that died.
      enqueuedAt: at,
      startedAt: at,
      finishedAt: at,
      // Observability: the step's own trail says WHY it ran again — a lost worker, not a failure retry.
      events: [...(cp.events ?? []), lostStepEvent(this.clock(), attempts, 'redispatched')],
    });
    await this.dispatchRemoteTask({
      runId: run.id,
      seq: cp.seq,
      name: cp.name,
      stepId: cp.stepId ?? stepId(run.id, cp.seq),
      group: cp.workerGroup ?? tenantGroup(sanitizeQueueToken(cp.name), run.namespace),
      input: cp.input,
      attempt: attempts,
    });
    this.emit({
      type: 'step.started',
      runId: run.id,
      seq: cp.seq,
      name: cp.name,
      kind: 'remote',
      redispatched: true,
    });
    return this.stepLeaseWakeAt(lease);
  }

  /**
   * The run `wakeAt` a step lease should park on: the lease itself, but never LATER than the
   * {@link reconcileMs} safety net would have woken the run anyway. A long lease (a fan-out step that
   * legitimately runs for half an hour) must not stretch the orphan sweep's cadence for this run — an
   * early wake just re-parks on the un-lapsed lease, which is cheap and convergent.
   */
  private stepLeaseWakeAt(lease: number): number {
    const reconcile = this.reconcileMs;
    return reconcile == null ? lease : Math.min(lease, this.clock() + reconcile);
  }

  /** Earliest clock time a step's lease is worth LOOKING at again (`stepId` → clock ms) — the read
   *  throttle for {@link rearmStepLease}, the sibling of {@link heartbeatPersists}. */
  private readonly stepLeaseRearms = new Map<string, number>();

  /**
   * {@link stepLeaseRearms} for the steps of a fan this instance sent, by run: one entry per sent
   * block of consecutive seqs instead of one per step, since they share the lease stamped at send.
   */
  private readonly fanLeaseRearms = new Map<
    string,
    Array<{ from: number; to: number; lookAgainAt: number }>
  >();

  private noteFanLease(runId: string, seqs: number[], lease: number): void {
    if (this.remoteRedispatchMs == null || seqs.length === 0) return;
    let from = seqs[0] as number;
    let to = from;
    for (const seq of seqs) {
      if (seq < from) from = seq;
      if (seq > to) to = seq;
    }
    // A gap would cover steps sent earlier, under an older lease.
    if (to - from + 1 !== seqs.length) return;
    if (this.fanLeaseRearms.size > 1024) this.fanLeaseRearms.clear();
    const blocks = this.fanLeaseRearms.get(runId) ?? [];
    blocks.push({ from, to, lookAgainAt: lease - Math.ceil(this.remoteRedispatchMs / 2) });
    this.fanLeaseRearms.set(runId, blocks);
  }

  private fanLeaseLookAgainAt(runId: string, seq: number, now: number): number | undefined {
    const blocks = this.fanLeaseRearms.get(runId);
    if (!blocks) return undefined;
    const live = blocks.filter((b) => now < b.lookAgainAt);
    if (live.length === 0) this.fanLeaseRearms.delete(runId);
    else if (live.length < blocks.length) this.fanLeaseRearms.set(runId, live);
    return live.find((b) => seq >= b.from && seq <= b.to)?.lookAgainAt;
  }

  /**
   * A step-scoped heartbeat for a durably-suspended remote step: push its LEASE forward so a worker
   * that is still working on it is never presumed dead and double-dispatched. The durable counterpart
   * of the in-memory `heartbeatResets` rearm (which only exists on the instance that dispatched a
   * `timeoutMs` step). No-op unless the lost-dispatch self-heal is on — without `remoteRedispatchMs`
   * nothing ever re-dispatches, so there is no lease to defend.
   *
   * THROTTLED, for the same reason {@link persistHeartbeat} is: beats arrive every few seconds from a
   * hot batch loop, and defending a lease must not turn into a per-beat SELECT + UPDATE storm. The
   * throttle is the lease itself rather than a fixed interval — a renewal is only WORTH a write once
   * the window is half spent, because it buys at most one window either way. So:
   *  - a beat that finds more than half the window still on the clock writes nothing, and records the
   *    half-spent mark so subsequent beats skip even the `getCheckpoint` READ until then;
   *  - a beat at or past the half-spent mark renews, leaving a full half-window of headroom — the
   *    lease can never lapse under a worker whose beats are anywhere near their normal cadence.
   *
   * That bounds the cost at ONE read + ONE write per half `remoteRedispatchMs` per in-flight step
   * (with a 30-minute window: two writes an hour), independent of beat frequency. The in-memory mark
   * is a pure optimisation — cold on a fresh instance, or on the one that didn't dispatch the step —
   * and the durable half-spent check re-derives the same answer from the checkpoint, so nothing
   * depends on it surviving. Bounded at {@link THROTTLE_MAP_CAP} entries, oldest first: a rare extra
   * read, never a leak.
   *
   * NEVER REJECTS. This runs on the transport's SERIAL heartbeat handler, so a store hiccup thrown out
   * of here would take the whole fleet's beat loop with it — and every lease would then lapse at once,
   * a far worse failure than the write storm the throttle removes. So the entire rearm is best-effort,
   * exactly like {@link persistHeartbeat}: a missed renewal costs at most one re-drive of a step that
   * is idempotent by contract, and because the in-memory mark is advanced only AFTER a successful
   * write, the very next beat retries the renewal rather than waiting out a window.
   */
  private async rearmStepLease(runId: string, seq: number): Promise<void> {
    if (this.remoteRedispatchMs == null) return;
    try {
      await this.renewStepLease(runId, seq);
    } catch {
      /* best-effort: a failed renewal must not break the transport's serial heartbeat loop */
    }
  }

  /** {@link rearmStepLease}'s body — every durable read/write of the lease renewal, so the caller's one
   *  guard covers all of them (the read, the checkpoint write, and the run's wake carry-forward). */
  private async renewStepLease(runId: string, seq: number): Promise<void> {
    if (this.remoteRedispatchMs == null) return;
    const id = stepId(runId, seq);
    const now = this.clock();
    const lookAgainAt = this.stepLeaseRearms.get(id) ?? this.fanLeaseLookAgainAt(runId, seq, now);
    if (lookAgainAt !== undefined && now < lookAgainAt) return;
    const cp = await this.store.getCheckpoint(runId, seq);
    if (cp?.kind !== 'remote' || cp.status !== 'pending') {
      // Settled (or gone): stop tracking it, so a long-lived worker's stale beats don't keep the entry.
      this.stepLeaseRearms.delete(id);
      return;
    }
    const halfWindow = Math.ceil(this.remoteRedispatchMs / 2);
    // More than half the window left: nothing to buy, and nothing to look at until it is half spent.
    if (cp.wakeAt != null && cp.wakeAt > now + halfWindow) {
      setBounded(this.stepLeaseRearms, id, cp.wakeAt - halfWindow);
      return;
    }
    const renewed = now + this.remoteRedispatchMs;
    const previous = cp.wakeAt;
    // Conditional, never a blind write of the row read above: another instance may have settled the
    // step (its result) or re-dispatched it (new `attempts` and deadline) since, and writing `cp`
    // back would undo either — a `completed` step back to `pending`, the step run a second time.
    const wrote = this.store.renewCheckpointLease
      ? await this.store.renewCheckpointLease(runId, seq, previous, renewed)
      : await this.savePendingCheckpoint({ ...cp, wakeAt: renewed });
    if (!wrote) {
      // The step moved on under us: nothing of ours to defend, and the next beat re-reads it.
      this.stepLeaseRearms.delete(id);
      return;
    }
    setBounded(this.stepLeaseRearms, id, renewed - halfWindow);
    // If the run is parked EXACTLY on this step's old lease, carry its wake forward too — otherwise a
    // beating worker costs one wasted turn per renewal window. Only on an exact match: any other
    // `wakeAt` belongs to some other timer (a sleep, a sibling's shorter lease) and moving it would
    // delay that instead. Failing HERE (after the checkpoint write landed) is harmless: the run wakes
    // on the old lease, finds it un-lapsed, and re-parks on the renewed one.
    if (previous == null) return;
    const run = await this.store.getRun(runId);
    if (run?.status === 'suspended' && run.wakeAt === previous) {
      await this.store.updateRun(runId, { wakeAt: renewed, updatedAt: new Date() });
    }
  }

  /** The run's resolved durable ops as replay inputs: completed/failed steps + elapsed timers. */
  private async remoteHistory(runId: string, listed?: StepCheckpoint[]): Promise<HistoryEvent[]> {
    const checkpoints = listed ?? (await this.store.listCheckpoints(runId));
    const kindOf: Record<StepKind, HistoryEvent['kind']> = {
      remote: 'call',
      local: 'step',
      sleep: 'timer',
      signal: 'signal',
    };
    const events: HistoryEvent[] = [];
    for (const cp of checkpoints) {
      if (cp.status === 'completed' || cp.status === 'failed') {
        // A child run resolves THROUGH the signal machinery (a `child:<id>` waiter notified on the
        // child's terminal state), so its checkpoint is kind `signal` with a `signal:child:` name and
        // a Completion payload. Surface it as a `child` event with the value/error unwrapped.
        // onError handoffs sit past every op a body can reach; no replay is told about them.
        if (cp.seq >= HANDOFF_SEQ_BASE) continue;
        if (cp.kind === 'signal' && cp.name.startsWith('signal:child:')) {
          const completion = cp.output as Completion<unknown> | undefined;
          events.push({
            seq: cp.seq,
            kind: 'child',
            output: completion?.ok ? completion.value : undefined,
            error: completion && completion.ok === false ? completionError(completion) : undefined,
          });
          continue;
        }
        events.push({
          seq: cp.seq,
          kind: kindOf[cp.kind] ?? 'step',
          // A signal checkpoint's name is the internal `signal:<token>`, not the workflow-level signal
          // name the replay used — omit it so the replay matches on seq + kind (its determinism anchor).
          name: cp.kind === 'signal' ? undefined : cp.name,
          output: cp.status === 'completed' ? cp.output : undefined,
          error: cp.status === 'failed' ? cp.error : undefined,
        });
      } else if (cp.kind === 'sleep' && cp.wakeAt != null && cp.wakeAt <= this.clock()) {
        // a still-`pending` sleep whose deadline has passed reads as a resolved timer on replay.
        events.push({ seq: cp.seq, kind: 'timer', name: cp.name });
      }
    }
    return events.sort((a, b) => a.seq - b.seq);
  }

  /** Apply a turn's commands: persist recorded local steps, dispatch remote calls, schedule timers.
   *  Returns the earliest timer deadline to suspend on (or undefined — suspended on a result).
   *
   *  `redriveLost` is set only by the `continue` path: a turn that PARKS on its blocking ops is the one
   *  that may find a re-emitted `call` whose dispatch was lost and needs re-driving (see
   *  {@link redriveLostCall}). A terminal turn (completed/failed/cancelled) applies its commands only to
   *  record what already ran, and must never dispatch anything new. */
  private async applyCommands(
    run: WorkflowRun,
    commands: WorkflowCommand[],
    redriveLost = false,
  ): Promise<number | undefined> {
    let wakeAt: number | undefined;
    for (const cmd of commands) {
      const at = new Date();
      const id = stepId(run.id, cmd.seq);
      if (cmd.kind === 'recordStep') {
        // Prefer the step's real wall-clock window + sub-process events (carried by the command, and
        // already streamed live via persistStepEvent) so the checkpoint shows a true duration and its
        // p-process trail — not a 0ms placeholder. Fall back to apply-time for older workers.
        const startedAt = cmd.startedAt != null ? new Date(cmd.startedAt) : at;
        const finishedAt = cmd.finishedAt != null ? new Date(cmd.finishedAt) : at;
        await this.store.saveCheckpoint(
          stepCheckpoint({
            runId: run.id,
            seq: cmd.seq,
            name: cmd.name,
            kind: 'local',
            status: cmd.error ? 'failed' : 'completed',
            output: cmd.output,
            error: cmd.error,
            events: cmd.events,
            attempts: 1,
            enqueuedAt: startedAt,
            startedAt,
            finishedAt,
          }),
        );
        this.emit({
          type: cmd.error ? 'step.failed' : 'step.completed',
          runId: run.id,
          seq: cmd.seq,
          name: cmd.name,
          kind: 'local',
          output: cmd.output,
          error: cmd.error,
        });
      } else if (cmd.kind === 'call') {
        // Idempotency (load-bearing for `ctx.gather_calls`): a fan-out re-emits its still-pending
        // `call` commands on every PARTIAL resume (a sibling settled, but not all). Without this guard
        // each re-emit would re-persist + re-dispatch an already-in-flight (or already-completed) step,
        // double-dispatching the worker and resetting attempts. So if a checkpoint for (run.id, seq)
        // already exists — pending OR terminal — skip the save + dispatch entirely; its result lands
        // independently via the remote-result path (keyed by seq, so concurrent calls never clobber).
        // Mirrors the `startChild` `getRun(childId)` guard below.
        //
        // What that guard must NOT do is treat "a checkpoint exists" as "somebody is still going to
        // deliver it". A dispatched job can be LOST — the worker was killed mid-step, so the job died
        // with the process and no result will ever come — and the checkpoint still reads `pending`.
        // Skipping such a command on every later turn is how a fan-out orphans its run (see
        // {@link redriveLostCall}, which owns that decision; a settled checkpoint always wins).
        const existing = await this.store.getCheckpoint(run.id, cmd.seq);
        if (existing) {
          const leaseAt = redriveLost ? await this.redriveLostCall(run, existing) : undefined;
          if (leaseAt != null) wakeAt = wakeAt == null ? leaseAt : Math.min(wakeAt, leaseAt);
          continue;
        }
        // Route this cross-SDK-worker `call` by the SAME name-based token a native `ctx.step`
        // dispatches with (and a worker subscribes to per handler name), so a decision-driven remote
        // step and an in-process one land on the identical queue. The command's own `group` is not a
        // routing input; the run's namespace is, so a tenant's fan-out stays on the tenant's pool.
        const callToken = tenantGroup(sanitizeQueueToken(cmd.name), run.namespace);
        // The dispatched step's LEASE: when the lost-dispatch self-heal is on (`remoteRedispatchMs`),
        // stamp the deadline by which a result — or a step heartbeat renewing it — must have landed,
        // and suspend the run ON it, so the re-drive lands when it's due instead of waiting for the
        // reconcile sweep. Unset (the default) leaves `wakeAt` NULL exactly as before.
        const lease =
          this.remoteRedispatchMs == null ? undefined : this.clock() + this.remoteRedispatchMs;
        await this.store.saveCheckpoint(
          stepCheckpoint({
            runId: run.id,
            seq: cmd.seq,
            name: cmd.name,
            kind: 'remote',
            status: 'pending',
            input: cmd.input,
            attempts: 1,
            wakeAt: lease,
            workerGroup: callToken,
            enqueuedAt: at,
            startedAt: at,
            finishedAt: at,
            // A `ctx.gather_calls([...])` fan-out stamps every dispatched `call` in the fan with the
            // same group, so the dashboard renders the remote steps as one parallel fan (parity with
            // the gathered `recordStep`/`startChild` tags). Undefined for a lone sequential `ctx.step`.
            parallelGroup: cmd.parallelGroup,
          }),
        );
        await this.pool.dispatch(
          {
            runId: run.id,
            seq: cmd.seq,
            name: cmd.name,
            stepId: id,
            group: callToken,
            input: cmd.input,
            traceparent: this.traceparent?.(),
            context: this.context?.(),
            attempt: 1,
          },
          undefined,
        );
        this.emit({
          type: 'step.started',
          runId: run.id,
          seq: cmd.seq,
          name: cmd.name,
          kind: 'remote',
        });
        if (lease != null) {
          const leaseWake = this.stepLeaseWakeAt(lease);
          wakeAt = wakeAt == null ? leaseWake : Math.min(wakeAt, leaseWake);
        }
      } else if (cmd.kind === 'sleep') {
        const deadline = this.clock() + cmd.ms;
        await this.store.saveCheckpoint(
          stepCheckpoint({
            runId: run.id,
            seq: cmd.seq,
            name: `sleep:${cmd.seq}`,
            kind: 'sleep',
            status: 'pending',
            attempts: 1,
            wakeAt: deadline,
            enqueuedAt: at,
            startedAt: at,
            finishedAt: at,
          }),
        );
        wakeAt = wakeAt == null ? deadline : Math.min(wakeAt, deadline);
      } else if (cmd.kind === 'waitSignal') {
        // Park on a signal: register a waiter at this seq so engine.signal(token) lands the resolving
        // `signal` checkpoint here and resumes the run. The token is the signal name, so an external
        // engine.signal(name, payload) delivers it. If the signal was already delivered (buffered
        // before the workflow reached this point — e.g. signalWithStart), resolve it now and re-drive
        // on a macrotask, AFTER this turn suspends and frees the run lock (a re-entrant resume bails).
        const deliverBuffered = async (payload: unknown): Promise<void> => {
          await this.store.saveCheckpoint(
            instantCheckpoint({
              runId: run.id,
              seq: cmd.seq,
              name: `signal:${cmd.signal}`,
              kind: 'signal',
              output: payload,
            }),
          );
          setTimeout(() => void this.resumeImplicit(run.id).catch(() => undefined), 0);
        };
        const buffered = await this.store.takeBufferedSignal(cmd.signal);
        if (buffered) {
          await deliverBuffered(buffered.payload);
        } else {
          // Same reorder as the in-process ctx.waitForSignal: register on a miss, then re-check once
          // more before suspending — closing the lost-wake window where a signal races in between the
          // miss above and the registration below (see the interleaving proof at engine.signal).
          await this.store.putSignalWaiter({ token: cmd.signal, runId: run.id, seq: cmd.seq });
          const lateBuffered = await this.store.takeBufferedSignal(cmd.signal);
          if (lateBuffered) {
            // Resolved it ourselves — remove OUR OWN row via the exact match (not
            // takeSignalWaiter(cmd.signal), which deletes ANY row for this token and could steal a
            // different run's waiter that has since claimed the same token).
            await this.store.removeSignalWaiter({ token: cmd.signal, runId: run.id, seq: cmd.seq });
            await deliverBuffered(lateBuffered.payload);
          }
        }
      } else if (cmd.kind === 'startChild') {
        // Start a child run and await it (the worker's ctx.start_child suspends until the child's
        // result is in history). Mirror the in-process `ctx.child`: register a `child:<id>` waiter at
        // this seq — the child notifies it on its terminal state (engine.notifyParent) — then start the
        // child once, deferred so a fast child can't reentrantly resume this still-suspending parent,
        // and id-idempotent so replay/recovery never double-starts it.
        const childId = `${run.id}.child.${cmd.seq}`;
        await this.store.putSignalWaiter({
          token: `child:${childId}`,
          runId: run.id,
          seq: cmd.seq,
          // A `ctx.gather_children`/`ctx.all` fan-out stamps every `startChild` in the fan with the same
          // group. Thread it onto the waiter so the child's terminal `signal:child:<id>` checkpoint
          // (written by engine.signal when the child notifies the parent) carries the group and the
          // dashboard renders the fan as one parallel group. Undefined for a lone (non-fan) child.
          parallelGroup: cmd.parallelGroup,
        });
        // Lost-wake guard (mirrors the in-process `ctx.child`/`ctx.all`): the child may have ALREADY
        // finished while no waiter was registered — consume its buffered completion, or re-derive the
        // completion from the child's own terminal run row when even the buffer was lost (crash
        // between the child's terminal write and its parent notify). Without this the re-registered
        // waiter waits forever on a signal that already fired.
        const deliverChild = async (payload: unknown): Promise<void> => {
          await this.store.removeSignalWaiter({
            token: `child:${childId}`,
            runId: run.id,
            seq: cmd.seq,
          });
          await this.store.saveCheckpoint(
            instantCheckpoint({
              runId: run.id,
              seq: cmd.seq,
              name: `signal:child:${childId}`,
              kind: 'signal',
              output: payload,
              parallelGroup: cmd.parallelGroup,
            }),
          );
          // Re-drive on a macrotask, AFTER this turn suspends and frees the run lock (same reorder
          // as the buffered `waitSignal` delivery above).
          setTimeout(() => void this.resumeImplicit(run.id).catch(() => undefined), 0);
        };
        const bufferedChild = await this.store.takeBufferedSignal(`child:${childId}`);
        if (bufferedChild) {
          await deliverChild(bufferedChild.payload);
        } else {
          const child = await this.store.getRun(childId);
          if (!child) {
            // Same inheritance rule as the in-process `ctx.child` path: the child belongs to the run
            // that spawned it, not to whichever engine happened to advance that run.
            this.startChildDeferred(cmd.workflow, cmd.input, childId, { namespace: run.namespace });
          } else if (
            child.status === 'completed' ||
            child.status === 'failed' ||
            child.status === 'cancelled' ||
            child.status === 'dead'
          ) {
            await markChildDelivered(this.store, child);
            await deliverChild(
              child.status === 'completed'
                ? { ok: true, value: child.output }
                : failedCompletion(child.error ?? { message: child.status }),
            );
          }
        }
      } else {
        throw new Error(
          `remote workflow command '${(cmd as { kind: string }).kind}' is not supported yet`,
        );
      }
    }
    return wakeAt;
  }

  /**
   * Whether a compensating cancel is pending for this run, consuming the in-memory flag. The flag is
   * set by `cancel()` on this pod, and at turn start for a run that reads `cancelling` (the durable
   * intent: a cancel from another pod, or one re-driven by recovery). A cancel another pod persists
   * while this turn runs is found at the settle instead: the run no longer reads a settle-eligible
   * status, and {@link settleOrUnwind} unwinds it.
   */
  private takeCancelIntent(runId: string): boolean {
    return this.cancelRequested.delete(runId);
  }

  /**
   * Settle this turn's `outcome` — unless a compensating cancel was persisted on another pod while the
   * turn ran: the settle's status check then reads `cancelling`, and this turn (which still holds the
   * lease and the saga it registered) undoes it and settles `cancelled` itself.
   */
  private async settleOrUnwind(
    run: WorkflowRun,
    outcome: RunOutcome,
    compensations: Compensation[],
    release?: SuspendReleaseAsk,
    terminalRelease?: TerminalReleaseAsk,
  ): Promise<RunResult> {
    const settled = await this.settleRun(run, outcome, release, terminalRelease);
    if (settled.status !== 'cancelling' || this.leaseLostRuns.has(run.id)) return settled;
    return this.compensateAndCancel(run, compensations);
  }

  /**
   * Undo the registered saga compensations in reverse and settle the run `cancelled`. Shared by EVERY
   * exit of a turn with a compensating cancel pending — the body returned, suspended, hit
   * continue-as-new or threw — so the cancel is never lost because the body didn't stop at a
   * suspension point.
   */
  private async compensateAndCancel(
    run: WorkflowRun,
    compensations: Compensation[],
  ): Promise<RunResult> {
    this.cancelRequested.delete(run.id);
    // Zombie fence (as in settleRun): another instance owns the run now; the persisted `cancelling`
    // status is still there for it, so this stale turn must neither undo nor write.
    if (this.leaseLostRuns.has(run.id)) return this.echoCurrentStatus(run.id);
    for (let i = compensations.length - 1; i >= 0; i -= 1) {
      const comp = compensations[i];
      if (comp) await this.runCompensation(run, comp, i);
    }
    const error = { message: 'cancelled' };
    await this.store.updateRun(
      run.id,
      this.withLifecycleMarker(run, {
        status: 'cancelled',
        error,
        awaitingDecisionTaskId: undefined,
        updatedAt: new Date(),
      }),
    );
    this.emit({
      type: 'run.failed',
      runId: run.id,
      workflow: run.workflow,
      namespace: run.namespace,
      error,
    });
    this.notifyParent(run.id, failedCompletion(error));
    return { runId: run.id, status: 'cancelled', error };
  }

  /** The run body, lease held + renewed by {@link execute}. */
  /**
   * The input a turn's body receives: the stored input parsed by the workflow's `inputSchema`, or the
   * stored input itself without one. Re-parsed on every turn rather than stored parsed, because the
   * store round-trips the row through JSON (on the SQL stores) or a structured clone (in memory): a
   * stored parsed value would reach the body as a `Date` in tests and a string in production. A
   * stored input that no longer parses — its schema changed without a version bump — throws the same
   * `SchemaValidationError` (`invalid_input`, never retried) that fails the run.
   */
  private async turnInput(
    run: WorkflowRun,
    registered: RegisteredWorkflow | undefined,
  ): Promise<unknown> {
    if (!registered?.inputSchema) return run.input;
    return validateStandard(
      registered.inputSchema,
      run.input,
      `workflow "${run.workflow}" input`,
      'invalid_input',
    );
  }

  private async runExecution(
    run: WorkflowRun,
    fn: WorkflowFn,
    registered: RegisteredWorkflow | undefined,
  ): Promise<RunResult> {
    // First execution of an enqueued run: mark it running and announce the start, BEFORE the singleton
    // gate, so an admitted run's body never starts while it still reads `pending`. A resumed run is
    // already past `pending`, so this fires exactly once. `beginTurn` may have started it already (see
    // `startableWorkflows`): announce that start too.
    const startedByTurn = this.turnStarted.delete(run.id);
    if (run.status === 'pending' || startedByTurn) {
      if (!startedByTurn && !(await this.markStarted(run, registered?.singleton !== undefined))) {
        // No longer `pending` (cancelled or deleted since it was read): nothing to run.
        await this.store.releaseRunLock(run.id, this.instanceId).catch(() => undefined);
        return await this.echoCurrentStatus(run.id);
      }
      this.emit({
        type: 'run.started',
        runId: run.id,
        workflow: run.workflow,
        namespace: run.namespace,
        ...(await this.sourceTraceOf(run)),
      });
    }
    // Singleton admission gate: if this run shares its key with `limit` older in-flight runs, wait
    // (suspend on a short timer) until a slot frees instead of running now. Re-checked on each resume.
    // A `cancelling` run skips it: it is tearing down, not competing for a slot, and parking it here
    // would overwrite `cancelling` with `suspended`.
    if (
      run.status !== 'cancelling' &&
      registered?.singleton &&
      !(await this.singletons.admit(run, registered.singleton))
    ) {
      return this.singletonWaitResult(run);
    }
    // A body this instance parked on dispatched steps in an earlier turn continues from there (see
    // `sticky-continuation.ts`), when nothing but this instance's own turn has settled the run since.
    const stickyOk = this.stickyEligible(run);
    let cont = stickyOk ? this.takeContinuation(run, fn) : undefined;
    const warm = cont !== undefined;
    // The parked steps' checkpoints, read before the body resumes: a failing read fails the turn
    // like a failing history read does, never the run.
    const parkedFresh = cont ? await this.readParked(run.id, cont) : undefined;
    // Saga compensations registered by completed steps; run in reverse if the run later fails.
    const compensations: Compensation[] = cont ? cont.compensations : [];
    // Load this run's checkpoints ONCE and key them by seq, so replaying the completed prefix reads
    // from memory instead of one `getCheckpoint` SELECT per primitive (the O(N²) replay-reads fix).
    // Read once at execution start: a checkpoint written AFTER this snapshot (the signal/timer/child
    // this resume wakes on, or one written later in this same execution) is absent from the map, and
    // the ctx falls back to the live store for any absent seq — so replay semantics are unchanged.
    // A warm continuation already replayed its prefix: it reads only what lies past its park point.
    // The history `beginTurn` read with the lease, when it did: what the turn replays from, and its
    // frontier (see `HistoryFrontier`), past which the body's reads cost nothing.
    const prefetched = this.turnHistory.get(run.id);
    this.turnHistory.delete(run.id);
    const snapshot = cont ? [] : (prefetched?.history ?? (await this.replayCheckpoints(run.id)));
    const replay = cont ? cont.replay : new Map<number, StepCheckpoint>();
    for (const cp of snapshot) replay.set(cp.seq, cp);
    const frontier = !cont && prefetched ? new HistoryFrontier(prefetched.frontier) : undefined;
    if (!cont && stickyOk) {
      cont = new StickyContinuation(run.id, fn, run.workflowVersion, compensations, replay, (c) =>
        this.sticky.evict(c.runId),
      );
    }
    if (cont) this.turnContinuations.set(run.id, cont);
    let parkedTurn = false;
    let suspendedOnFan: FanJoin | undefined;
    let settledSuspended = false;
    // Set when the suspend's own write already let go of the lease (`true`) or found a wake keeping
    // it (`false`); undefined when the lease is still to be let go of the usual way.
    let releasedWithSuspend: boolean | undefined;
    // Set when the turn's terminal write let go of the lease too (see `writeTerminal`).
    const terminalRelease: TerminalReleaseAsk = {};
    this.carryingTurns.add(run.id);
    const ctx = warm
      ? undefined
      : createWorkflowCtx(
          this.ctxHostFor(replay, run.namespace, cont, true, frontier),
          run.id,
          compensations,
          run.workflow,
        );
    // Every settle below is `return await`ed, never a bare `return this.settleRun(...)`: inside
    // `try … finally` a bare return runs the `finally` — which RELEASES THE LEASE — as soon as the
    // return expression is evaluated, while the settle's own write is still in flight. A first turn
    // (the one that flipped `pending` -> `running`) then sits unlocked but still reading `running`,
    // which is exactly the shape `listOrphanedRuns` returns for a crashed turn: the recovery sweep
    // counted an attempt (or dead-lettered it), flipped it to `pending` and re-enqueued a second
    // execution. The lease must outlive the state it protects.
    try {
      // A run that handed its failure to an onError handler only follows the handler from here on.
      const handoff = liveHandoff(run.id, snapshot);
      if (handoff && !this.cancelRequested.has(run.id)) {
        return await this.settleRun(run, await this.followHandoff(run, handoff));
      }
      // Establish the ambient ctx for the duration of this body turn so context-aware statics
      // (`BaseWorkflow.start`/`dispatch`) reachable from `fn` route through this run's `ctx.child`/
      // `ctx.startChild`. Re-set on every replay turn (each is its own async scope) — correct.
      let output: unknown;
      if (cont) {
        if (parkedFresh) {
          cont.attached = true;
          await cont.resumeParked(parkedFresh);
        } else {
          const input = await this.turnInput(run, registered);
          const body = ctx as WorkflowCtx;
          cont.begin(() => workflowAls.run(body, () => fn(body, input)));
        }
        const outcome = await cont.next();
        if (outcome.kind === 'parked') {
          // Parked on dispatched steps with nothing else in flight: suspend exactly as a thrown
          // suspension would, and keep the body for the run's next turn here.
          parkedTurn = true;
          throw new WorkflowSuspended(outcome.wakeAt, outcome.waitSeqs);
        }
        if (outcome.kind === 'threw') throw outcome.error;
        output = outcome.value;
      } else {
        const input = await this.turnInput(run, registered);
        const body = ctx as WorkflowCtx;
        output = await workflowAls.run(body, () => fn(body, input));
      }
      // A compensating cancel requested while this turn ran (or one whose resume replays straight to
      // `return`, with no suspension point left) still wins: undo + settle cancelled, never completed.
      if (this.takeCancelIntent(run.id)) {
        return await this.compensateAndCancel(run, compensations);
      }
      return await this.settleOrUnwind(
        run,
        { kind: 'completed', output },
        compensations,
        undefined,
        terminalRelease,
      );
    } catch (err) {
      if (err instanceof ContinueAsNew) {
        // Hand off to a fresh execution with a clean history: persist the next run (`<id>~N`), then
        // complete this one. Zombie fence first — a fenced turn must not fork a continuation either.
        if (this.leaseLostRuns.has(run.id)) return await this.echoCurrentStatus(run.id);
        // A cancel in flight wins over continue-as-new: undo + cancel instead of forking the next run.
        // The run is re-read here (continue-as-new is rare) so a cancel another pod persisted during
        // this turn usually stops the fork; one that lands after the read loses the conditional
        // completion below instead.
        if (
          this.takeCancelIntent(run.id) ||
          (await this.store.getRun(run.id))?.status === 'cancelling'
        ) {
          return await this.compensateAndCancel(run, compensations);
        }
        const nextId = nextContinuationId(run.id);
        // Persist the continuation BEFORE the parent's terminal write — the durable ordering that
        // makes the chain crash-safe. The old order (complete parent, then create the continuation
        // from an in-memory deferred start) left a window where a hard crash (SIGKILL/OOM) lost the
        // chain forever: a `completed` parent with no continuation is indistinguishable from a
        // normally-finished run, and no recovery path re-derives the next link (recoverIncomplete
        // only scans `running`). With the continuation persisted first, a crash in the gap leaves
        // the parent `running` — recovery replays it, ContinueAsNew re-throws, and this createRun
        // converges on the already-persisted continuation (idempotent by the continuation id).
        // `dispatch: false`: the tracked handoff below owns the pickup. The continuation inherits
        // the parent RUN's namespace so a tenant's chain stays in its worker-pool partition.
        await this.startCore(
          run.workflow,
          err.input,
          nextId,
          {
            namespace: run.namespace,
            tenantId: run.tenantId ?? null,
            ...(run.tenantKind ? { tenantKind: run.tenantKind } : {}),
          },
          false,
        );
        // Conditional, like every settle: a cancel persisted after the re-read above (`cancelling`, or a
        // plain `cancelled`) must win over this completion. The continuation already exists then, and
        // nothing has handed it off: cancel it, and unwind this run if the cancel compensates.
        const completed = await this.store.updateRunIf(run.id, SETTLE_ELIGIBLE_STATUSES, {
          status: 'completed',
          output: undefined,
          error: undefined,
          updatedAt: new Date(),
        });
        if (!completed) {
          await this.asEngine(() => this.cancel(nextId));
          const current = await this.store.getRun(run.id);
          if (current?.status === 'cancelling' && !this.leaseLostRuns.has(run.id)) {
            return await this.compensateAndCancel(run, compensations);
          }
          return await this.echoCurrentStatus(run.id);
        }
        this.emit(
          {
            type: 'run.completed',
            runId: run.id,
            workflow: run.workflow,
            namespace: run.namespace,
          },
          { lifecycle: false },
        );
        this.notifyParent(run.id, { ok: true, value: undefined });
        // Tracked handoff (see {@link handoffRun}): held in `postSettle` from this settle until the
        // continuation has entered `inflight` and settled, so `drain()` can't return before the next
        // run's store writes land. Still deferred; its startCore call converges on the run persisted
        // above (prior-run branch) and drives the pickup.
        this.handoffRun(run.workflow, err.input, nextId, {
          namespace: run.namespace,
          tenantId: run.tenantId ?? null,
          ...(run.tenantKind ? { tenantKind: run.tenantKind } : {}),
        });
        return { runId: run.id, status: 'completed' };
      }
      if (err instanceof WorkflowBlocked) {
        // No live worker can run the next dispatch (capability/protocol) — park `blocked` with the
        // structured reason + diagnostics instead of suspending on a timer that would re-drive into the
        // same void. The blocked-recovery poll re-drives it when a capable+compatible worker appears.
        return await this.parkBlocked(run, err.plan);
      }
      if (err instanceof WorkflowSuspended) {
        // A compensating cancel resumed this run to reach here: the replay re-registered the saga,
        // so undo the completed steps in reverse and mark it cancelled instead of re-suspending.
        if (this.takeCancelIntent(run.id)) {
          return await this.compensateAndCancel(run, compensations);
        }
        const release: SuspendReleaseAsk = { waitSeqs: err.waitSeqs ?? [] };
        const settled = await this.settleOrUnwind(
          run,
          { kind: 'suspended', wakeAt: err.wakeAt },
          compensations,
          release,
        );
        const stamp = this.suspendStamps.get(run.id);
        this.suspendStamps.delete(run.id);
        if (parkedTurn && cont && settled.status === 'suspended' && stamp !== undefined) {
          this.keepContinuation(cont, stamp);
        }
        // Close the settle-vs-delivery race: a signal/result that landed WHILE this turn was still
        // executing wrote its checkpoint durably, but its resume no-oped against our held lease —
        // and this settle just parked the run on nothing but the reconcile fallback (or nothing at
        // all with reconcileMs: 0). Re-check the seqs this suspension waits on and re-drive if one
        // already settled.
        if (settled.status === 'suspended' && err.waitSeqs?.length) {
          if (release.done) {
            this.redriveSettledWait(run.id, err.waitSeqs, release.done.settledSeqs);
          } else {
            this.recheckWaitSeqs(run.id, err.waitSeqs, true);
          }
        }
        if (settled.status === 'suspended' && err.stepFans?.length) {
          this.recheckStepFans(run.id, err.stepFans);
        }
        if (settled.status === 'suspended') {
          suspendedOnFan = err.fan;
          settledSuspended = true;
          releasedWithSuspend = release.done?.released;
        }
        return settled;
      }
      // A cancel in flight that surfaced as a thrown error settles `cancelled`, not `failed`: the saga
      // undo runs either way; this keeps the terminal status faithful to the cancel request.
      if (this.takeCancelIntent(run.id)) {
        return await this.compensateAndCancel(run, compensations);
      }
      const error = {
        message: err instanceof Error ? err.message : String(err),
        stack: err instanceof Error ? err.stack : undefined,
        ...codeAndDetails(err),
      };
      // Saga: undo completed steps in reverse, each retried up to `compensationRetries`. Outcomes
      // are emitted as `compensate:<step>` step events so a stranded undo is VISIBLE (not silently
      // swallowed) in the dashboard/telescope; a failing one is still skipped so it can't mask the
      // original failure or strand the rest. (Compensations should be idempotent.)
      for (let i = compensations.length - 1; i >= 0; i -= 1) {
        const comp = compensations[i];
        if (!comp) continue;
        await this.runCompensation(run, comp, i);
      }
      // The saga is undone already: a cancel persisted meanwhile only needs the `cancelled` settle.
      return await this.settleOrUnwind(
        run,
        { kind: 'failed', error },
        [],
        undefined,
        terminalRelease,
      );
    } finally {
      // Release the recovery lease once the run reaches a terminal/suspended state, so the
      // next instance (or the timer poller) can pick it up promptly. Owner-scoped: if this turn's
      // lease was already taken over (zombie executor), the new owner's lease is left untouched.
      //
      // BEST-EFFORT, and that matters here more than anywhere else. This `finally` runs on the
      // failure path too, and the thing that failed the run is frequently the very store this
      // release has to talk to: a step that violated a DB constraint leaves Postgres refusing
      // every further statement on that connection ("current transaction is aborted"), so the
      // release throws. A throwing `finally` REPLACES the workflow's real error with a lease
      // write nobody asked about, and — because this turn is often driven as a background resume
      // — surfaces as an unhandled rejection instead of a failed run.
      //
      // Letting it go is safe by the same argument `releaseInflightLocks` already makes: the
      // lease is a lease. It expires, and `recoverIncomplete` re-drives whatever is still held.
      // A lost release costs one lease window of latency; a masked error costs the diagnosis.
      //
      // A suspended turn keeps the lease instead when a wake it refused asked for another turn, and
      // runs that turn (see `requestWake`).
      if (cont && this.turnContinuations.get(run.id) === cont) {
        this.turnContinuations.delete(run.id);
      }
      // A local step this turn left unsettled (a drain, a lost lease) must not write its marker later.
      // A parked sticky body has no local step in flight: its steps settle before the body parks.
      this.dropRunningMarkers(run.id);
      this.carryingTurns.delete(run.id);
      if (this.heldSteps.has(run.id)) {
        // The turn ended without writing its outcome that way (a cancel, a lost lease,
        // continue-as-new, a failed write): the steps it called are recorded and sent all the same.
        await this.takeHeldSteps(run.id, false).catch(() => undefined);
      }
      let released = true;
      try {
        if (settledSuspended && releasedWithSuspend === true) {
          // Let go of already, in the suspend's write: only the reasons this turn served remain.
          const served = this.turnServedWakes.get(run.id);
          if (served && served.size > 0) this.trackEffect(this.dropWakeReasons(run.id, served));
        } else if (settledSuspended) released = await this.letGoOfSuspendedTurn(run.id);
        else if (!terminalRelease.released)
          await this.store.releaseRunLock(run.id, this.instanceId);
      } catch (releaseErr) {
        console.warn(
          `[adonis-durable] releasing the lease of run ${run.id} failed (it expires on its own and recovery re-drives): ${
            releaseErr instanceof Error ? releaseErr.message : String(releaseErr)
          }`,
        );
      }
      if (!released) {
        this.trackEffect(
          this.resumeImplicit(run.id).catch((err) => {
            console.warn(
              `[adonis-durable] the turn a refused wake asked for of run ${run.id} failed (it is due for the timer poll): ${
                err instanceof Error ? err.message : String(err)
              }`,
            );
          }),
        );
      } else if (suspendedOnFan) {
        const fan = suspendedOnFan;
        this.trackEffect(this.redriveSettledChildren(run.id, fan));
      }
    }
  }

  /**
   * Run one saga compensation, retried up to `compensationRetries`, emitting a `compensate:<step>`
   * step event for its outcome so a stranded undo is visible. Never throws — a permanently-failing
   * compensation is skipped so it can't mask the original failure. Handles both compensation shapes:
   * a LOCAL `fn` (run in-process) and a DISPATCHED undo (an ordinary step def sent to a worker and
   * awaited inline — the worker serving its name runs it with the {@link StepUndo} envelope).
   *
   * DURABLE: each compensation owns a reserved NEGATIVE checkpoint seq (`-2 - idx`, disjoint from
   * the positional replay's `>= 0` space and the legacy `-1`), written `pending` before a dispatch
   * and settled on its outcome. A re-driven unwind — crash mid-unwind, a lease takeover replaying
   * the failing body back into this catch, a worker result consumed by another pod — therefore
   * SKIPS undos already done and RESUMES the attempt count, instead of re-running the whole unwind
   * blind from in-memory state that no longer exists.
   */
  private async runCompensation(run: WorkflowRun, comp: Compensation, idx: number): Promise<void> {
    const name = `compensate:${comp.name}`;
    const seq = COMPENSATION_SEQ_BASE - idx;
    const existing = await this.store.getCheckpoint(run.id, seq);
    // Already undone by a previous drive of this unwind (possibly on another pod) — skip.
    if (existing?.status === 'completed') return;
    const priorAttempts = existing?.attempts ?? 0;
    // Permanently failed and already reported — skip (never mask the original failure).
    if (existing?.status === 'failed' && priorAttempts >= this.compensationRetries) return;
    // A `pending` row re-enters AT its recorded attempt (await the in-flight dispatch rather than
    // blindly re-issuing); a `failed` row resumes the count after its recorded attempts.
    const firstAttempt =
      existing?.status === 'pending' ? Math.max(1, priorAttempts) : priorAttempts + 1;
    for (let attempt = firstAttempt; attempt <= this.compensationRetries; attempt += 1) {
      const startedAt = Date.now();
      try {
        if ('fn' in comp) {
          await comp.fn();
          // Persist the completed undo so a re-driven unwind never re-runs it — crash-safe skipping
          // instead of leaning solely on the "compensations are idempotent" contract.
          await this.store.saveCheckpoint(
            instantCheckpoint({ runId: run.id, seq, name, kind: 'local' }),
          );
        } else {
          await this.dispatchCompensation(run, comp.dispatch.def, comp.dispatch.args, attempt, seq);
        }
        this.emit({
          type: 'step.completed',
          runId: run.id,
          workflow: run.workflow,
          name,
          kind: 'local',
          durationMs: Date.now() - startedAt,
        });
        return;
      } catch (err) {
        // Record the failed attempt (best-effort) so a re-driven unwind resumes the count.
        const error = { message: err instanceof Error ? err.message : String(err) };
        const at = new Date();
        await this.store
          .saveCheckpoint({
            runId: run.id,
            seq,
            name,
            kind: 'fn' in comp ? 'local' : 'remote',
            stepId: `${run.id}:compensate:${comp.name}:${attempt}`,
            status: 'failed',
            attempts: attempt,
            error,
            enqueuedAt: existing?.enqueuedAt ?? at,
            startedAt: at,
            finishedAt: at,
          })
          .catch(() => undefined);
        if (attempt >= this.compensationRetries) {
          this.emit({
            type: 'step.failed',
            runId: run.id,
            workflow: run.workflow,
            name,
            kind: 'local',
            error,
            durationMs: Date.now() - startedAt,
          });
        }
      }
    }
  }

  /**
   * Dispatch a saga undo step to a worker and await its result. Routes by the undo def's own
   * name/partition token, applies its own optional input schema, and honours its own liveness
   * `timeoutMs` via the heartbeat window (else the engine's `compensationTimeoutMs` bounds the
   * wait, so a lost result can't hold the unwind open forever). Throws on a worker-reported failure
   * or timeout so `runCompensation`'s retry/skip logic applies uniformly to both compensation shapes.
   *
   * The undo is CHECKPOINTED at its reserved negative `seq` (pending before dispatch, settled on the
   * outcome), which is what makes the await multi-pod-safe: a result popped by ANOTHER engine
   * instance sharing the results queue lands in its `completeRemoteResult`, settles this row, and
   * the checkpoint poll below observes it — the old in-memory-only waiter simply dropped that result
   * (`getCheckpoint(runId, -1)` → null) and hung the failing run's unwind forever.
   */
  private async dispatchCompensation(
    run: WorkflowRun,
    def: StepDef<unknown, unknown>,
    args: unknown,
    attempt: number,
    seq: number,
  ): Promise<void> {
    if (this.pool.size === 0) throw new Error('dispatched compensation requires a Transport');
    const token = stepGroup(def, run.namespace);
    const validInput = def.input
      ? await validateStandard(def.input, args, `step "${def.name}" input`, 'invalid_input')
      : args;
    const id = `${run.id}:compensate:${def.name}:${attempt}`;
    const name = `compensate:${def.name}`;
    const existing = await this.store.getCheckpoint(run.id, seq);
    const resultPromise = new Promise<RemoteResolution>((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
    });
    const enqueuedAt = new Date();
    try {
      // A pending row already at (or past) this attempt means the dispatch itself already happened
      // (crash after dispatch, or a re-drive while the worker is mid-undo): re-await the in-flight
      // undo instead of double-issuing it.
      const alreadyDispatched = existing?.status === 'pending' && existing.attempts >= attempt;
      if (!alreadyDispatched) {
        // Persist the pending checkpoint BEFORE dispatching — the durable anchor for the cross-pod
        // settle and for re-drive resumption.
        await this.store.saveCheckpoint({
          runId: run.id,
          seq,
          name,
          kind: 'remote',
          stepId: id,
          status: 'pending',
          input: validInput,
          attempts: attempt,
          workerGroup: token,
          enqueuedAt,
          startedAt: enqueuedAt,
          finishedAt: enqueuedAt,
        });
        await this.pool.dispatch({
          runId: run.id,
          seq,
          name: def.name,
          stepId: id,
          group: token,
          input: validInput,
          traceparent: this.traceparent?.(),
          context: this.context?.(),
          attempt: 1,
        });
      }
      const awaited = def.timeoutMs
        ? this.awaitWithHeartbeat(run.id, seq, id, resultPromise, def.timeoutMs)
        : resultPromise;
      await this.awaitCompensationOutcome(
        run.id,
        seq,
        name,
        id,
        token,
        attempt,
        awaited,
        // With a heartbeat window the def's own liveness handling governs; otherwise bound the wait.
        def.timeoutMs ? undefined : this.compensationTimeoutMs,
        enqueuedAt,
      );
    } finally {
      this.pending.delete(id);
    }
  }

  /**
   * Resolve one dispatched undo attempt from EITHER source: the in-memory waiter (the result landed
   * on THIS pod — persist the settled row ourselves, since the waiter path bypasses
   * `completeRemoteResult`) or the checkpoint row (settled by another instance sharing the results
   * queue, where the in-memory waiter never fires). Bounded by `timeoutMs` when given. Resolves on a
   * completed undo; rejects on a worker-reported failure or timeout.
   */
  private awaitCompensationOutcome(
    runId: string,
    seq: number,
    name: string,
    stepId: string,
    token: string,
    attempt: number,
    awaited: Promise<RemoteResolution>,
    timeoutMs: number | undefined,
    enqueuedAt: Date,
  ): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      let done = false;
      let timer: ReturnType<typeof setTimeout> | undefined;
      let poll: ReturnType<typeof setInterval> | undefined;
      const cleanup = (): void => {
        if (poll) clearInterval(poll);
        if (timer) clearTimeout(timer);
      };
      const finish = (fn: () => void): void => {
        if (done) return;
        done = true;
        cleanup();
        fn();
      };
      poll = setInterval(() => {
        void this.store
          .getCheckpoint(runId, seq)
          .then((cp) => {
            if (!cp || cp.attempts < attempt) return;
            if (cp.status === 'completed') finish(resolve);
            else if (cp.status === 'failed') {
              finish(() => reject(new RemoteStepError(cp.error)));
            }
          })
          .catch(() => undefined);
      }, 1_000);
      (poll as { unref?: () => void }).unref?.();
      if (timeoutMs != null) {
        timer = setTimeout(() => {
          finish(() =>
            reject(
              new RemoteStepError({
                message: `compensation "${name}" timed out after ${timeoutMs}ms with no worker result`,
                code: 'compensation_timeout',
              }),
            ),
          );
        }, timeoutMs);
        (timer as { unref?: () => void }).unref?.();
      }
      awaited.then(
        (resolution) => {
          void this.store
            .saveCheckpoint({
              runId,
              seq,
              name,
              kind: 'remote',
              stepId,
              status: 'completed',
              output: resolution.output,
              events: resolution.events,
              attempts: attempt,
              workerGroup: token,
              enqueuedAt,
              startedAt: resolution.startedAt ? new Date(resolution.startedAt) : enqueuedAt,
              finishedAt: new Date(),
            })
            .catch(() => undefined)
            .then(() => finish(resolve));
        },
        (err) => finish(() => reject(err)),
      );
    });
  }

  /** The seam handed to {@link createWorkflowCtx}: the authoring API reaches durability + lifecycle
   *  (checkpointing, dispatch, child start) through this, so the ctx primitives live in their own
   *  module and the engine stays the orchestrator. */
  private ctxHostFor(
    replay?: Map<number, StepCheckpoint>,
    runNamespace?: string | undefined,
    sticky?: StickyContinuation,
    replayComplete = false,
    frontier?: HistoryFrontier,
  ): CtxHost {
    return {
      store: this.store,
      replay,
      replayComplete: replay !== undefined && replayComplete,
      frontier,
      sticky,
      clock: this.clock,
      stepSignal: this.drainAbort.signal,
      eventBufferTtlMs: this.eventBufferTtlMs,
      webhookUrl: this.webhookUrl,
      startStep: (s) => this.startStep(s),
      completeStep: (s) => this.completeStep(s),
      failStep: (s) => this.failStep(s),
      callRemote: (runId, seq, step, input, queue, transport, admission) => {
        const call = this.callRemote(
          runId,
          seq,
          step,
          input,
          queue,
          transport,
          replay,
          admission,
          runNamespace,
        );
        if (!sticky) return call;
        // In a sticky continuation a call that would suspend parks instead: a later turn
        // re-evaluates it (the same logic, against its freshly read checkpoint).
        return call.catch((err) => {
          if (!(err instanceof WorkflowSuspended) || !sticky.attached) throw err;
          return sticky.park(seq, err.wakeAt, (fresh) =>
            this.callRemote(
              runId,
              seq,
              step,
              input,
              queue,
              transport,
              fresh ? new Map([[seq, fresh]]) : undefined,
              admission,
              runNamespace,
              undefined,
              true,
            ),
          ) as Promise<never>;
        });
      },
      callRemoteAll: (runId, positions, step, inputs, opts) =>
        this.callRemoteAll(runId, positions, step, inputs, opts, runNamespace),
      // Defer so a fast child can't reentrantly resume a still-running parent. The child inherits the
      // PARENT RUN's namespace, not this engine's: an operator legitimately executes every tenant's
      // parents, and without this the child would fall to the operator's own pool.
      startChild: (workflow, input, id, priority) => {
        this.startChildDeferred(workflow, input, id, { priority, namespace: runNamespace });
      },
      // Deferred for the same reentrancy reason as `startChild` above. `cancel()` is already
      // idempotent on a terminal/cancelled run (returns its existing status without side effects), so
      // no extra guard is needed here for the failFast replay case (re-issuing the same cancel calls).
      // Tracked (see {@link trackEffect}): `cancel()` writes the child — and its whole cancel cascade —
      // to the store, so this fire-and-forget is held in `postSettle`. Fired from a settling parent
      // (e.g. failFast cancelling surviving siblings), an untracked cancel's writes could otherwise
      // escape `drain()` onto a torn-down connection ("Transaction query already complete"). The
      // one-microtask defer is preserved; the promise is registered synchronously.
      cancelChild: (childId) => {
        this.trackEffect(Promise.resolve().then(() => this.asEngine(() => this.cancel(childId))));
      },
      // Shallow-merge into the run's searchAttributes (the ctx primitive makes this exactly-once).
      upsertSearchAttributes: async (runId, attrs) => {
        const run = await this.store.getRun(runId);
        const merged = { ...(run?.searchAttributes ?? {}), ...attrs };
        // A declared `searchAttributesSchema` validates the MERGED bag (the schema describes the whole
        // run's shape, optional keys included) — before the write, so the ctx primitive records no
        // checkpoint and a rejected write throws in the body (non-retryable SchemaValidationError).
        const schema = run
          ? this.workflows.get(versionKey(run.workflow, run.workflowVersion))
              ?.searchAttributesSchema
          : undefined;
        if (schema) {
          validateStandardSync(
            schema,
            merged,
            `workflow "${run?.workflow}" ctx.upsertSearchAttributes`,
          );
        }
        await this.store.updateRun(runId, {
          searchAttributes: merged,
          updatedAt: new Date(),
        });
      },
      // Tracked (see {@link trackEffect}): `entities.dispatch` persists via `signalWithStart`
      // (createRun/signal on the entity's run), so this fire-and-forget is held in `postSettle` — else
      // an entity op signalled from a settling workflow could write after `drain()` returned (torn-down
      // connection → "Transaction query already complete"). The one-microtask defer is preserved; the
      // promise is registered synchronously.
      signalEntity: (name, key, op, arg, reply) => {
        this.trackEffect(
          Promise.resolve().then(() => this.entities.dispatch(name, key, op, arg, reply)),
        );
      },
      // The durable half of a workflow-side entity send: awaited inside the turn (a store write
      // only, never an inline entity turn), so the ctx can checkpoint after it. See Entities.enqueue.
      enqueueEntityOp: (name, key, op, arg, id, reply) =>
        this.entities.enqueue(name, key, op, arg, id, reply),
      // Start/wake the entity for what enqueueEntityOp buffered — deferred and tracked like
      // signalEntity above, so it never re-enters a still-executing turn and drain() waits for it.
      kickEntity: (name, key) => {
        this.trackEffect(
          Promise.resolve().then(() =>
            this.entities.kick(name, key).catch((err) => {
              console.warn(
                `[durable] waking entity "${name}" key "${key}" failed (its op stays buffered for the next wake):`,
                err,
              );
            }),
          ),
        );
      },
      interceptStep: (invocation, body) => this.interceptStep(invocation, body),
    };
  }

  /**
   * Resume a run paused at a {@link WorkflowCtx.breakpoint} (e.g. the dashboard "continue" button).
   * Finds the run's pending breakpoint checkpoint and signals it. Returns null if the run isn't
   * paused at a breakpoint.
   */
  async continue(runId: string): Promise<RunResult | null> {
    if (await this.runHidden(runId)) return null;
    const checkpoints = await this.store.listCheckpoints(runId);
    const bp = checkpoints.find(isBreakpoint);
    if (!bp) return null;
    return this.asEngine(() => this.signal(breakpointToken(runId, bp.seq), undefined));
  }

  /**
   * Read the latest value a run published for `key` via {@link WorkflowCtx.setEvent} — a
   * side-effect-free query of a live (or finished) run's state. Returns `undefined` if the run
   * never published that key. The suspend-model counterpart of a Temporal query.
   */
  async getEvent<TValue = unknown>(runId: string, key: string): Promise<TValue | undefined> {
    if (await this.runHidden(runId)) return undefined;
    const name = `event:${key}`;
    // Targeted read: the highest-seq checkpoint for this name is the most recent value (a re-published
    // key overwrites at a higher seq), matching the old "last in seq order wins" scan. Falls back to a
    // full listCheckpoints scan (last match in seq-ascending order wins) for a store that omits it.
    if (this.store.getLatestCheckpointByName) {
      const latest = await this.store.getLatestCheckpointByName(runId, name);
      return latest?.output as TValue | undefined;
    }
    // listCheckpoints is ordered by seq ascending, so the last match is the most recent value.
    let latest: TValue | undefined;
    for (const cp of await this.store.listCheckpoints(runId))
      if (cp.name === name) latest = cp.output as TValue;
    return latest;
  }

  /**
   * Register a validator gating `engine.update(runId, name, …)` for runs of `workflow`. The
   * validator runs BEFORE the update is delivered, so a rejection leaves the run untouched. One
   * validator per (workflow, update name); registering again replaces it.
   */
  registerUpdateValidator<TArg>(
    workflow: string,
    name: string,
    validate: UpdateValidator<TArg>,
  ): void {
    this.updateValidators.set(`${workflow}:${name}`, validate as UpdateValidator);
  }

  /**
   * Deliver a validated update to the run waiting at `ctx.onUpdate(name)`. Runs the registered
   * validator (if any) first: on rejection returns `{ accepted: false, reason }` without disturbing
   * the run; otherwise delivers `arg` and resumes, returning `{ accepted: true, run }` (`run` is null
   * if nothing was waiting — a too-early or duplicate update).
   */
  async update(runId: string, name: string, arg: unknown): Promise<UpdateResult> {
    const run = await this.store.getRun(runId);
    if (!run || !this.runVisibleNow(run))
      return { accepted: false, reason: `run ${runId} not found` };
    const validate = this.updateValidators.get(`${run.workflow}:${name}`);
    if (validate) {
      try {
        const reason = await validate(arg);
        if (typeof reason === 'string' && reason.length > 0) return { accepted: false, reason };
      } catch (err) {
        return { accepted: false, reason: err instanceof Error ? err.message : String(err) };
      }
    }
    const result = await this.asEngine(() => this.signal(`update:${runId}:${name}`, arg));
    return { accepted: true, run: result };
  }

  // ---------------------------------------------------------------------------
  // Capability- & protocol-aware dispatch guard (design §7.5/§7.6)
  // ---------------------------------------------------------------------------

  /** The LIVE worker handshake descriptors advertised on `token`, read from the primary transport's
   *  descriptor keyspace. Empty when no transport can introspect it (in-process / pre-handshake broker)
   *  OR nobody is publishing — either way the guard is skipped and dispatch proceeds legacy
   *  assume-compatible (design §7.7). Never throws (the transport degrades to `[]`). */
  private async liveDescriptorsFor(token: string, fresh = false): Promise<WorkerDescriptor[]> {
    const read = this.primaryTransport?.listWorkerDescriptors;
    if (!read) return [];
    try {
      return await read.call(this.primaryTransport, token, fresh ? { fresh } : undefined);
    } catch {
      return [];
    }
  }

  /**
   * Plan a dispatch to `token` for a handler requiring `requires` (design §7.5). Returns:
   * - `undefined` — NO live descriptors published on this token: the guard does not engage, so a
   *   pre-handshake fleet (or an in-process transport) keeps flowing exactly as before (design §7.7);
   * - a `routable` plan — ≥1 live worker is capability-capable AND protocol-compatible (dispatch);
   * - a `blocked` plan — descriptors exist but none can run it (park the run, never dispatch into it).
   */
  private async planRoute(
    token: string,
    requires: string[] | undefined,
    fresh = false,
  ): Promise<DispatchPlan | undefined> {
    const descriptors = await this.liveDescriptorsFor(token, fresh);
    if (descriptors.length === 0) return undefined; // legacy/no-runtime path — skip the guard
    return planDispatch(requires ?? [], descriptors, this.cpDescriptor, token);
  }

  /** Throw {@link WorkflowBlocked} when no live worker can run a dispatch to `token` — so the caller's
   *  run-execution catch parks the run `blocked` (with the plan) instead of persisting a `pending`
   *  checkpoint + dispatching into a queue nobody consumes (design §7.5). A no-op when the guard does
   *  not engage (no descriptors) or a capable+compatible worker exists. */
  private async ensureRoutable(token: string, requires: string[] | undefined): Promise<void> {
    let plan = await this.planRoute(token, requires);
    // Never park a run on reused descriptors: a capable worker may have joined since they were read.
    if (plan?.status === 'blocked') plan = await this.planRoute(token, requires, true);
    if (plan?.status === 'blocked') throw new WorkflowBlocked(plan);
  }

  /**
   * Park a run `blocked`: no live worker can run its next dispatch (design §7.5/§7.6). Persists the
   * `blocked` status with a human reason + a `wakeAt` so the blocked-recovery poll re-drives it, emits
   * the LOUD structured `capability.unavailable`/`protocol.incompatible` diagnostics event (carrying
   * both descriptors + the precise delta), and releases the run lease so any instance can re-drive it.
   * Conditional on the same {@link SETTLE_ELIGIBLE_STATUSES} set `settleRun` uses — this used to
   * re-check only `cancelled`/`completed` (a narrower, TOCTOU-prone read-then-write), silently missing
   * `failed`→retry-in-flight and `dead`; the conditional write closes both gaps atomically.
   */
  private async parkBlocked(run: WorkflowRun, blocked: BlockedDispatch): Promise<RunResult> {
    const error = { message: blocked.reason, retryable: true };
    const wakeAt = this.clock() + this.blockedPollMs;
    const applied = await this.store.updateRunIf(run.id, SETTLE_ELIGIBLE_STATUSES, {
      status: 'blocked',
      error,
      wakeAt,
      updatedAt: new Date(),
    });
    if (!applied) {
      await this.store.releaseRunLock(run.id);
      return this.echoCurrentStatus(run.id);
    }
    this.emit({
      type: blocked.code,
      runId: run.id,
      workflow: run.workflow,
      namespace: run.namespace,
      error,
      diagnostics: blocked.diagnostics,
    });
    // Release the lease so the blocked-recovery poll (this or any instance) can re-drive it promptly
    // once a capable+compatible worker appears — mirrors the suspended path's release.
    await this.store.releaseRunLock(run.id);
    return { runId: run.id, status: 'blocked', error };
  }

  /** Runs parked `blocked` whose recovery poll is due (`wakeAt <= nowMs`), namespace-scoped like
   *  {@link resumeDueTimers}. Re-driving one re-checks the live fleet: it dispatches if a
   *  capable+compatible worker has appeared, else re-parks with a fresh `wakeAt` (design §7.5). */
  private async dueBlockedRuns(nowMs: number): Promise<WorkflowRun[]> {
    // Both predicates push into the store now (`wakeBefore` + namespace + a bound): only DUE
    // blocked runs come back, instead of every blocked run per tick filtered in memory. An engine
    // with no namespace still drives every pool's blocked runs (the filter is simply omitted); a
    // legacy run row without a namespace reads back as 'default' from every shipped store, so the
    // pushdown matches the old in-memory semantics.
    const blocked = await asHeartbeat(() =>
      this.store.listRuns({
        statuses: ['blocked'],
        namespace: this.namespace,
        wakeBefore: nowMs,
        size: 200,
      }),
    );
    return blocked;
  }

  private async callRemote<TInput, TOutput>(
    runId: string,
    seq: number,
    step: StepDef<TInput, TOutput>,
    input: TInput,
    queue?: string,
    transport?: string,
    replay?: Map<number, StepCheckpoint>,
    admission?: { priority?: number | undefined; fairnessKey?: string | undefined },
    runNamespace?: string | undefined,
    parallelGroup?: string | undefined,
    /** `replay` holds this step's checkpoint as just read from the store: no re-read needed. */
    fresh?: boolean,
  ): Promise<TOutput> {
    // A position the turn's history does not hold is normally a first dispatch: write its `pending`
    // row only if none is there, instead of reading the position first. A row that is there (a turn
    // this one did not see wrote it) is then read and handled below like any other.
    if (
      replay !== undefined &&
      !replay.has(seq) &&
      this.store.insertCheckpointIfAbsent &&
      !step.timeoutMs &&
      this.pool.size > 0 &&
      !(queue && this.admission.handles(queue)) &&
      (await this.dispatchIfAbsent(
        runId,
        seq,
        step,
        input,
        transport,
        admission,
        runNamespace,
        parallelGroup,
      ))
    ) {
      throw new WorkflowSuspended(undefined, [seq]);
    }
    // Read the prefix from the per-execution snapshot (avoids the O(N²) replay SELECTs); a seq absent
    // from the snapshot — not yet dispatched, or written after the snapshot — falls back to the store.
    let existing = replay?.get(seq) ?? (await this.store.getCheckpoint(runId, seq));
    // A `pending` step in the SNAPSHOT may already have its result: the snapshot is taken when this
    // execution starts, and the result can land any time after. Every branch below that sees
    // `pending` either suspends on it or WRITES the checkpoint back (`{ ...existing, wakeAt }` stamping
    // the lost-dispatch lease, or a re-dispatch) — written from a stale row, that overwrites the landed
    // `completed` result with `pending` and parks the run on a lease an hour out. So a pending step is
    // re-read from the store before anything acts on it (one read, only at a suspension point).
    if (existing?.status === 'pending' && replay?.has(seq) && !fresh) {
      existing = (await this.store.getCheckpoint(runId, seq)) ?? existing;
    }
    if (existing && existing.name !== step.name) {
      throw new NonDeterminismError(runId, seq, step.name, existing.name);
    }
    if (existing?.status === 'completed') return existing.output as TOutput;
    if (this.pool.size === 0) throw new Error('remote steps require a Transport');
    // A step already dispatched on a transport built on demand waits for a result that comes back on
    // it: build it now if this process has not (a restart), so the result is consumed. Best-effort —
    // a dispatch builds it again, and reports a failure.
    if (existing?.status === 'pending' && this.pool.isOnDemand(transport)) {
      await this.pool.ensure(transport).catch((err: unknown) => {
        console.warn(
          `[adonis-durable] could not build transport "${transport}" for the pending step ${runId}#${seq}: ${
            err instanceof Error ? err.message : String(err)
          }`,
        );
      });
    }
    // A step with a liveness `timeoutMs` keeps the in-memory await + heartbeat path (re-dispatch a
    // presumed-dead worker). Without one, the call SUSPENDS DURABLY: dispatch, persist a `pending`
    // checkpoint, and let the result resume the run on whichever instance receives it — so a worker
    // pod can scale down or crash mid-step without losing the run or re-running completed work.
    if (step.timeoutMs)
      return this.callRemoteInMemory(
        runId,
        seq,
        step,
        input,
        transport,
        runNamespace,
        queue,
        admission,
      );
    if (existing?.status === 'pending') {
      // Dispatched; normally we just keep waiting for the result to resume the run. But a LOST dispatch
      // (worker crashed with no result, or the transport dropped the job) would hang here forever — a
      // reconcile re-drive replays straight back to this guard. Two self-heals re-dispatch the same
      // stepId (the idempotent step re-runs, its result resumes the run), bounded by
      // `remoteRedispatchMax` so a never-settling step fails instead of looping:
      //  - the evidence-gated lost-step recovery (the default, `lostStepRecoveryMs`): only a step silent
      //    past its window AND that nobody runs (every live worker of the group sends liveness beats,
      //    and the broker no longer holds the job). Anything short of that re-suspends, never
      //    re-dispatches, so a slow-but-live worker is never double-run;
      //  - the opt-in `remoteRedispatchMs` lease, which replaces it: silence past the lease alone.
      let evidence: string | undefined;
      if (this.remoteRedispatchMs == null) {
        if (existing.wakeAt != null) {
          // Parked with this step not known to be sent (see `holdStep`).
          if (this.clock() < existing.wakeAt) throw new WorkflowSuspended(existing.wakeAt, [seq]);
          await this.sendUnconfirmedStep(existing, transport, admission?.priority);
          existing = { ...existing, wakeAt: undefined };
        }
        const verdict = await this.lostStepVerdict(existing, transport);
        if (verdict.evidence === undefined) throw new WorkflowSuspended(verdict.wakeAt, [seq]);
        evidence = verdict.evidence;
      } else {
        // Stamp a redispatch deadline (clock-space, persisted) the first time we see this pending step,
        // stable across replays and crashes — mirrors the failed-retry backoff below. The run's wakeAt
        // becomes this deadline, so a reconcile re-drive lands exactly when it's due to re-dispatch.
        if (existing.wakeAt == null) {
          const wakeAt = this.clock() + this.remoteRedispatchMs;
          // The result may have settled the row since it was read: then nothing was written, and the
          // step is re-read from the store.
          if (!(await this.savePendingCheckpoint({ ...existing, wakeAt }))) {
            return this.callRemote(
              runId,
              seq,
              step,
              input,
              queue,
              transport,
              undefined,
              admission,
              runNamespace,
              parallelGroup,
            );
          }
          // Parked on the deadline, but no later than `reconcileMs`: the result's wake is the run's only
          // other way forward, and a wake lost to a crash or a held lease would otherwise leave a
          // finished step unnoticed until the deadline (an hour, say). An early wake re-parks here.
          throw new WorkflowSuspended(this.stepLeaseWakeAt(wakeAt), [seq]);
        }
        if (this.clock() < existing.wakeAt) {
          throw new WorkflowSuspended(this.stepLeaseWakeAt(existing.wakeAt), [seq]);
        }
      }
      // Past the deadline with no result — the dispatch is presumed lost. Re-dispatch (bounded by
      // `remoteRedispatchMax` so a step that never settles fails the run instead of looping forever).
      if (existing.attempts >= this.remoteRedispatchMax) {
        throw new RemoteStepError({
          message: `remote step "${step.name}" lost — no result after ${existing.attempts} re-dispatch(es)`,
          code: 'remote_step_lost',
        });
      }
      const reAttempt = existing.attempts + 1;
      const nextDeadline =
        this.remoteRedispatchMs == null ? undefined : this.clock() + this.remoteRedispatchMs;
      const reEnqueuedAt = new Date();
      const claimed = await this.savePendingCheckpoint({
        ...existing,
        attempts: reAttempt,
        wakeAt: nextDeadline,
        enqueuedAt: reEnqueuedAt,
        startedAt: reEnqueuedAt,
        finishedAt: reEnqueuedAt,
        // The new attempt's liveness starts over: the lost one's last beat and progress are not its.
        lastHeartbeatAt: undefined,
        heartbeatProgress: undefined,
        // Same observable marker the polyglot `call` path stamps (see redriveLostCall): the step's own
        // trail distinguishes a lost-dispatch re-drive from a failure retry.
        events: [
          ...(existing.events ?? []),
          lostStepEvent(this.clock(), reAttempt, 'redispatched', evidence),
        ],
      });
      if (!claimed) {
        return this.callRemote(
          runId,
          seq,
          step,
          input,
          queue,
          transport,
          undefined,
          admission,
          runNamespace,
          parallelGroup,
        );
      }
      await this.dispatchRemoteTask({
        runId,
        seq,
        name: step.name,
        stepId: existing.stepId ?? stepId(runId, seq),
        group: existing.workerGroup ?? stepGroup(step, runNamespace),
        input: existing.input,
        priority: admission?.priority,
        attempt: reAttempt,
        transport,
        // Keyed like every other dispatch, so a broker can tell this attempt's job apart (and the
        // next recovery pass can look it up).
        enqueuedAt: reEnqueuedAt,
        // A fan's steps are joined by its barrier, not a parked body: their results stay shared.
        replyHere: parallelGroup === undefined,
      });
      if (evidence !== undefined) {
        console.warn(
          `[adonis-durable] recovered lost step "${step.name}" of run ${runId} (seq ${seq}): re-dispatched as attempt ${reAttempt} — ${evidence}`,
        );
      }
      this.emit({
        type: 'step.started',
        runId,
        seq,
        name: step.name,
        kind: 'remote',
        redispatched: true,
      });
      throw new WorkflowSuspended(
        nextDeadline === undefined
          ? this.recoveryWakeAt(reEnqueuedAt.getTime())
          : this.stepLeaseWakeAt(nextDeadline),
        [seq],
      );
    }

    // Durable retry: a failed attempt re-dispatches up to `retries`, spacing attempts by `backoff` —
    // unless the worker marked the error non-retryable (a deterministic verdict like a declined card).
    // The retry deadline is stamped on the failed checkpoint as `wakeAt` (clock-space, persisted) the
    // first time we see it, so it's stable across replays and survives a crash.
    let attempt = 1;
    if (existing?.status === 'failed') {
      const maxAttempts = Math.max(1, step.retries ?? 1);
      const retryable = existing.error?.retryable !== false;
      if (!retryable || existing.attempts >= maxAttempts) throw new RemoteStepError(existing.error);
      // A deadline further out than this backoff could ever reach from now is not one this branch
      // stamped: it is the lost-dispatch lease the row carried while `pending`, left on it by a store
      // whose settle keeps `wakeAt` (or a row settled before the settle cleared it). Retrying on it
      // would delay the retry by up to `remoteRedispatchMs` instead of the step's backoff (#599).
      if (
        existing.wakeAt != null &&
        existing.wakeAt > this.clock() + backoffDelay(existing.attempts, { ...step, jitter: false })
      ) {
        existing = { ...existing, wakeAt: undefined };
      }
      if (existing.wakeAt == null) {
        const wakeAt = this.clock() + backoffDelay(existing.attempts, step);
        await this.store.saveCheckpoint({ ...existing, wakeAt });
        throw new WorkflowSuspended(wakeAt);
      }
      if (this.clock() < existing.wakeAt) throw new WorkflowSuspended(existing.wakeAt);
      attempt = existing.attempts + 1;
    }

    const id = stepId(runId, seq);
    // Flow control: a queued call that can't be admitted (concurrency/rate) does NOT dispatch — the
    // run re-suspends with the queue's retry time and the timer poller re-tries admission later, so
    // the limit is durable. The admitted slot is released when the result lands (completeRemoteResult).
    let admittedQueue: string | undefined;
    if (queue && this.admission.handles(queue)) {
      // Admission carries the per-call priority + fairness key (default the runId so each run is its
      // own fairness bucket), and the stepId as a STABLE waiter id so the backend tracks one waiter
      // across this call's durable retries. Ordering lives in the backend (in-process by default, or
      // global) — this is the dispatch/admission layer, not the positional replay path.
      const decision = await this.admission.tryAdmit(queue, {
        priority: admission?.priority,
        key: admission?.fairnessKey ?? runId,
        waiterId: id,
      });
      if (!decision.ok) {
        // Remember this run as blocked on `queue` so a freed-slot signal can wake it early.
        const waiters = this.queueWaiters.get(queue) ?? new Set<string>();
        waiters.add(runId);
        this.queueWaiters.set(queue, waiters);
        throw new WorkflowSuspended(decision.retryAt);
      }
      this.queueWaiters.get(queue)?.delete(runId);
      // Bounded: the result (and so the delete) may land on another pod, which releases the slot
      // from the checkpoint's durable `queue` — this map is only the legacy fallback.
      setBounded(this.stepQueue, id, queue);
      admittedQueue = queue;
    }

    // Optional runtime schema: validate only when the def carries one (a bare `@Step()` / string-name
    // call carries none — the engine passes the input through untouched then).
    const validInput = step.input
      ? await validateStandard(step.input, input, `step "${step.name}" input`, 'invalid_input')
      : input;
    // Routing token: BY NAME (sanitized for brokers), optionally partition-suffixed. Computed once and
    // used at BOTH the checkpoint's workerGroup and the dispatched task's routing `group`, so the same
    // token the worker subscribes to per handler name serves this step.
    const token = stepGroup(step, runNamespace);
    // Capability/protocol guard (design §7.5): if the live fleet on this token can't run the step,
    // throw WorkflowBlocked BEFORE the pending checkpoint + dispatch — so the run parks `blocked`
    // (recovered by the blocked poll) instead of writing a `pending` row a `WorkflowSuspended` re-drive
    // would mistake for "already dispatched" and wait on forever. A no-op when no descriptors exist.
    await this.ensureRoutable(token, step.requires);
    const enqueuedAt = new Date();
    // Persist the pending checkpoint BEFORE dispatching, so a fast result always finds it to complete.
    await this.store.saveCheckpoint({
      runId,
      seq,
      name: step.name,
      kind: 'remote',
      stepId: id,
      status: 'pending',
      input: validInput,
      attempts: attempt,
      workerGroup: token,
      // Persist which flow-control queue this step's admitted slot belongs to, so the slot is
      // released by WHICHEVER instance receives the result — the in-memory stepQueue map only
      // covers the dispatching pod, and a slot released by no one starves the queue fleet-wide.
      queue: admittedQueue,
      ...(parallelGroup !== undefined ? { parallelGroup } : {}),
      ...(this.pool.isOnDemand(transport) ? { transport } : {}),
      enqueuedAt,
      startedAt: enqueuedAt, // placeholders until the worker result lands
      finishedAt: enqueuedAt,
    });
    await this.dispatchRemoteTask({
      runId,
      seq,
      name: step.name,
      stepId: id,
      group: token,
      input: validInput,
      priority: admission?.priority,
      attempt,
      transport,
      enqueuedAt,
      replyHere: parallelGroup === undefined,
    });
    this.emit({ type: 'step.started', runId, seq, name: step.name, kind: 'remote' });
    throw new WorkflowSuspended(undefined, [seq]);
  }

  /**
   * {@link callRemote}'s first dispatch of a step, written with
   * {@link StateStore.insertCheckpointIfAbsent}: resolves whether it wrote the `pending` row and
   * dispatched. `false` when the position already has a row, or when no live worker can take the
   * step (the read-first path then decides, so a step that is in fact done is never blocked).
   */
  private async dispatchIfAbsent<TInput>(
    runId: string,
    seq: number,
    step: StepDef<TInput, unknown>,
    input: TInput,
    transport: string | undefined,
    admission: { priority?: number | undefined; fairnessKey?: string | undefined } | undefined,
    runNamespace: string | undefined,
    parallelGroup: string | undefined,
  ): Promise<boolean> {
    const validInput = step.input
      ? await validateStandard(step.input, input, `step "${step.name}" input`, 'invalid_input')
      : input;
    const token = stepGroup(step, runNamespace);
    try {
      await this.ensureRoutable(token, step.requires);
    } catch (err) {
      if (err instanceof WorkflowBlocked) return false;
      throw err;
    }
    const id = stepId(runId, seq);
    const enqueuedAt = new Date();
    const checkpoint: StepCheckpoint = {
      runId,
      seq,
      name: step.name,
      kind: 'remote',
      stepId: id,
      status: 'pending',
      input: validInput,
      attempts: 1,
      workerGroup: token,
      ...(parallelGroup !== undefined ? { parallelGroup } : {}),
      ...(this.pool.isOnDemand(transport) ? { transport } : {}),
      enqueuedAt,
      startedAt: enqueuedAt, // placeholders until the worker result lands
      finishedAt: enqueuedAt,
    };
    const dispatch = () =>
      this.dispatchRemoteTask({
        runId,
        seq,
        name: step.name,
        stepId: id,
        group: token,
        input: validInput,
        priority: admission?.priority,
        attempt: 1,
        transport,
        enqueuedAt,
        replyHere: parallelGroup === undefined,
      });
    const started = () =>
      this.emit({ type: 'step.started', runId, seq, name: step.name, kind: 'remote' });
    if (
      parallelGroup === undefined &&
      this.holdStep(runId, {
        checkpoint,
        send: () => {
          started();
          return dispatch().then(
            () => true,
            (err) => {
              // The turn that called the step has parked: the failed send settles the step instead, and
              // its retries or the body handle it as they would the worker's failure. Not awaited: it
              // resumes the run, behind the turn this send is part of.
              this.trackEffect(
                this.completeRemoteResult({
                  runId,
                  seq,
                  stepId: id,
                  status: 'failed',
                  error: {
                    message: `could not dispatch step "${step.name}": ${
                      err instanceof Error ? err.message : String(err)
                    }`,
                    retryable: true,
                  },
                }),
              );
              return false;
            },
          );
        },
      })
    ) {
      return true;
    }
    const insert = this.store.insertCheckpointIfAbsent as NonNullable<
      StateStore['insertCheckpointIfAbsent']
    >;
    if (!(await insert.call(this.store, checkpoint))) return false;
    await dispatch();
    started();
    return true;
  }

  /**
   * Hold a step's `pending` row for the suspend of the turn that called it, which is usually the very
   * next thing that turn does: one commit instead of two. `false` when it cannot be held (no turn to
   * carry it, a store that does not fold). A turn that does not suspend within a few rounds of the
   * event loop is still running something else beside this step, so the row is written, and the step
   * sent, on its own ({@link writeHeldSteps}).
   */
  private holdStep(runId: string, step: HeldStep): boolean {
    if (
      !this.carryingTurns.has(runId) ||
      !this.store.foldsTurnWrites ||
      !this.store.settleTurn ||
      !this.store.renewCheckpointLease
    ) {
      return false;
    }
    // Its own deadline on the row is the lost-dispatch lease there.
    if (this.remoteRedispatchMs != null) return false;
    const entry = this.heldSteps.get(runId) ?? { held: [], writing: new Set() };
    if (entry.held.length >= HELD_STEPS_MAX) return false;
    this.heldSteps.set(runId, entry);
    entry.held.push(step);
    let rounds = 3;
    const wait = () => {
      if (!entry.held.includes(step)) return;
      rounds -= 1;
      if (rounds > 0) setImmediate(wait);
      else this.writeHeldSteps(runId);
    };
    setImmediate(wait);
    return true;
  }

  private noteUnconfirmedSend(cp: StepCheckpoint): void {
    const deadline = cp.wakeAt as number;
    this.unconfirmedSends.set(`${cp.runId}:${cp.seq}`, {
      runId: cp.runId,
      seq: cp.seq,
      deadline,
      at: Date.now(),
    });
    this.armConfirm();
  }

  private armConfirm(): void {
    if (this.confirmTimer !== undefined || this.unconfirmedSends.size === 0) return;
    this.confirmTimer = setTimeout(() => {
      this.confirmTimer = undefined;
      this.trackEffect(this.confirmSends(this.leaseMs / 3).finally(() => this.armConfirm()));
    }, this.leaseMs / 6);
    this.confirmTimer.unref?.();
  }

  /**
   * Take the deadline off the rows of steps that were sent at least `olderThanMs` ago and have no
   * result yet. A step that finishes sooner costs nothing here: its settle clears the deadline. Well
   * within the lease, so a slow step of a live instance is never taken for an unsent one.
   */
  private async confirmSends(olderThanMs: number): Promise<void> {
    const before = Date.now() - olderThanMs;
    const due: Array<[string, { runId: string; seq: number; deadline: number }]> = [];
    for (const entry of this.unconfirmedSends) {
      if (entry[1].at > before) break; // in the order they were sent
      due.push(entry);
    }
    for (let i = 0; i < due.length; i += 50) {
      await Promise.all(
        due.slice(i, i + 50).map(async ([key, { runId, seq, deadline }]) => {
          try {
            await this.store.renewCheckpointLease?.(runId, seq, deadline, undefined);
            this.unconfirmedSends.delete(key);
          } catch {
            // Tried again at the next round.
          }
        }),
      );
    }
  }

  /**
   * A `pending` step whose row says it may never have been sent, past that row's deadline: the
   * instance that parked the run died before the send, or right after it. Send it again under the same
   * key, unless this instance knows it was sent or the broker still holds it, and clear the deadline.
   */
  private async sendUnconfirmedStep(
    cp: StepCheckpoint,
    transport: string | undefined,
    priority: number | undefined,
  ): Promise<void> {
    const id = cp.stepId ?? stepId(cp.runId, cp.seq);
    const group = cp.workerGroup ?? sanitizeQueueToken(cp.name);
    if (!this.unconfirmedSends.has(`${cp.runId}:${cp.seq}`)) {
      const presence = await this.pool.inspectDispatch(
        {
          runId: cp.runId,
          seq: cp.seq,
          stepId: id,
          name: cp.name,
          group,
          attempt: cp.attempts,
          key: dispatchKey(id, cp.attempts, cp.enqueuedAt),
        },
        transport,
      );
      if (presence.state !== 'held') {
        await this.dispatchRemoteTask({
          runId: cp.runId,
          seq: cp.seq,
          name: cp.name,
          stepId: id,
          group,
          input: cp.input,
          attempt: cp.attempts,
          priority,
          transport,
          enqueuedAt: cp.enqueuedAt,
          replyHere: true,
        });
        this.emit({
          type: 'step.started',
          runId: cp.runId,
          seq: cp.seq,
          name: cp.name,
          kind: 'remote',
          redispatched: true,
        });
        console.warn(
          `[adonis-durable] sent step "${cp.name}" of run ${cp.runId} (seq ${cp.seq}) again: the instance that recorded it died before confirming it was sent (a step that did reach a worker may run twice)`,
        );
      }
    }
    // After the send: dying in between only repeats it.
    await this.store.renewCheckpointLease?.(cp.runId, cp.seq, cp.wakeAt, undefined);
    this.unconfirmedSends.delete(`${cp.runId}:${cp.seq}`);
  }

  /** Write the rows a turn still holds and send their steps, without waiting for its suspend. */
  private writeHeldSteps(runId: string): void {
    const entry = this.heldSteps.get(runId);
    if (!entry) return;
    for (const step of entry.held.splice(0)) {
      const insert = this.store.insertCheckpointIfAbsent as NonNullable<
        StateStore['insertCheckpointIfAbsent']
      >;
      const write = insert
        .call(this.store, step.checkpoint)
        .then(async (wrote) => {
          if (wrote) {
            await step.send();
            return;
          }
          // A row this turn did not see is there: its next turn reads it.
          this.trackEffect(this.resumeImplicit(runId));
        })
        .catch((cause) => {
          entry.error ??= { cause };
        })
        .finally(() => entry.writing.delete(write));
      entry.writing.add(write);
    }
  }

  /**
   * The rows left for this turn's suspend to carry, once the ones being written on their own are in.
   * With `carry` false (the turn ends another way) those are written on their own too. Throws what a
   * write threw: the turn must not park on a step that was never recorded.
   */
  private async takeHeldSteps(runId: string, carry: boolean): Promise<HeldStep[]> {
    const entry = this.heldSteps.get(runId);
    if (!entry) return [];
    if (!carry) this.writeHeldSteps(runId);
    const held = entry.held.splice(0);
    while (entry.writing.size > 0) await Promise.all(entry.writing);
    this.heldSteps.delete(runId);
    if (entry.error) throw entry.error.cause;
    return held;
  }

  /**
   * `ctx.all` over a `@Step`: one durable step per input, dispatched together, joined once. The ctx
   * reserves the whole position block up front, so replay re-derives the same seqs.
   *
   * Each turn reads the fan's checkpoints fresh, hands every step that already has one to
   * {@link callRemote} (which owns the completed / pending / failed-retry rules), and sends the steps
   * nobody has sent yet: all of them, or with `concurrency`, the next wave once the last one has
   * drained. New steps are written `pending` BEFORE any is dispatched, so a turn that runs after a
   * fast result finds them already sent instead of sending them again. The suspension carries the
   * fan's block, not its seqs, so the join barrier ({@link stepFanStillRunning}) and
   * {@link recheckStepFans} wake the parent once per wave, not once per result.
   */
  private async callRemoteAll<TInput, TOutput>(
    runId: string,
    positions: number[],
    step: StepDef<TInput, TOutput>,
    inputs: TInput[],
    opts: {
      mode: 'waitAll' | 'failFast';
      concurrency?: number | undefined;
      transport?: string | undefined;
      admission?: { priority?: number | undefined; fairnessKey?: string | undefined };
      settle?: boolean | undefined;
    },
    runNamespace?: string | undefined,
  ): Promise<TOutput[] | Settled<TOutput>[]> {
    if (step.timeoutMs) {
      throw new Error(
        `ctx.all: step "${step.name}" has a liveness timeoutMs; a step fan needs durable steps`,
      );
    }
    if (
      opts.concurrency !== undefined &&
      (!Number.isInteger(opts.concurrency) || opts.concurrency < 1)
    ) {
      throw new Error(`ctx.all: concurrency must be a positive integer, got ${opts.concurrency}`);
    }
    if (this.pool.size === 0) throw new Error('remote steps require a Transport');
    const first = positions[0] as number;
    const last = positions[positions.length - 1] as number;
    const group = stepFanGroup(first, positions.length, opts.mode);
    const bySeq = new Map<number, StepCheckpoint>();
    for (const cp of await this.store.listCheckpoints(runId)) {
      if (cp.seq >= first && cp.seq <= last) bySeq.set(cp.seq, cp);
    }

    const outputs: TOutput[] = new Array(inputs.length);
    const failures: GatherItemFailure[] = [];
    const unsent: number[] = [];
    let inFlight = 0;
    let highest = -1;
    let wakeAt: number | undefined;
    for (let i = 0; i < inputs.length; i += 1) {
      const seq = positions[i] as number;
      const cp = bySeq.get(seq);
      if (!cp) {
        unsent.push(i);
        continue;
      }
      if (cp.name !== step.name) throw new NonDeterminismError(runId, seq, step.name, cp.name);
      if (seq > highest) highest = seq;
      if (cp.status === 'completed') {
        outputs[i] = cp.output as TOutput;
        continue;
      }
      // Still out, and nothing to write for it: this turn read it a moment ago, so it waits on it
      // without reading it again. A result landing since then wakes the run once this turn ends.
      if (cp.status === 'pending' && this.stepIsWaiting(cp)) {
        inFlight += 1;
        if (cp.wakeAt != null) {
          const at = this.stepLeaseWakeAt(cp.wakeAt);
          wakeAt = Math.min(wakeAt ?? at, at);
        }
        continue;
      }
      try {
        outputs[i] = await this.callRemote(
          runId,
          seq,
          step,
          inputs[i] as TInput,
          undefined,
          opts.transport,
          undefined,
          opts.admission,
          runNamespace,
          group,
        );
      } catch (err) {
        if (err instanceof WorkflowSuspended) {
          inFlight += 1;
          if (err.wakeAt !== undefined) wakeAt = Math.min(wakeAt ?? err.wakeAt, err.wakeAt);
        } else if (err instanceof RemoteStepError) {
          const failure = {
            index: i,
            id: stepId(runId, seq),
            error: err.message,
            ...codeAndDetails(err),
          };
          if (opts.mode === 'failFast') throw new GatherError([failure], inputs.length);
          failures.push(failure);
        } else {
          throw err;
        }
      }
    }

    // Read with nothing in flight: a fan wake asking to look at it this far has been seen.
    if (inFlight === 0 && highest >= 0) {
      const settled = this.turnSettledFans.get(runId);
      settled?.set(first, Math.max(settled.get(first) ?? highest, highest));
    }
    const batch =
      inFlight > 0
        ? []
        : opts.concurrency === undefined
          ? unsent
          : unsent.slice(0, opts.concurrency);
    if (batch.length > 0) {
      const lease = await this.sendStepFan(
        runId,
        positions,
        step,
        inputs,
        batch,
        group,
        opts,
        runNamespace,
      );
      if (lease !== undefined) {
        const at = this.stepLeaseWakeAt(lease);
        wakeAt = Math.min(wakeAt ?? at, at);
      }
    }

    if (inFlight + batch.length > 0) {
      throw new WorkflowSuspended(wakeAt, undefined, undefined, [{ from: first, to: last }]);
    }
    if (opts.settle) {
      const failed = new Map(failures.map((f) => [f.index, f]));
      // `outputs` has a hole at every failed index, which `map` would skip.
      return Array.from(outputs, (value, i): Settled<TOutput> => {
        const f = failed.get(i);
        if (!f) return { status: 'fulfilled', value };
        const { index: _index, ...rejected } = f;
        return { status: 'rejected', ...rejected };
      });
    }
    if (failures.length > 0) throw new GatherError(failures, inputs.length);
    return outputs;
  }

  /**
   * The clock time a pending step's silence is measured from: its last persisted heartbeat, or its
   * (re-)dispatch when it has none since.
   */
  private lastSignOfLife(cp: StepCheckpoint): number {
    return Math.max(cp.enqueuedAt.getTime(), cp.lastHeartbeatAt?.getTime() ?? 0);
  }

  /** Whether `cp` has been silent past the lost-step recovery window (no I/O: a turn's quick check). */
  private silentPastRecoveryWindow(cp: StepCheckpoint): boolean {
    const window = this.lostStepRecoveryMs;
    if (window === undefined || cp.kind !== 'remote' || cp.status !== 'pending') return false;
    // Wall time: `enqueuedAt` and `lastHeartbeatAt` are wall-clock stamps (a Date, a worker's `at`).
    return Date.now() - this.lastSignOfLife(cp) >= window;
  }

  /**
   * The wake a run parked on a pending step under the lost-step recovery takes: none while the
   * `reconcileMs` re-drive replays it anyway (every 5 min by default, the pass the recovery rides
   * on), else the moment the step's silence reaches the window, so the recovery still gets its look.
   */
  private recoveryWakeAt(lastSign: number): number | undefined {
    const window = this.lostStepRecoveryMs;
    if (window === undefined || this.reconcileMs !== undefined) return undefined;
    return Math.max(lastSign + window, this.clock() + Math.ceil(window / 2));
  }

  /**
   * The lost-step recovery's verdict on a `pending` remote step (see
   * {@link WorkflowEngineDeps.lostStepRecoveryMs}): `evidence` (a log-ready sentence) when it is
   * lost and is to be re-dispatched, else the wake to park the run on. Lost takes all of:
   *  1. silence: no heartbeat (the worker's automatic liveness beats included) for the window;
   *  2. this engine has been up past {@link LOST_STEP_BOOT_GRACE_MS} (a result waiting from an
   *     outage is consumed first);
   *  3. every live worker of the step's group sends liveness beats, or none is live: a worker that
   *     does not (an older SDK, a Python worker) may be running a long step without a beat;
   *  4. the broker no longer holds the job ({@link Transport.inspectDispatch} says `gone` on every
   *     transport of the pool).
   * A step silent past the window that misses 2–4 is logged once per attempt, with the reason, and
   * left to `durable:runs --stale` / `onStalled`. Never throws: a failed read is "no evidence".
   */
  private async lostStepVerdict(
    cp: StepCheckpoint,
    transport: string | undefined,
  ): Promise<{ evidence?: string; wakeAt?: number | undefined }> {
    const window = this.lostStepRecoveryMs;
    const lastSign = this.lastSignOfLife(cp);
    const wakeAt = this.recoveryWakeAt(lastSign);
    if (window === undefined || !this.silentPastRecoveryWindow(cp)) return { wakeAt };
    const silentMs = Date.now() - lastSign;
    const age = `no heartbeat for ${shortDuration(silentMs)} (window ${shortDuration(window)})`;
    const skip = (reason: string): { wakeAt: number | undefined } => {
      const key = `${cp.stepId}|${cp.attempts}`;
      if (!this.lostStepSkipsLogged.has(key)) {
        setBounded(this.lostStepSkipsLogged, key, true);
        console.warn(
          `[adonis-durable] step "${cp.name}" of run ${cp.runId} (seq ${cp.seq}, attempt ${cp.attempts}) is silent — ${age} — but is not re-dispatched: ${reason}. It shows in \`durable:runs --stale\`.`,
        );
      }
      return { wakeAt };
    };
    const grace = Math.min(window, LOST_STEP_BOOT_GRACE_MS);
    if (this.clock() - this.bootedAt < grace) return { wakeAt };
    const token = cp.workerGroup ?? sanitizeQueueToken(cp.name);
    let health: GroupHealth | undefined;
    try {
      health = await this.pool.groupHealth(token);
    } catch {
      health = undefined;
    }
    if (!health) return skip(`no transport reports the workers of group "${token}"`);
    const beats = new Map<string, boolean>();
    for (const worker of health.liveWorkers) {
      const sends =
        (worker.status as { stepLiveness?: unknown } | undefined)?.stepLiveness === true;
      beats.set(worker.instanceId, (beats.get(worker.instanceId) ?? false) || sends);
    }
    const silentKind = [...beats].filter(([, sends]) => !sends).map(([id]) => id);
    if (silentKind.length > 0) {
      return skip(
        `live worker(s) ${silentKind.slice(0, 3).join(', ')} of group "${token}" do not send liveness beats (an older SDK?), so the silence proves nothing`,
      );
    }
    const presence = await this.pool.inspectDispatch(
      {
        runId: cp.runId,
        seq: cp.seq,
        stepId: cp.stepId ?? stepId(cp.runId, cp.seq),
        name: cp.name,
        group: token,
        attempt: cp.attempts,
        key: dispatchKey(cp.stepId ?? stepId(cp.runId, cp.seq), cp.attempts, cp.enqueuedAt),
      },
      transport,
    );
    if (presence.state === 'held') {
      // Still queued or active: the broker (or its stalled-job handling) delivers it. Not logged —
      // a step waiting behind a backlog is not a stranded one.
      return { wakeAt };
    }
    if (presence.state === 'unknown') return skip(`the broker cannot tell (${presence.detail})`);
    const fleet =
      beats.size === 0
        ? `no live worker on group "${token}"`
        : `${beats.size} live worker(s) on group "${token}", all sending liveness beats`;
    return { evidence: `${age}; ${fleet}; broker: ${presence.detail}` };
  }

  /**
   * Whether a `pending` step a turn just read only waits for its result: {@link callRemote} would
   * suspend on it without writing (no redispatch deadline to stamp, the one stamped not yet due).
   */
  private stepIsWaiting(cp: StepCheckpoint): boolean {
    // Silent past the lost-step recovery window: `callRemote` looks for the evidence it is lost.
    if (this.remoteRedispatchMs == null) {
      return cp.wakeAt == null && !this.silentPastRecoveryWindow(cp);
    }
    return cp.wakeAt != null && this.clock() < cp.wakeAt;
  }

  /** Write a round of a step fan's checkpoints: one call where the store batches, else chunked. */
  private async saveFanCheckpoints(checkpoints: StepCheckpoint[]): Promise<void> {
    if (this.store.saveCheckpoints) {
      await this.store.saveCheckpoints(checkpoints);
      return;
    }
    for (let at = 0; at < checkpoints.length; at += STEP_FAN_CHUNK) {
      await Promise.all(
        checkpoints.slice(at, at + STEP_FAN_CHUNK).map((cp) => this.store.saveCheckpoint(cp)),
      );
    }
  }

  /**
   * Write the `pending` checkpoints of a step fan's new steps and dispatch them, in rounds of
   * {@link STEP_FAN_SEND_ROUND}: a round's steps are dispatched once its checkpoints commit, while the
   * next round's are written. One {@link StateStore.saveCheckpoints} call and one
   * {@link TransportPool.dispatchMany} per round, where the store and transport have them. With the
   * lost-dispatch self-heal on, each step is written with its lease already stamped, and the lease is
   * returned for the run to park on.
   *
   * No result can wake the run before every round is written: the run is `running` under this
   * turn's lease until the turn suspends. A send cut short leaves the unwritten steps without a
   * checkpoint, and the replay sends them once the written ones settle.
   */
  private async sendStepFan<TInput, TOutput>(
    runId: string,
    positions: number[],
    step: StepDef<TInput, TOutput>,
    inputs: TInput[],
    batch: number[],
    group: string,
    opts: {
      transport?: string | undefined;
      admission?: { priority?: number | undefined; fairnessKey?: string | undefined };
    },
    runNamespace?: string | undefined,
  ): Promise<number | undefined> {
    const token = stepGroup(step, runNamespace);
    await this.ensureRoutable(token, step.requires);
    const input = (i: number): unknown | Promise<unknown> =>
      step.input
        ? validateStandard(step.input, inputs[i], `step "${step.name}" input`, 'invalid_input')
        : inputs[i];
    const validInputs = new Map<number, unknown>();
    for (const i of batch) validInputs.set(i, await input(i));
    const enqueuedAt = new Date();
    const lease =
      this.remoteRedispatchMs == null ? undefined : this.clock() + this.remoteRedispatchMs;
    const checkpoints = batch.map((i): StepCheckpoint => {
      const seq = positions[i] as number;
      return {
        runId,
        seq,
        name: step.name,
        kind: 'remote',
        stepId: stepId(runId, seq),
        status: 'pending',
        input: validInputs.get(i),
        attempts: 1,
        workerGroup: token,
        parallelGroup: group,
        ...(this.pool.isOnDemand(opts.transport) ? { transport: opts.transport } : {}),
        enqueuedAt,
        startedAt: enqueuedAt,
        finishedAt: enqueuedAt,
        ...(lease !== undefined ? { wakeAt: lease } : {}),
      };
    });
    const traceparent = this.traceparent?.();
    const context = this.context?.();
    const liveness = this.livenessBeatMs;
    const dispatches: Promise<void>[] = [];
    try {
      for (let from = 0; from < checkpoints.length; from += STEP_FAN_SEND_ROUND) {
        const round = checkpoints.slice(from, from + STEP_FAN_SEND_ROUND);
        await this.saveFanCheckpoints(round);
        const dispatch = this.pool.dispatchMany(
          round.map(
            (cp): Omit<KeyedTask, 'transport'> => ({
              runId,
              seq: cp.seq,
              name: step.name,
              stepId: cp.stepId as string,
              group: token,
              input: cp.input,
              traceparent,
              context,
              priority: opts.admission?.priority,
              lazyPickupBeat: true,
              ...(liveness !== undefined ? { livenessBeatMs: liveness } : {}),
              attempt: 1,
              [DISPATCH_KEY]: dispatchKey(cp.stepId as string, 1, enqueuedAt),
            }),
          ),
          opts.transport,
        );
        // Awaited below; a rejection is not left unhandled while the next round is written.
        dispatch.catch(() => {});
        dispatches.push(dispatch);
      }
    } finally {
      await Promise.allSettled(dispatches);
    }
    await Promise.all(dispatches);
    for (const cp of checkpoints) {
      this.emit({ type: 'step.started', runId, seq: cp.seq, name: step.name, kind: 'remote' });
    }
    if (lease !== undefined) {
      this.noteFanLease(
        runId,
        checkpoints.map((cp) => cp.seq),
        lease,
      );
    }
    return lease;
  }

  /**
   * Enqueue a remote step task to its worker group via the transport pool. Shared by the initial
   * dispatch, the opt-in self-heal re-dispatch (see `remoteRedispatchMs`), and the explicit
   * {@link redispatchPending}. Carries the current trace/context so a re-dispatch is traceable.
   */
  private dispatchRemoteTask(task: {
    /** Ask for the result back here (a single `ctx.step` the body may be parked on). */
    replyHere?: boolean | undefined;
    runId: string;
    seq: number;
    name: string;
    stepId: string;
    group: string;
    input: unknown;
    attempt: number;
    priority?: number | undefined;
    transport?: string | undefined;
    /** When the step's `pending` checkpoint was enqueued: keys the dispatch (see `dispatch-key.ts`). */
    enqueuedAt?: Date | undefined;
  }): Promise<void> {
    const remote: Omit<KeyedTask, 'transport'> = {
      runId: task.runId,
      seq: task.seq,
      name: task.name,
      stepId: task.stepId,
      group: task.group,
      input: task.input,
      traceparent: this.traceparent?.(),
      context: this.context?.(),
      priority: task.priority,
      attempt: task.attempt,
      ...(task.replyHere && this.repliesRouted && !this.draining
        ? { replyTo: this.instanceId }
        : {}),
      // Every task sent here is durably suspended on (a `timeoutMs` step dispatches elsewhere), so it
      // asks for liveness beats whenever a silence window judges it.
      ...(this.livenessBeatMs !== undefined ? { livenessBeatMs: this.livenessBeatMs } : {}),
      // Nothing here waits on a pickup beat (no `timeoutMs` window to hand over), so, as for a fan
      // step, it is sent once the step has run a second, not for one that settles sooner: one Redis
      // publish (or heartbeat row) less per step, to every engine. Not under a silence window short
      // enough for that second to matter.
      ...(this.lazyPickupBeat ? { lazyPickupBeat: true } : {}),
    };
    if (task.enqueuedAt)
      remote[DISPATCH_KEY] = dispatchKey(task.stepId, task.attempt, task.enqueuedAt);
    return this.pool.dispatch(remote, task.transport);
  }

  /**
   * Whether this turn of `run` may run in a sticky continuation (see `sticky-continuation.ts`). Not
   * while the engine drains, nor with a compensating cancel requested for the run.
   */
  private stickyEligible(run: WorkflowRun): boolean {
    return this.sticky.enabled && !this.draining && !this.cancelRequested.has(run.id);
  }

  /**
   * The continuation this instance parked for `run`, if it is still the run's latest turn: the run
   * is `suspended` with the very stamp this instance's suspend wrote, on the same body and version.
   * Any other settle in between (another instance's turn, a retry, a cancel) changed the stamp, and
   * the run replays instead. Taking it removes it from the cache.
   */
  private takeContinuation(run: WorkflowRun, fn: WorkflowFn): StickyContinuation | undefined {
    const cont = this.sticky.take(run.id);
    if (!cont) return undefined;
    const valid =
      cont.fn === fn &&
      cont.workflowVersion === run.workflowVersion &&
      run.status === 'suspended' &&
      cont.stamp !== undefined &&
      run.updatedAt.getTime() === cont.stamp;
    if (!valid) {
      this.sticky.misses += 1;
      return undefined;
    }
    this.sticky.hits += 1;
    return cont;
  }

  /** Keep `cont` (parked, detached) for the run's next turn here, stamped with its suspend write. */
  private keepContinuation(cont: StickyContinuation, stamp: number): void {
    if (cont.unusable) return;
    cont.stamp = stamp;
    // Everything up to the park point is consumed; later positions read the store.
    cont.replay.clear();
    this.sticky.put(cont);
  }

  /**
   * The checkpoints of the steps `cont` is parked on, as a replay would see them: in one read when
   * the store batches, and without the input of a step that completed (what
   * {@link StateStore.getCheckpointsForSettle} leaves out). A step still open or failed is read
   * whole, since a re-dispatch or a retry sends its input again.
   */
  private async readParked(
    runId: string,
    cont: StickyContinuation,
  ): Promise<Map<number, StepCheckpoint | null>> {
    const fresh = new Map<number, StepCheckpoint | null>();
    for (const seq of cont.parked.keys()) fresh.set(seq, cont.hints.get(seq) ?? null);
    cont.hints.clear();
    const seqs = [...fresh].flatMap(([seq, cp]) => (cp ? [] : [seq]));
    if (seqs.length === 0) return fresh;
    const lean = this.store.getCheckpointsForSettle ?? this.store.getCheckpoints;
    if (lean) {
      for (const cp of await lean.call(this.store, runId, seqs)) fresh.set(cp.seq, cp);
    } else {
      for (const seq of seqs) fresh.set(seq, await this.store.getCheckpoint(runId, seq));
    }
    if (lean === this.store.getCheckpointsForSettle) {
      for (const seq of seqs) {
        const cp = fresh.get(seq);
        if (cp && cp.status !== 'completed') {
          fresh.set(seq, await this.store.getCheckpoint(runId, seq));
        }
      }
    }
    return fresh;
  }

  /** A turn's read of its run's checkpoints: {@link StateStore.listCheckpointsForReplay}, or every
   *  column through {@link StateStore.listCheckpoints} on a store without it. */
  private replayCheckpoints(runId: string): Promise<StepCheckpoint[]> {
    return this.store.listCheckpointsForReplay
      ? this.store.listCheckpointsForReplay(runId)
      : this.store.listCheckpoints(runId);
  }

  /**
   * Complete a durable remote step from its worker result and resume the run — runs on whichever
   * instance receives the result (the dispatching one may be gone), so the run is crash/scale-safe.
   *
   * The checkpoint settle is AWAITED, but the resume is FIRE-AND-FOREGET (tracked for `drain`,
   * rejection-captured). Awaiting the resumed turn here wedged the transport's serial results loop:
   * the turn can itself await the NEXT remote step in-memory (a `timeoutMs` step dispatches and parks
   * on its `pending` waiter), whose result arrives on that SAME loop — so the first result's job was
   * never acked and the awaited second result queued behind it, a self-deadlock broken only when the
   * step's liveness timer fired. Settling first means the ack (`completeJob` / row delete, which runs
   * when this handler returns) always lands promptly and the next result is consumed.
   *
   * At-least-once resume is preserved via run STATE, not by holding the job: the checkpoint is
   * durably settled before the resume is kicked, and the run stays `suspended` with its reconcile
   * `wakeAt` — so if this process dies mid-turn, or the background resume throws (a pod without this
   * workflow registered, a transient store error), `resumeDueTimers` re-drives it. Resuming twice is
   * safe (the run lease admits one executor and replay is positional); dropping the drive is not, so
   * the background resume is tracked (never an untracked floating promise) and its rejection captured
   * (never an unhandled rejection) — a failure warns and surfaces as a still-`suspended` run that
   * recovery re-drives, never as a silent strand.
   */
  /** {@link StateStore.saveCheckpointIfPending}, or a plain save on a store without it. */
  private async savePendingCheckpoint(checkpoint: StepCheckpoint): Promise<boolean> {
    if (this.store.saveCheckpointIfPending) return this.store.saveCheckpointIfPending(checkpoint);
    await this.store.saveCheckpoint(checkpoint);
    return true;
  }

  /**
   * Settle a durable step result and (barrier permitting) resume its run in the background.
   *
   * One run's results are settled in batches: the first starts a batch, and the ones that arrive
   * while it is being written (with `resultConcurrency > 1`) form the next, up to
   * {@link RESULT_BATCH_MAX}. A batch of several claims its checkpoints with one
   * {@link StateStore.saveCheckpointsIfPending} call, asks each step fan's barrier once, and resumes
   * the run at most once; a batch of one takes the single-result path unchanged. A result resolves
   * only once its own write committed, so the transport acknowledges nothing that is not durable.
   */
  private completeRemoteResult(result: StepResult): Promise<void> {
    return new Promise((resolve, reject) => {
      const entry: QueuedResult = { result, resolve, reject };
      const queued = this.resultQueues.get(result.runId);
      if (queued) {
        queued.push(entry);
        return;
      }
      const queue = [entry];
      this.resultQueues.set(result.runId, queue);
      void this.drainResultQueue(result.runId, queue);
    });
  }

  /** Settle `queue` (one run's queued results) batch by batch until it is empty, then retire it. */
  private async drainResultQueue(runId: string, queue: QueuedResult[]): Promise<void> {
    // Results delivered in the same tick as the first join its batch.
    await Promise.resolve();
    while (queue.length > 0) {
      const batch = queue.splice(0, RESULT_BATCH_MAX);
      let outcomes: Array<true | { error: unknown }>;
      try {
        outcomes = await this.completeRemoteResults(
          runId,
          batch.map((q) => q.result),
          (from, to) => queue.some(({ result }) => result.seq >= from && result.seq <= to),
        );
      } catch (error) {
        outcomes = batch.map(() => ({ error }));
      }
      batch.forEach((q, i) => {
        const outcome = outcomes[i] ?? true;
        if (outcome === true) q.resolve();
        else q.reject(outcome.error);
      });
    }
    // Same tick as the empty check: a result arriving later starts a new queue.
    this.resultQueues.delete(runId);
  }

  /** The single-result path: settle `result`, then resume its run unless its fan is still running. */
  private async completeOneRemoteResult(
    result: StepResult,
    queuedIn: (from: number, to: number) => boolean,
  ): Promise<void> {
    const settled = await this.settleRemoteCheckpoint(result);
    if (settled === undefined) return;
    const { cp, run } = settled;
    if (await this.stepFanStillRunning(cp, result, queuedIn)) return;
    if (!parseStepFanGroup(cp.parallelGroup)) this.noteSettledHere(result.runId, [cp.seq]);
    await this.resumeOwed(run, result.runId, fanWakeOf(cp, result));
  }

  /**
   * Record `seqs` of `runId` in {@link settledHere}, dropping the entries older than a lease. A key is
   * re-inserted at the end, so the map stays in the order its keys were noted and pruning stops at
   * the first fresh entry.
   */
  private noteSettledHere(runId: string, seqs: number[]): void {
    const now = this.clock();
    for (const seq of seqs) {
      const key = `${runId}:${seq}`;
      this.settledHere.delete(key);
      this.settledHere.set(key, now);
    }
    for (const [key, at] of this.settledHere) {
      if (now - at <= this.leaseMs) break;
      this.settledHere.delete(key);
    }
  }

  /**
   * Resume the run a settled step result owes a turn, and make that turn DURABLE before the result
   * is acknowledged (the caller's return is the acknowledgement).
   *
   * Settling a result does two things — settle the checkpoint, then resume the run — and only the
   * first is durable on its own: the resume runs in the background, so the transport is never held
   * by a turn that awaits another result (the self-deadlock the background resume exists for). A pod
   * SIGKILLed after the acknowledgement and before (or mid-way through) the resumed turn, which keeps
   * the run `suspended` and so is invisible to the orphan sweep, left the run parked on whatever
   * `wakeAt` its last turn wrote — for a step that is the reconcile fallback, minutes out — with
   * nothing else to wake it: the result was already acknowledged, so no redelivery re-drives it.
   *
   * So the acknowledgement waits for one of two things, at most {@link OWED_RESUME_GRACE_MS}:
   *  - the resumed turn ending here: it settled or re-parked the run itself, so nothing is owed any
   *    more — the common case, and it costs no write;
   *  - else ({@link OWED_RESUME_GRACE_MS} passed, or the resume failed) a durable mark: for a
   *    `suspended` run {@link markResumeOwed} pulls its timer in to one lease from now, so every
   *    instance's due-timer poll resumes it once the lease a dying turn may hold has lapsed; for a run
   *    whose turn is still in flight, a {@link requestWake} stamp (see {@link owedDurably}). A resume
   *    refused by another instance's lease already made that stamp, which is then enough.
   * A pod dying while the acknowledgement waits never acknowledged: the transport redelivers the
   * result, whose settled checkpoint re-drives the resume on a live instance.
   *
   * The wait is bounded, so a turn that awaits another result in memory holds this one for at most
   * the grace before it is marked and acknowledged — never a deadlock.
   */
  private async resumeOwed(
    run: WorkflowRun | null | undefined,
    runId: string,
    fan?: FanWake,
  ): Promise<void> {
    let served = false;
    let refusal: Promise<WakeStamp> | undefined;
    const resumed = this.resumeImplicit(runId, fan).then(
      (result) => {
        refusal = leaseRefused.get(result);
        served = refusal === undefined;
      },
      (err) => {
        console.warn(
          `[adonis-durable] background resume of run ${runId} failed (the run recovers on its next reconcile wake): ${
            err instanceof Error ? err.message : String(err)
          }`,
        );
      },
    );
    this.trackEffect(resumed);
    const owed = this.owedDurably(run);
    // A run parked with an unconfirmed send is due within a lease anyway: nothing to mark, but its
    // result is acknowledged when its turn ends, as any other's.
    if (owed === undefined && run?.status !== 'suspended') return;
    let timer: ReturnType<typeof setTimeout> | undefined;
    await Promise.race([
      resumed,
      new Promise<void>((resolve) => {
        timer = setTimeout(resolve, OWED_RESUME_GRACE_MS);
      }),
    ]);
    clearTimeout(timer);
    if (served || owed === undefined) return;
    // Refused: the wake already asked the lease holder for a turn, durably, unless that failed.
    if (refusal !== undefined && (await refusal) !== 'failed') return;
    if (owed === 'mark') {
      await this.markResumeOwed(run as WorkflowRun, () => served);
      return;
    }
    if ((await this.stampWakeRequest(runId, { generic: true, fans: new Map() })) === 'failed') {
      console.warn(
        `[adonis-durable] could not mark run ${runId} as owed a turn (it recovers on its next reconcile wake)`,
      );
    }
  }

  /**
   * What makes the turn a result settled for `run` (as read when it settled) owes durable, if the
   * resume does not end in time: `mark` ({@link markResumeOwed}) for a `suspended` run whose timer is
   * not already due within a lease; `stamp` (a {@link requestWake} stamp) for a run whose turn is in
   * flight (`running`, or `blocked`) — its turn may park it after this, overwriting any timer, and a
   * holder that dies after parking leaves a `suspended` run the orphan sweep never sees, so only the
   * stamp (kept across the park, and due for the timer poll at once) survives both. Else nothing.
   */
  private owedDurably(run: WorkflowRun | null | undefined): 'mark' | 'stamp' | undefined {
    if (run?.status === 'suspended') return this.owesMark(run) ? 'mark' : undefined;
    if (run?.status === 'running' || run?.status === 'blocked') return 'stamp';
    return undefined;
  }

  /**
   * Whether a result settled for `run` (as read when it settled) would need {@link markResumeOwed}: only
   * a `suspended` run whose timer is not already due within a lease (a run whose turn is in flight
   * gets a wake request instead, see {@link owedDurably}).
   */
  private owesMark(run: WorkflowRun | null | undefined): run is WorkflowRun {
    if (run?.status !== 'suspended') return false;
    return run.wakeAt === undefined || run.wakeAt > this.clock() + this.leaseMs;
  }

  /**
   * Mark `run` as owed a resume: pull its timer in to one lease from now (only IN — a timer already
   * due sooner is kept, and only while the run is still `suspended`). Leased like any due run, so a
   * live turn is never doubled — at worst a resume that lands after the mark replays and re-parks.
   * `served` reports a resume that ended meanwhile, whose mark is then dropped if not yet written.
   *
   * Batched across runs when the store has {@link StateStore.pullRunWakesIn}. Best-effort: a store that
   * refuses the write leaves the run exactly where it was before.
   */
  private async markResumeOwed(
    run: WorkflowRun,
    served: () => boolean = () => false,
  ): Promise<void> {
    if (!this.owesMark(run)) return;
    if (!this.store.pullRunWakesIn) {
      await this.markRunResumeOwed(run.id, this.clock() + this.leaseMs);
      return;
    }
    // Batched across runs: the results of a busy instance arrive many runs at a time (a results batch
    // settles each of its runs concurrently), and each would otherwise cost its own UPDATE. The first
    // mark goes out at once; the ones arriving while it is in flight go out together in the next.
    await new Promise<void>((done) => {
      this.owedResumes.push({ runId: run.id, served, done });
      if (!this.markingOwedResumes) void this.markOwedResumes();
    });
  }

  /** Write the queued owed-resume marks, a batch at a time, until none is left (see {@link markResumeOwed}). */
  private async markOwedResumes(): Promise<void> {
    this.markingOwedResumes = true;
    try {
      while (this.owedResumes.length > 0) {
        const batch = this.owedResumes.splice(0, OWED_RESUME_BATCH_MAX);
        // One lease from the write, not from each mark's arrival: never later than a single write.
        const owedBy = this.clock() + this.leaseMs;
        // A resume that ended while its mark queued owes nothing any more.
        const runIds = batch.filter((entry) => !entry.served()).map((entry) => entry.runId);
        if (runIds.length === 0) {
          for (const entry of batch) entry.done();
          continue;
        }
        try {
          await this.store.pullRunWakesIn?.(runIds, owedBy);
        } catch {
          // A batch the store refused (a deadlock victim, a dropped connection) is retried one run at
          // a time, so one bad row costs no other run its mark.
          for (const runId of new Set(runIds)) await this.markRunResumeOwed(runId, owedBy);
        }
        for (const entry of batch) entry.done();
      }
    } finally {
      this.markingOwedResumes = false;
    }
  }

  /** {@link markResumeOwed} for one run, through {@link StateStore.updateRunIf}. Best-effort. */
  private async markRunResumeOwed(runId: string, owedBy: number): Promise<void> {
    try {
      await this.store.updateRunIf(runId, ['suspended'], { wakeAt: owedBy });
    } catch (err) {
      console.warn(
        `[adonis-durable] could not mark run ${runId} as owed a resume (it recovers on its next reconcile wake): ${
          err instanceof Error ? err.message : String(err)
        }`,
      );
    }
  }

  /**
   * Settle a batch of one run's step results; per result, `true` (settled or dropped) or the error
   * that kept it from settling, which the transport then redelivers. Same outcome per result as
   * {@link completeOneRemoteResult} on each in turn, with one resume for the batch: that resume
   * replays every write of the batch, so a second would only replay it again.
   */
  private async completeRemoteResults(
    runId: string,
    results: StepResult[],
    queuedIn: (from: number, to: number) => boolean = () => false,
  ): Promise<Array<true | { error: unknown }>> {
    if (this.store.settleResultsIfPending) {
      return this.settleResultsReturning(runId, results, queuedIn);
    }
    const outcomes: Array<true | { error: unknown }> = results.map(() => true);
    const settleOneByOne = async (indexes: number[]) => {
      for (const i of indexes) {
        try {
          await this.completeOneRemoteResult(results[i] as StepResult, queuedIn);
        } catch (error) {
          outcomes[i] = { error };
        }
      }
      return outcomes;
    };
    if (results.length === 1) return settleOneByOne([0]);
    // A second copy of a result in the same batch is a duplicate delivery: the first copy settles
    // the step (or re-drives the resume), so the copy is dropped like a late one.
    const seen = new Set<number>();
    const live = results.flatMap((r, i) => {
      if (seen.has(r.seq)) return [];
      seen.add(r.seq);
      return [i];
    });
    const run = await this.store.getRun(runId);
    // A finished or unknown run takes the single-result path, which salvages a late success onto a
    // failed run and frees the slots of a cancelled one. Rare, so it is not batched.
    if (
      run === null ||
      run.status === 'completed' ||
      run.status === 'failed' ||
      run.status === 'cancelled' ||
      run.status === 'dead'
    ) {
      return settleOneByOne(live);
    }
    const reads = await this.readCheckpoints(
      runId,
      live.map((i) => (results[i] as StepResult).seq),
    );
    // Checkpoints whose result should resume the run (barrier permitting): the ones this batch
    // settled, and redeliveries of ones settled before — whose resume may never have happened.
    const resumable: Array<{ cp: StepCheckpoint; result: StepResult }> = [];
    const pending: Array<{ index: number; cp: StepCheckpoint }> = [];
    reads.forEach((read, k) => {
      const index = live[k] as number;
      const result = results[index] as StepResult;
      if (read.status === 'rejected') outcomes[index] = { error: read.reason };
      else if (!read.value) return;
      else if (read.value.status === 'pending') pending.push({ index, cp: read.value });
      else resumable.push({ cp: read.value, result });
    });
    const finishedAt = new Date();
    // Claimed, not blindly written: a duplicate delivery may have settled a step first.
    const claims = await this.settlePendingCheckpoints(
      pending.map(({ index, cp }) => ({
        cp,
        settlement: settlementOf(cp, results[index] as StepResult, finishedAt),
      })),
    );
    for (const [k, claim] of claims.entries()) {
      const { index, cp } = pending[k] as { index: number; cp: StepCheckpoint };
      const result = results[index] as StepResult;
      if (claim === false) {
        resumable.push({ cp, result });
        continue;
      }
      if (claim !== true) {
        outcomes[index] = claim;
        continue;
      }
      try {
        await this.releaseQueueSlot(cp);
      } catch (error) {
        // Written but not acknowledged: the redelivery finds the step settled and re-drives.
        outcomes[index] = { error };
      }
      const startedAt = result.startedAt ? new Date(result.startedAt) : cp.startedAt;
      this.emit({
        type: result.status === 'completed' ? 'step.completed' : 'step.failed',
        runId,
        seq: result.seq,
        name: cp.name,
        kind: cp.kind,
        output: result.output,
        error: result.error,
        queueMs: startedAt.getTime() - cp.enqueuedAt.getTime(),
        durationMs: finishedAt.getTime() - startedAt.getTime(),
      });
      resumable.push({ cp, result });
    }
    // Asked after every write of the batch committed, so the batch holding a fan's last step sees
    // its barrier open; once per fan, and not at all while another of the fan's results is queued
    // behind this batch on this instance: that result asks it after its own write (a settle, or a
    // redelivery of a settled step), so under a backlog the barrier is read once per drained queue,
    // not once per batch. A barrier that cannot be read counts as open: a spare resume replays and
    // re-suspends, a lost one strands the run.
    const barriers = new Map<number, Promise<boolean>>();
    const highest = new Map<number, number>();
    for (const { cp } of resumable) {
      const fan = parseStepFanGroup(cp.parallelGroup);
      if (fan) highest.set(fan.firstSeq, Math.max(highest.get(fan.firstSeq) ?? cp.seq, cp.seq));
    }
    // The one resume below replays every step of the batch.
    const singles = resumable
      .filter(({ cp }) => !parseStepFanGroup(cp.parallelGroup))
      .map(({ cp }) => cp.seq);
    for (const { cp, result } of resumable) {
      const fan = parseStepFanGroup(cp.parallelGroup);
      if (!fan || result.status === 'failed') {
        this.noteSettledHere(runId, singles);
        await this.resumeOwed(run, runId);
        return outcomes;
      }
      let closed = barriers.get(fan.firstSeq);
      if (!closed) {
        const lastSeq = fan.firstSeq + fan.size - 1;
        closed = queuedIn(fan.firstSeq, lastSeq)
          ? Promise.resolve(true)
          : this.stepFanHasPending(runId, fan.firstSeq, lastSeq).catch(() => false);
        barriers.set(fan.firstSeq, closed);
      }
      if (!(await closed)) {
        this.noteSettledHere(runId, singles);
        await this.resumeOwed(run, runId, {
          first: fan.firstSeq,
          seq: highest.get(fan.firstSeq) ?? cp.seq,
        });
        return outcomes;
      }
    }
    return outcomes;
  }

  /**
   * {@link completeRemoteResults} on a store with {@link StateStore.settleResultsIfPending}: the
   * results settle their `pending` rows and read them back, with their run's status, in one call,
   * instead of reading the rows and the run and then writing. An entry that settled nothing (a
   * redelivery, a step gone, a late result for a finished run) takes the single-result path, which
   * reads first and re-drives, drops or salvages. A settled `completed` row is also handed to the
   * run's parked body, if this instance holds one, so its next turn does not read it again.
   */
  private async settleResultsReturning(
    runId: string,
    results: StepResult[],
    queuedIn: (from: number, to: number) => boolean,
  ): Promise<Array<true | { error: unknown }>> {
    const outcomes: Array<true | { error: unknown }> = results.map(() => true);
    const settle = (
      this.store.settleResultsIfPending as NonNullable<StateStore['settleResultsIfPending']>
    ).bind(this.store);
    // A second copy of a result in the same batch is a duplicate delivery: the first copy settles
    // the step (or re-drives the resume), so the copy is dropped like a late one.
    const seen = new Set<number>();
    const live = results.flatMap((r, i) => {
      if (seen.has(r.seq)) return [];
      seen.add(r.seq);
      return [i];
    });
    const finishedAt = new Date();
    const entries = live.map((i): StepResultSettlement => {
      const result = results[i] as StepResult;
      return {
        runId,
        seq: result.seq,
        status: result.status,
        output: result.status === 'completed' ? result.output : undefined,
        error: result.error,
        events: result.events,
        startedAt: result.startedAt ? new Date(result.startedAt) : undefined,
        finishedAt,
      };
    });
    // Never rejects as a whole: the batch call rejecting wrote nothing, so the entries are then
    // settled one by one and a failing one fails only its own result.
    let rows: Array<SettledStepResult | null | { error: unknown }>;
    const lease = this.leaseWithSettle(runId);
    try {
      rows = await settle(entries, lease ? { lease } : undefined);
    } catch (err) {
      if (entries.length === 1) {
        rows = [{ error: err }];
      } else {
        const one = await Promise.allSettled(entries.map((e) => settle([e])));
        rows = one.map((o) =>
          o.status === 'fulfilled' ? (o.value[0] ?? null) : { error: o.reason },
        );
      }
    }
    const resumable: Array<{ cp: StepCheckpoint; result: StepResult }> = [];
    const unsettled: number[] = [];
    let run: WorkflowRun | undefined;
    // The run's parked body: in the cache, or in a turn that is parking it right now.
    const parked = this.sticky.peek(runId) ?? this.turnContinuations.get(runId);
    for (const [k, row] of rows.entries()) {
      const index = live[k] as number;
      const result = results[index] as StepResult;
      if (row === null) {
        unsettled.push(index);
        continue;
      }
      if ('error' in row) {
        outcomes[index] = { error: row.error };
        continue;
      }
      const cp = row.checkpoint;
      // The run as it read when this result settled: what the resume owes it (see `resumeOwed`).
      run ??= { id: runId, status: row.run.status, wakeAt: row.run.wakeAt } as WorkflowRun;
      if (row.leased) {
        // Leased with the settle: the resume below runs its turn on it, as after a claim.
        this.claimedRuns.set(runId, row.leased);
        this.lockedForTurn.add(runId);
      }
      try {
        await this.releaseQueueSlot(cp);
      } catch (error) {
        // Written but not acknowledged: the redelivery finds the step settled and re-drives.
        outcomes[index] = { error };
      }
      this.unconfirmedSends.delete(`${runId}:${cp.seq}`);
      if (cp.status === 'completed') parked?.hint(cp);
      this.emit({
        type: result.status === 'completed' ? 'step.completed' : 'step.failed',
        runId,
        seq: result.seq,
        name: cp.name,
        kind: cp.kind,
        output: result.output,
        error: result.error,
        queueMs: cp.startedAt.getTime() - cp.enqueuedAt.getTime(),
        durationMs: finishedAt.getTime() - cp.startedAt.getTime(),
      });
      resumable.push({ cp, result });
    }
    // Nothing written for these: read first, then re-drive, drop or salvage, one at a time.
    for (const index of unsettled) {
      try {
        await this.completeOneRemoteResult(results[index] as StepResult, queuedIn);
      } catch (error) {
        outcomes[index] = { error };
      }
    }
    if (resumable.length === 0) return outcomes;
    // The barrier logic of the read-first batch path (see completeRemoteResults): one resume.
    const barriers = new Map<number, Promise<boolean>>();
    const highest = new Map<number, number>();
    for (const { cp } of resumable) {
      const fan = parseStepFanGroup(cp.parallelGroup);
      if (fan) highest.set(fan.firstSeq, Math.max(highest.get(fan.firstSeq) ?? cp.seq, cp.seq));
    }
    const singles = resumable
      .filter(({ cp }) => !parseStepFanGroup(cp.parallelGroup))
      .map(({ cp }) => cp.seq);
    for (const { cp, result } of resumable) {
      const fan = parseStepFanGroup(cp.parallelGroup);
      if (!fan || result.status === 'failed') {
        this.noteSettledHere(runId, singles);
        await this.resumeOwed(run, runId);
        return outcomes;
      }
      let closed = barriers.get(fan.firstSeq);
      if (!closed) {
        const lastSeq = fan.firstSeq + fan.size - 1;
        closed = queuedIn(fan.firstSeq, lastSeq)
          ? Promise.resolve(true)
          : this.stepFanHasPending(runId, fan.firstSeq, lastSeq).catch(() => false);
        barriers.set(fan.firstSeq, closed);
      }
      if (!(await closed)) {
        this.noteSettledHere(runId, singles);
        await this.resumeOwed(run, runId, {
          first: fan.firstSeq,
          seq: highest.get(fan.firstSeq) ?? cp.seq,
        });
        return outcomes;
      }
    }
    return outcomes;
  }

  /**
   * The lease to take in the write that settles a result of `runId`, when the turn it owes is sure to
   * run here at once: this instance holds the run's parked body (so the turn reads no history) and
   * nothing of the run is in flight. Otherwise the turn takes its lease as usual.
   */
  private leaseWithSettle(runId: string): SettleLease | undefined {
    if (
      !this.store.foldsTurnWrites ||
      this.draining ||
      !this.sticky.has(runId) ||
      this.runGates.has(runId) ||
      this.claimedRuns.has(runId) ||
      this.lockedForTurn.has(runId) ||
      this.executionLeases.has(runId)
    ) {
      return undefined;
    }
    const nowMs = this.clock();
    return {
      owner: this.instanceId,
      leaseUntilMs: nowMs + this.leaseMs,
      nowMs,
    };
  }

  /**
   * Settle pending steps, each only while its row is still `pending`; per entry, whether it wrote
   * or the error that kept it from writing. Through {@link StateStore.settleCheckpointsIfPending}
   * when the store has it: one call, or one per entry when that call rejects (it then wrote
   * nothing). Else each step's whole row is written through {@link savePendingCheckpoints}.
   */
  private async settlePendingCheckpoints(
    entries: Array<{ cp: StepCheckpoint; settlement: StepSettlement }>,
  ): Promise<Array<boolean | { error: unknown }>> {
    const settle = this.store.settleCheckpointsIfPending?.bind(this.store);
    if (!settle) {
      return this.savePendingCheckpoints(
        entries.map(({ cp, settlement }) => settledRow(cp, settlement)),
      );
    }
    const settlements = entries.map((e) => e.settlement);
    try {
      const wrote = await settle(settlements);
      return settlements.map((_, i) => wrote[i] === true);
    } catch (error) {
      if (settlements.length === 1) return [{ error }];
    }
    const settled = await Promise.allSettled(settlements.map((s) => settle([s])));
    return settled.map((r) =>
      r.status === 'fulfilled' ? r.value[0] === true : { error: r.reason },
    );
  }

  /**
   * {@link savePendingCheckpoint} for checkpoints at distinct seqs: one
   * {@link StateStore.saveCheckpointsIfPending} call when the store has it, else one write each.
   * Never rejects as a whole: a failed write is reported as that entry's error, and the batch call
   * rejecting means it wrote nothing, so the entries are then written one by one.
   */
  private async savePendingCheckpoints(
    checkpoints: StepCheckpoint[],
  ): Promise<Array<boolean | { error: unknown }>> {
    if (checkpoints.length > 1 && this.store.saveCheckpointsIfPending) {
      try {
        const wrote = await this.store.saveCheckpointsIfPending(checkpoints);
        return checkpoints.map((_, i) => wrote[i] === true);
      } catch {
        // Fall through: one bad row must not fail the whole batch.
      }
    }
    const settled = await Promise.allSettled(
      checkpoints.map((cp) => this.savePendingCheckpoint(cp)),
    );
    return settled.map((r) => (r.status === 'fulfilled' ? r.value : { error: r.reason }));
  }

  /**
   * The join barrier of a step fan: a result for one of its steps resumes the parent only once no
   * step of the fan is still `pending` (a settled wave), or on a failure (failFast surfaces it, and a
   * retry needs the parent to schedule it). Without it every result would replay the whole parent,
   * which makes a fan of N steps cost O(N²) checkpoint reads. A redelivered result goes through it
   * too: its re-driven resume is only owed once the fan has settled.
   */
  private async stepFanStillRunning(
    cp: StepCheckpoint,
    result: StepResult,
    queuedIn: (from: number, to: number) => boolean = () => false,
  ): Promise<boolean> {
    const fan = parseStepFanGroup(cp.parallelGroup);
    if (!fan || result.status === 'failed') return false;
    const lastSeq = fan.firstSeq + fan.size - 1;
    // Left to the result of this fan queued behind this one (see `completeRemoteResults`).
    if (queuedIn(fan.firstSeq, lastSeq)) return true;
    return this.stepFanHasPending(result.runId, fan.firstSeq, lastSeq);
  }

  /**
   * {@link StateStore.getCheckpointsForSettle}, when the store can use what it leaves out: only
   * with {@link StateStore.settleCheckpointsIfPending}, since a settle without it (and the salvage
   * of a late success onto a failed run) writes back the whole row it read.
   */
  private settleReader():
    | ((runId: string, seqs: number[]) => Promise<StepCheckpoint[]>)
    | undefined {
    return this.store.settleCheckpointsIfPending
      ? this.store.getCheckpointsForSettle?.bind(this.store)
      : undefined;
  }

  /**
   * The checkpoints of one run at `seqs`, each as its own outcome: one
   * {@link StateStore.getCheckpoints} call when the store has it, else one read each. The batch
   * call rejecting falls back to one read each, so a failing read fails only its own entry.
   */
  private async readCheckpoints(
    runId: string,
    seqs: number[],
  ): Promise<PromiseSettledResult<StepCheckpoint | null>[]> {
    const forSettle = this.settleReader();
    if (forSettle) {
      if (seqs.length > 1) {
        try {
          const bySeq = new Map((await forSettle(runId, seqs)).map((cp) => [cp.seq, cp]));
          return seqs.map((seq) => ({ status: 'fulfilled', value: bySeq.get(seq) ?? null }));
        } catch {
          // Fall through: one by one.
        }
      }
      return Promise.allSettled(
        seqs.map(async (seq) => (await forSettle(runId, [seq]))[0] ?? null),
      );
    }
    if (seqs.length > 1 && this.store.getCheckpoints) {
      try {
        const bySeq = new Map(
          (await this.store.getCheckpoints(runId, seqs)).map((cp) => [cp.seq, cp]),
        );
        return seqs.map((seq) => ({ status: 'fulfilled', value: bySeq.get(seq) ?? null }));
      } catch {
        // Fall through: one by one.
      }
    }
    return Promise.allSettled(seqs.map((seq) => this.store.getCheckpoint(runId, seq)));
  }

  /**
   * The durable half of {@link completeRemoteResult}: settle `result` onto its checkpoint (or re-drive
   * the resume when a redelivered result finds it already settled). Returns the step's checkpoint (and its run) as
   * read when its run should be resumed, or `undefined` when no resume is wanted (no checkpoint, or a
   * late result for a terminal run — terminal is terminal).
   */
  private async settleRemoteCheckpoint(
    result: StepResult,
  ): Promise<{ cp: StepCheckpoint; run: WorkflowRun | null } | undefined> {
    const forSettle = this.settleReader();
    const cp = forSettle
      ? ((await forSettle(result.runId, [result.seq]))[0] ?? null)
      : await this.store.getCheckpoint(result.runId, result.seq);
    if (!cp) return undefined;
    const run = await this.store.getRun(result.runId);
    const terminal =
      run != null &&
      (run.status === 'completed' ||
        run.status === 'failed' ||
        run.status === 'cancelled' ||
        run.status === 'dead');
    // This does TWO durable things — settle the checkpoint, then resume the run — and only the first
    // is idempotent by its own state. So an already-settled checkpoint does NOT mean the resume half
    // also happened: the instance that settled it may have died in between, or thrown on the resume
    // (a pod without this workflow registered), and the run stays `suspended` with its reconcile
    // `wakeAt` — so `resumeDueTimers` re-drives it even if that resume never ran. A redelivered
    // result must therefore re-drive the resume now rather than wait out the reconcile interval.
    // Resuming twice is safe (the run lease
    // admits one executor and replay is positional); dropping the last copy is not.
    //
    // UNLESS the run is TERMINAL: resuming replays it back to LIFE (observed in production — a late
    // batch result resurrected a `failed` run into `suspended`, which then continued executing as if
    // the failure never happened, racing whatever the operator did about it, and after any saga
    // compensations already ran). Terminal is terminal — recovery of a failed run belongs to an
    // explicit `requeue`/`durable:runs:retry`, never to a stray result.
    if (cp.status !== 'pending') {
      if (!terminal) return { cp, run };
      return undefined;
    }
    // A result settling this step frees its flow-control slot (no-op if it wasn't queued). Released
    // on every early return below too, so a cancellation can't leak the slot; on the settling path
    // only by the delivery that claims the row, so a duplicated result can't free it twice.
    // Drop a late result for a run that was cancelled/finished meanwhile — don't complete the step
    // or resume (the run is already terminal). This is the engine side of cooperative cancellation.
    if (run && (run.status === 'cancelled' || run.status === 'completed')) {
      await this.releaseQueueSlot(cp);
      return undefined;
    }
    // A late SUCCESS for a failed/dead run: salvage the finished work onto the checkpoint — an
    // explicit retry's replay then short-circuits this step instead of re-running it (the work may
    // be minutes of real compute) — but never resume. A late FAILURE has nothing to salvage: drop.
    if (run && (run.status === 'failed' || run.status === 'dead')) {
      await this.releaseQueueSlot(cp);
      if (result.status === 'completed') {
        const salvage = { ...settlementOf(cp, result, new Date()), error: cp.error };
        if (this.store.settleCheckpointsIfPending) {
          await this.store.settleCheckpointsIfPending([salvage]);
        } else {
          await this.store.saveCheckpoint(settledRow(cp, salvage));
        }
      }
      return undefined;
    }
    const finishedAt = new Date();
    const settlement = settlementOf(cp, result, finishedAt);
    const startedAt = settlement.startedAt;
    // Claimed, not blindly written: another delivery settled it first, which is the redelivery case
    // above — re-drive the resume rather than settle twice.
    const [claim] = await this.settlePendingCheckpoints([{ cp, settlement }]);
    if (typeof claim === 'object') throw claim.error;
    if (!claim) return terminal ? undefined : { cp, run };
    await this.releaseQueueSlot(cp);
    this.emit({
      type: result.status === 'completed' ? 'step.completed' : 'step.failed',
      runId: result.runId,
      seq: result.seq,
      name: cp.name,
      kind: cp.kind,
      output: result.output,
      error: result.error,
      queueMs: startedAt.getTime() - cp.enqueuedAt.getTime(),
      durationMs: finishedAt.getTime() - startedAt.getTime(),
    });
    return { cp, run };
  }

  /**
   * A slot freed on `queue` (a fleet-wide signal): resume this instance's runs blocked on it so they
   * re-contend now instead of at their retry tick. Snapshot-and-clear — a run still blocked after the
   * retry re-registers itself, and one that's gone (cancelled/admitted) is dropped. Best-effort.
   */
  private wakeQueueWaiters(queue: string): void {
    const waiters = this.queueWaiters.get(queue);
    if (!waiters || waiters.size === 0) return;
    const runIds = [...waiters];
    waiters.clear();
    for (const runId of runIds) void this.wake(runId).catch(() => undefined);
  }

  /**
   * Release the flow-control slot a dispatched step held (if any). The queue comes from the
   * CHECKPOINT (durable — works on whichever instance receives the result), falling back to the
   * dispatching pod's in-memory map for checkpoints written before the `queue` column existed.
   * Exactly-once is anchored on the caller's pending→settled transition: only the delivery that
   * finds the checkpoint still `pending` releases.
   */
  private async releaseQueueSlot(cp: StepCheckpoint): Promise<void> {
    const queue = cp.queue ?? this.stepQueue.get(cp.stepId);
    this.stepQueue.delete(cp.stepId);
    if (queue === undefined) return;
    await this.admission.release(queue, cp.stepId);
  }

  /** In-memory await path for a remote step with a liveness `timeoutMs` (re-dispatch on timeout). */
  private async callRemoteInMemory<TInput, TOutput>(
    runId: string,
    seq: number,
    step: StepDef<TInput, TOutput>,
    input: TInput,
    transport?: string,
    runNamespace?: string | undefined,
    queue?: string,
    admission?: { priority?: number | undefined; fairnessKey?: string | undefined },
  ): Promise<TOutput> {
    if (this.pool.size === 0) throw new Error('remote steps require a Transport');
    const validInput = step.input
      ? await validateStandard(step.input, input, `step "${step.name}" input`, 'invalid_input')
      : input;
    const token = stepGroup(step, runNamespace);
    // Capability/protocol guard (design §7.5) — same as the durable path, before the `step.started`
    // emit + dispatch, so a step nobody can run parks `blocked` instead of awaiting a phantom worker.
    await this.ensureRoutable(token, step.requires);
    const id = stepId(runId, seq);
    // Flow control — the same admission gate the durable path applies. A `{ queue }` on a
    // `timeoutMs` step used to be SILENTLY ignored (this path branched off before the gate), so the
    // documented cap simply didn't hold for liveness-timeout steps. The slot spans every retry
    // attempt of this call and is released in the `finally` below on THIS pod (the await lives
    // here); it is deliberately NOT persisted on the checkpoint — a cross-pod result consumer
    // releasing from the row would double-free against this finally.
    let admittedQueue: string | undefined;
    if (queue && this.admission.handles(queue)) {
      const decision = await this.admission.tryAdmit(queue, {
        priority: admission?.priority,
        key: admission?.fairnessKey ?? runId,
        waiterId: id,
      });
      if (!decision.ok) {
        const waiters = this.queueWaiters.get(queue) ?? new Set<string>();
        waiters.add(runId);
        this.queueWaiters.set(queue, waiters);
        throw new WorkflowSuspended(decision.retryAt);
      }
      this.queueWaiters.get(queue)?.delete(runId);
      admittedQueue = queue;
    }
    try {
      return await this.callRemoteInMemoryAdmitted(
        runId,
        seq,
        step,
        validInput,
        token,
        id,
        transport,
      );
    } finally {
      if (admittedQueue !== undefined) {
        await this.admission.release(admittedQueue, id).catch(() => undefined);
      }
    }
  }

  /**
   * Settle THIS instance's in-memory wait on a remote step from its checkpoint, once another engine
   * instance has consumed the step's result and settled the row. The results queue is shared: the
   * instance that consumes a result has no in-memory waiter for it, so it settles the checkpoint and
   * asks for a resume — which the lease held by this instance's parked turn refuses. Without this, the
   * wait here only ended when the step's `timeoutMs` ran out (issue #575). `attempt`, when given,
   * ignores a row an earlier attempt settled. Returns whether a waiter was settled.
   */
  private settlePendingFromCheckpoint(
    cp: StepCheckpoint | null | undefined,
    attempt?: number,
  ): boolean {
    if (!cp?.stepId || (cp.status !== 'completed' && cp.status !== 'failed')) return false;
    if (attempt !== undefined && cp.attempts < attempt) return false;
    const waiter = this.pending.get(cp.stepId);
    if (!waiter) return false;
    this.pending.delete(cp.stepId);
    if (cp.status === 'completed') {
      waiter.resolve({
        output: cp.output,
        startedAt: cp.startedAt instanceof Date ? cp.startedAt.getTime() : undefined,
        events: cp.events,
        settledElsewhere: true,
      });
    } else {
      waiter.reject(new RemoteStepError(cp.error));
    }
    return true;
  }

  /**
   * Fast path of {@link settlePendingFromCheckpoint}: another instance broadcast that it settled a
   * step this instance awaits in memory, so read the row now instead of at the next poll.
   */
  private settleAwaitedElsewhere(event: EngineEvent): void {
    if (event.type !== 'step.completed' && event.type !== 'step.failed') return;
    if (event.seq === undefined) return;
    const seq = event.seq;
    if (!this.pending.has(stepId(event.runId, seq))) return;
    void this.store
      .getCheckpoint(event.runId, seq)
      .then((cp) => this.settlePendingFromCheckpoint(cp))
      .catch(() => undefined);
  }

  /** The dispatch/await/retry body of {@link callRemoteInMemory}, once routable and admitted. */
  private async callRemoteInMemoryAdmitted<TInput, TOutput>(
    runId: string,
    seq: number,
    step: StepDef<TInput, TOutput>,
    validInput: TInput,
    token: string,
    id: string,
    transport?: string,
  ): Promise<TOutput> {
    const enqueuedAt = new Date();
    this.emit({ type: 'step.started', runId, seq, name: step.name, kind: 'remote' });
    // Retry policy differs from a LOCAL step on purpose: a local `ctx.step` retries any non-fatal
    // throw (the work is in-process), but a remote step only re-dispatches on a liveness TIMEOUT
    // (presumed-dead worker). A worker that *reported* an error returned a deterministic verdict, so
    // we surface it to the workflow instead of hammering the worker. Timeout retries need a window
    // to detect death, so they're gated on `timeoutMs` being set.
    const maxAttempts = step.timeoutMs ? Math.max(1, step.retries ?? 1) : 1;

    for (let attempt = 1; ; attempt += 1) {
      const resultPromise = new Promise<RemoteResolution>((resolve, reject) => {
        this.pending.set(id, { resolve, reject });
      });
      // Persist the in-flight `pending` checkpoint BEFORE dispatching. The in-memory await needs no
      // row to resume — but without one this step was INVISIBLE outside this process (no liveness
      // surface, nowhere for worker heartbeats to land) and a result consumed by another engine
      // instance (shared results queue) found no checkpoint and was dropped. Replay-safe: a replayed
      // `timeoutMs` step routes back here regardless of a pending row (see callRemote's routing),
      // and `completeStep` below overwrites this row when the result lands.
      const attemptAt = attempt === 1 ? enqueuedAt : new Date();
      await this.store.saveCheckpoint({
        runId,
        seq,
        name: step.name,
        kind: 'remote',
        stepId: id,
        status: 'pending',
        input: validInput,
        attempts: attempt,
        workerGroup: token,
        ...(this.pool.isOnDemand(transport) ? { transport } : {}),
        enqueuedAt: attemptAt,
        startedAt: attemptAt,
        finishedAt: attemptAt,
      });
      await this.pool.dispatch(
        {
          runId,
          seq,
          name: step.name,
          stepId: id,
          group: token,
          input: validInput,
          traceparent: this.traceparent?.(),
          context: this.context?.(),
          attempt,
          // Ask for the result back here, where the body awaits it: a result consumed by another
          // instance only reaches this wait through its checkpoint (see below).
          ...(this.repliesRouted && !this.draining ? { replyTo: this.instanceId } : {}),
        },
        transport,
      );
      // The result may still land on another instance (no reply routing, a draining instance, a
      // transport that drops `replyTo`), which settles the checkpoint but cannot reach this wait. Its
      // `step.completed` broadcast settles it at once (see settleAwaitedElsewhere); this poll is the
      // net for an instance with no control plane, or a lost broadcast.
      const poll =
        this.remoteResultPollMs > 0
          ? setInterval(() => {
              if (!this.pending.has(id)) return;
              void this.store
                .getCheckpoint(runId, seq)
                .then((cp) => this.settlePendingFromCheckpoint(cp, attempt))
                .catch(() => undefined);
            }, this.remoteResultPollMs)
          : undefined;
      (poll as { unref?: () => void } | undefined)?.unref?.();
      try {
        const resolution = step.timeoutMs
          ? await this.awaitWithHeartbeat(
              runId,
              seq,
              id,
              resultPromise,
              step.timeoutMs,
              step.pickupTimeoutMs,
            )
          : await resultPromise;
        return await this.settleRemoteAttempt(
          runId,
          seq,
          step,
          validInput,
          resolution,
          attempt,
          token,
          enqueuedAt,
        );
      } catch (err) {
        this.pending.delete(id);
        if (err instanceof RemoteStepTimeout) {
          // SPURIOUS-TIMEOUT SALVAGE (prod 09/2026): the result may already be
          // recorded — a second engine instance sharing the results queue can
          // consume it first, completing the checkpoint without resolving THIS
          // instance's in-memory await. Failing the run over a recorded
          // result is pure waste (the work is done and paid for): re-read the
          // checkpoint and settle from it. Still pending → genuinely lost, keep
          // the historical behavior (retry-or-throw below). Deterministic:
          // replay converges on the recorded output either way.
          const late = await this.store.getCheckpoint(runId, seq);
          if (late?.status === 'completed') {
            return await this.settleRemoteAttempt(
              runId,
              seq,
              step,
              validInput,
              {
                output: late.output,
                startedAt: late.startedAt instanceof Date ? late.startedAt.getTime() : undefined,
                events: late.events,
                settledElsewhere: true,
              },
              attempt,
              token,
              enqueuedAt,
            );
          }
          // A failure another instance settled is the worker's verdict, not a lost worker: surface it
          // like a failure that reached this wait, instead of re-dispatching the step.
          if (late?.status === 'failed' && late.attempts >= attempt) {
            throw new RemoteStepError(late.error);
          }
          if (attempt < maxAttempts) continue;
        }
        throw err;
      } finally {
        if (poll) clearInterval(poll);
      }
    }
  }

  /** Shared finalization for a remote resolution, however it arrived (live await or salvaged). */
  private async settleRemoteAttempt<TInput, TOutput>(
    runId: string,
    seq: number,
    step: StepDef<TInput, TOutput>,
    input: TInput,
    resolution: RemoteResolution,
    attempt: number,
    token: string,
    enqueuedAt: Date,
  ): Promise<TOutput> {
    const output = (
      step.output
        ? await validateStandard(
            step.output,
            resolution.output,
            `step "${step.name}" output`,
            'invalid_output',
          )
        : resolution.output
    ) as TOutput;
    // The instance that settled the row wrote its `finishedAt` and emitted `step.completed`: writing
    // it again here would move `finishedAt` and announce the step twice.
    if (resolution.settledElsewhere) return output;
    // The worker reports when it actually picked the task up; fall back to dispatch time if a
    // transport doesn't carry it (queue-wait then reads as zero rather than going negative).
    const startedAt = resolution.startedAt ? new Date(resolution.startedAt) : enqueuedAt;
    await this.completeStep({
      runId,
      seq,
      name: step.name,
      kind: 'remote',
      input,
      output,
      events: resolution.events,
      attempts: attempt,
      workerGroup: token,
      enqueuedAt,
      startedAt,
    });
    return output;
  }

  /**
   * Await a remote result, but reject with `RemoteStepTimeout` if neither the result nor a heartbeat
   * arrives within `timeoutMs`. Each heartbeat (delivered via `transport.onHeartbeat`) rearms the
   * window, so a worker that keeps beating stays alive past `timeoutMs`.
   */
  private awaitWithHeartbeat(
    runId: string,
    seq: number,
    id: string,
    resultPromise: Promise<RemoteResolution>,
    timeoutMs: number,
    pickupTimeoutMs?: number,
  ): Promise<RemoteResolution> {
    return new Promise<RemoteResolution>((resolve, reject) => {
      let timer: ReturnType<typeof setTimeout>;
      let settled = false;
      const dispatchedAt = this.clock();
      // Two windows, one timer: until the FIRST beat arrives the job may be sitting in the broker
      // queue behind long work — a stretch that produces no heartbeats by definition, so it gets
      // `pickupTimeoutMs` (default: `timeoutMs`, the historical behavior). The worker's automatic
      // pickup beat flips to the (typically tighter) `timeoutMs`, which then means "max silence
      // while RUNNING". Without the split, a dispatch-anchored window false-failed a healthy
      // single-concurrency fleet whose next batch queued ~15min behind the current one.
      let seenBeat = false;
      // Clamp to Node's setTimeout max (2³¹−1 ms): past it Node fires the timer ~immediately, which
      // would turn a generous liveness window into an instant RemoteStepTimeout.
      const window = () =>
        Math.min(seenBeat ? timeoutMs : (pickupTimeoutMs ?? timeoutMs), MAX_BACKOFF_MS);
      const cleanup = () => {
        settled = true;
        clearTimeout(timer);
        this.heartbeatResets.delete(id);
      };
      const arm = (ms = window()) => {
        timer = setTimeout(() => void expire(ms), ms);
        (timer as { unref?: () => void }).unref?.();
      };
      // Worker timestamps of the beats THIS instance heard, to tell its own persisted beats from ones
      // persisted by another instance. Bounded: a step beating for days must not grow it forever.
      const localBeats = new Set<number>();
      // Set once a persisted beat of this attempt turns out to come from another instance.
      let beatsLandElsewhere = false;
      // The window ran out with no beat seen HERE. With several engine instances consuming the same
      // heartbeat queue (the `queue` transport: point-to-point), the beats may have landed on another
      // instance — which persists them on the checkpoint (`persistHeartbeat`) but cannot reach this
      // timer. Before declaring the worker dead, read the persisted beat: a recent one (from this
      // attempt) means the step is alive, so re-arm instead of failing over a healthy step and
      // re-dispatching it while it still runs.
      //
      // "Recent" has to account for the persist throttle: the other instance writes at most one beat
      // per `heartbeatPersistThrottleMs`, so the newest beat it heard can be up to that much newer
      // than the one on the checkpoint. Once a persisted beat is known to come from elsewhere (its
      // timestamp is not one this instance heard), that much extra silence is allowed. A beat this
      // instance persisted itself gets no allowance — it knows its own beats exactly — so a lone
      // instance detects a dead worker as fast as before.
      const expire = async (ms: number) => {
        if (settled) return;
        const at = await this.store
          .getCheckpoint(runId, seq)
          .then((cp) => cp?.lastHeartbeatAt?.getTime())
          .catch(() => undefined);
        if (settled) return;
        const now = this.clock();
        if (at !== undefined && at >= dispatchedAt - HEARTBEAT_CLOCK_SKEW_MS) {
          if (!localBeats.has(at)) beatsLandElsewhere = true;
          const allowance = timeoutMs + (beatsLandElsewhere ? this.heartbeatPersistThrottleMs : 0);
          if (now - at < allowance) {
            seenBeat = true;
            arm(Math.min(Math.max(allowance - (now - at), 1), MAX_BACKOFF_MS));
            return;
          }
        }
        cleanup();
        this.pending.delete(id);
        reject(new RemoteStepTimeout(id, ms));
      };
      this.heartbeatResets.set(id, (beatAt) => {
        seenBeat = true;
        if (beatAt !== undefined) {
          if (localBeats.size >= 256) localBeats.clear();
          localBeats.add(beatAt);
        }
        clearTimeout(timer);
        arm();
      });
      arm();
      resultPromise.then(
        (value) => {
          cleanup();
          resolve(value);
        },
        (err) => {
          cleanup();
          reject(err);
        },
      );
    });
  }
}

/** The worker group a convention-routed workflow's run dispatches to: its sanitized name, suffixed by
 *  the run's namespace (bare for absent/`''`/`default`) — the token a tenant worker serves. */
/**
 * `query` with the lifecycle subscription registry's rows left out (see
 * {@link LIFECYCLE_REGISTRY_WORKFLOW}), unless it asks for that workflow by name.
 */
/**
 * One subscription the fleet announces: `workflow` starts on `event` for the runs of `namespace`
 * (every namespace when `null`: a registry row of an engine with no namespace).
 */
interface AnnouncedSubscription {
  event: string;
  workflow: string;
  namespace: string | null;
  /** Announced by a Node engine (registry row or Node worker descriptor). */
  node: boolean;
}

/**
 * The namespace an announcement serves: the descriptor's own, else the `@<namespace>` suffix of its
 * routing group, else `default`.
 */
function servedNamespace(namespace: string | undefined, group: string | undefined): string {
  if (namespace) return namespace;
  const at = group?.lastIndexOf('@') ?? -1;
  return group && at >= 0 && at < group.length - 1 ? group.slice(at + 1) : 'default';
}

/** `value` when it has at least one own key, else undefined. */
function nonEmptyObject<T extends object>(value: T): T | undefined {
  return Object.keys(value).length > 0 ? value : undefined;
}

function conventionGroup(name: string, namespace: string | undefined): string {
  return tenantGroup(sanitizeQueueToken(name), namespace);
}

/**
 * The whole row `settlement` settles `cp` into, for a store that writes rows whole. Its `wakeAt` is
 * cleared, as {@link StateStore.settleCheckpointsIfPending} clears it: on a `pending` row it is the
 * lost-dispatch lease, which ends with the settle, and a failed step's retry must not take it as its
 * backoff deadline (#599).
 */
function settledRow(cp: StepCheckpoint, settlement: StepSettlement): StepCheckpoint {
  const { wakeAt: _lease, ...row } = cp;
  return { ...row, ...settlement };
}

/** What `result` settles onto its step's pending checkpoint `cp`. */
function settlementOf(cp: StepCheckpoint, result: StepResult, finishedAt: Date): StepSettlement {
  return {
    runId: cp.runId,
    seq: cp.seq,
    status: result.status,
    output: result.status === 'completed' ? result.output : cp.output,
    error: result.error,
    events: result.events ?? cp.events,
    startedAt: result.startedAt ? new Date(result.startedAt) : cp.startedAt,
    finishedAt,
  };
}

/** Key of an inline remote turn's liveness reset in `heartbeatResets` (step keys are `runId:seq`). */
function turnBeatKey(runId: string): string {
  return `turn:${runId}`;
}

/** The run whose remote turn is being enqueued in the current async context — lets the decision
 *  handler spot a transport delivering the decision from inside its own `dispatchWorkflowTask`. */
const turnDispatchAls = new AsyncLocalStorage<string>();

/** `true` while the engine does its own work: app-facing tenant guards do not apply inside it. */
const engineInternal = new AsyncLocalStorage<boolean>();

/** Tolerance (ms) between the worker's clock, which stamps a persisted heartbeat, and this engine's,
 *  when deciding whether a beat belongs to the current attempt (see `awaitWithHeartbeat`). */
const HEARTBEAT_CLOCK_SKEW_MS = 1_000;

/** Raised inside the workflow when a remote worker reports a step failure. */
export class RemoteStepError extends Error {
  readonly stepError?: StepError | undefined;
  constructor(stepError?: StepError) {
    super(stepError?.message ?? 'remote step failed');
    this.name = 'RemoteStepError';
    this.stepError = stepError;
  }
}
