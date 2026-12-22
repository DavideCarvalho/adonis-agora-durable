import type {
  ConsoleCommandAuthOptions,
  ConsoleSideOptions,
  VerifiedConsole,
} from './control-plane-redis/console-auth.js';
import type { DispatchDiagnostics } from './dispatch-routing.js';
import type { WorkerDescriptor } from './handshake/descriptor.js';
import type {
  LifecycleEventOf,
  RepublishLifecycleTarget,
  WorkflowLifecycleEvent,
} from './lifecycle-events.js';
import type { FanPageQuery, RunDetailOptions } from './run-detail-summary.js';
import type { StandardSchemaV1 } from './standard-schema.js';
import type { StepRef } from './step-name-symbol.js';
import type { WorkflowClass, WorkflowInputOf, WorkflowOutputOf } from './workflow-ref.js';

/**
 * Core type contracts for nestjs-durable.
 *
 * These are intentionally framework-agnostic: `@dudousxd/nestjs-durable-core` knows only
 * these interfaces, never a concrete transport, store or ORM. Adapters implement them.
 */

// ---------------------------------------------------------------------------
// Runs & checkpoints — the durable state owned by the orchestrator
// ---------------------------------------------------------------------------

export type RunStatus =
  /** Created + enqueued by `start`, not yet picked up — a worker will lease and execute it. */
  | 'pending'
  | 'running'
  | 'suspended'
  /**
   * Parked because NO live worker can run the next dispatch — a required capability is unadvertised,
   * or every live worker is protocol-incompatible (design §7.5/§7.6). NOT terminal and NOT a silent
   * hang: it carries a human `error.message` reason + fires a `capability.unavailable`/
   * `protocol.incompatible` diagnostics event, and the blocked-recovery poll re-drives it (via
   * `wakeAt`) so it proceeds the moment a capable+compatible worker appears.
   */
  | 'blocked'
  /**
   * A compensating cancel (`cancel(id, { compensate: true })`) is undoing the saga. NOT terminal: the
   * run still holds its singleton/concurrency slot, recovery re-drives it after a crash, and it ends
   * `cancelled` once its compensations have run. A repeat `cancel()` echoes it.
   */
  | 'cancelling'
  | 'completed'
  | 'failed'
  | 'cancelled'
  /** Dead-letter: recovery gave up after `maxRecoveryAttempts` (a poison pill), or no instance has
   *  the run's workflow version registered past `unregisteredWorkflowGraceMs`. Terminal; inspect it. */
  | 'dead';

/** One execution of a workflow. The unit of durability and the unit shown in the dashboard. */
export interface WorkflowRun {
  id: string;
  /** Registered workflow name, e.g. `checkout`. */
  workflow: string;
  /** Code version at start; old runs must resume on the version they began on. */
  workflowVersion: string;
  status: RunStatus;
  /**
   * Which package's code produced this run — e.g. `@adonis-agora/catalog-pipeline` for a workflow
   * shipped by a lib, or the host app's own `package.json` `name` for one written in the app. Stamped
   * at start from the workflow registration's `origin` (or a per-start override).
   *
   * The registration's origin is DERIVED unless declared: the nearest `package.json` `name` of the
   * class's declaring file (captured by `@Scheduled` / `@OnEvent`), else of the
   * discovered module (`app/workflows/…`, a built `build/…`), else of the code calling
   * `registerWorkflowClass` / `engine.register`. An explicit `static workflow.origin` or `register`
   * `origin` option always wins. Derivation never guesses: when nothing resolves, the run has none.
   *
   * `undefined` therefore means "couldn't derive" (no usable stack frame, no named `package.json`
   * above the file, a `registerRemote` / convention-routed registration) or a run created before the
   * field existed — the console groups those under `app`. Powers the console's origin facet (shown only once some run
   * has a named origin); parity
   * with the NestJS twin's `origin` column. See `./origin.ts` for the derivation and its limits.
   */
  origin?: string | undefined;
  /**
   * The customer (organization, clinic, account, …) this run's data belongs to, when the app turned
   * tenancy on: stamped at start from the active tenant (or `StartOptions.tenantId`), inherited by
   * child runs, `continueAsNew` and schedule fires. Absent for a run started with no tenant. Not the
   * worker pool: that is {@link namespace}.
   */
  tenantId?: string | undefined;
  /** The kind of {@link tenantId} (`'organization'`, `'clinic'`, …), when known. */
  tenantKind?: string | undefined;
  /**
   * Worker-pool partition this run belongs to (default `'default'`). A worker only picks up /
   * recovers / resumes-timers-for / times-out runs in its OWN namespace, so one shared state store
   * can host non-interchangeable pools (e.g. local dev vs a cluster) without them stealing each
   * other's runs. `undefined` on a run created before this field existed — treated as "belongs to
   * everyone" for back-compat (no namespace guard skips it). Read paths (dashboard, `getRun`) are
   * NOT namespace-scoped.
   */
  namespace?: string | undefined;
  /** Serialized workflow input (the args the run was started with). */
  input: unknown;
  /** Serialized workflow output, once `completed`. */
  output?: unknown;
  /** Structured error, once `failed`. */
  error?: StepError | undefined;
  /** When `suspended` on a durable sleep: epoch ms at which the run becomes due to resume. */
  wakeAt?: number | undefined;
  /** Recovery lease owner (engine instance id) while a run is being resumed. */
  lockedBy?: string | undefined;
  /** Recovery lease expiry (epoch ms); another instance may take over once it passes. */
  lockedUntil?: number | undefined;
  /** How many times crash-recovery has picked this run up — caps poison pills (see maxRecoveryAttempts). */
  recoveryAttempts?: number | undefined;
  /** Searchable labels: the workflow's static `workflow` config `tags` merged with the run's start-time tags. */
  tags?: string[] | undefined;
  /** Typed, queryable run data (e.g. `{ amount: 200, tier: 'pro' }`) — see {@link RunQuery.attributes}. */
  searchAttributes?: SearchAttributes | undefined;
  /**
   * Dispatch priority for a REMOTE run (one advanced by a {@link WorkflowExecutor} over a broker):
   * carried onto each {@link WorkflowTask} so an urgent child workflow can jump ahead of enqueued
   * lower-priority ones at the worker. Higher wins; absent = unprioritised. Best-effort ordering, not
   * durable state required for correctness — a transport without priority support ignores it.
   */
  priority?: number | undefined;
  /**
   * REMOTE workflow turn awaiting a decision: the globally unique `taskId` of the turn the engine
   * dispatched to a workflow worker and then SUSPENDED on. Written BEFORE the turn is enqueued (and the
   * run lease released), matched by the engine's decision handler so ONLY the decision for the
   * currently-awaited turn is applied (a stale / duplicate / foreign decision is dropped), and cleared
   * the moment that decision is applied. This is what makes a workflow-turn decision multi-instance
   * safe: whichever engine replica consumes the decision looks the run up by `decision.runId` and
   * applies it durably, instead of resolving an in-memory promise only the dispatching replica held.
   * Absent on non-remote runs and on runs not currently awaiting a turn.
   */
  awaitingDecisionTaskId?: string | undefined;
  /**
   * A wake that could not take the run's lease (another instance's turn held it) asked for another
   * turn: the engine clock ms it asked at. Written by the refused wake, cleared by the turn that
   * starts next. The holder does not let go of the lease while it is set (see
   * {@link StateStore.releaseRunLockUnlessWakeRequested}) and runs another turn instead; a
   * `suspended` run carrying it is due (see {@link StateStore.listDueTimers}), so the wake survives
   * the instance that was refused going down. Absent when nothing is waiting for a turn.
   */
  wakeRequestedAt?: number | undefined;
  createdAt: Date;
  updatedAt: Date;
}

/**
 * WHAT an event-parked suspended run is waiting on, resolved for display — the engine keeps one
 * generic `suspended` status (it's what drives recovery/timers/queries), but to a human "waiting on
 * signal `approve`" reads very differently from "waiting on webhook `stripe-cb`". Computed by
 * {@link resolveRunWaiting} (`run-waiting.ts`) from the run's signal waiters (`listSignalWaiters`, ONE
 * bulk scan), so the dashboard can NAME the wait in a list row without fetching each run's timeline.
 * `on` is derived from the waiter token's prefix (see `classifyWaiterToken`): `wh:<runId>:<seq>` ⇒
 * `webhook`, `child:<id>` ⇒ `child`, `bp:<runId>:<seq>` ⇒ `breakpoint`, `event:<name>:…` ⇒ `signal`
 * (name decoded), anything else ⇒ `signal` (the token IS the signal name). Mirrors
 * `@dudousxd/nestjs-durable-core`'s `RunWaiting` byte-for-byte.
 */
export interface RunWaiting {
  /** `run` is a `ctx.waitForRun`, whose `name` is the run waited for. */
  on: 'signal' | 'webhook' | 'child' | 'breakpoint' | 'run';
  name: string;
}

export type StepKind = 'local' | 'remote' | 'sleep' | 'signal';

/**
 * The recorded result of a single step at a deterministic logical position (`seq`).
 * On replay, a `completed` checkpoint means the step is NOT re-executed — its `output` is
 * returned. A non-terminal checkpoint (`pending`/`running`) does not short-circuit: the step is
 * re-awaited (remote) or re-run (local).
 */
export interface StepCheckpoint {
  runId: string;
  /** Deterministic logical position of the step within the run. */
  seq: number;
  /** Registered step name (matches the remote handler name for remote steps). */
  name: string;
  kind: StepKind;
  /** Stable id passed to remote workers so they can dedupe a re-delivered task. */
  stepId: string;
  /**
   * `pending` = a remote step dispatched and awaiting its worker result (the run is durably
   * suspended, not held in memory); it becomes `completed`/`failed` when the result arrives.
   * `running` = a local step whose body is executing in-process right now (see `trackStepStart`);
   * it's overwritten by `completed`/`failed` when the body settles, and on a crash mid-body it
   * simply re-runs on replay (only `completed` short-circuits).
   */
  status: 'pending' | 'running' | 'completed' | 'failed';
  /** What the step was called with — the `ctx.step` (dispatched) args for a remote step (a local step has none). */
  input?: unknown;
  output?: unknown;
  error?: StepError | undefined;
  attempts: number;
  /** For remote steps: which worker group ran it. */
  workerGroup?: string | undefined;
  /**
   * For a dispatched step admitted through a flow-control queue: the queue whose slot it holds.
   * Persisted on the `pending` checkpoint so the slot can be released by WHICHEVER instance
   * receives the result (multi-pod deployments share the results queue — an in-memory map on the
   * dispatching pod would leak the slot when another pod completes the step).
   */
  queue?: string | undefined;
  /**
   * For a remote step pinned to a named transport (`ctx.step(step, input, { transport })`): that
   * transport's id. Persisted on the `pending` checkpoint so an engine that restarts builds the
   * transport the step's result comes back on, even when no run pins it again (see
   * {@link StateStore.listPendingTransports}). Absent for an unpinned step.
   */
  transport?: string | undefined;
  /** Structured events/logs the step emitted (sub-step outcomes, debug/error lines). */
  events?: StepEvent[] | undefined;
  /** For sleep steps: epoch ms the sleep elapses at. */
  wakeAt?: number | undefined;
  /**
   * Set on the running placeholder checkpoints of the children dispatched by one `ctx.all` call —
   * a shared tag (`all:<firstSeq>`) grouping the N siblings so the dashboard can render them as one
   * parallel fan-out. Also carried onto remote `ctx.gather_calls` step checkpoints and onto the
   * resolving `signal:child:<id>` await checkpoint of a `gather_children` fan. Optional and additive:
   * absent on every non-parallel checkpoint. Mirrors the Python SDK's `parallelGroup`.
   */
  parallelGroup?: string | undefined;
  /**
   * When the step entered the system: for a remote step, when the engine dispatched it to the
   * transport; for a local step, when it began. Queue-wait time = `startedAt − enqueuedAt`.
   */
  enqueuedAt: Date;
  /** When processing actually began: worker pickup for a remote step, execution start for a local one. */
  startedAt: Date;
  finishedAt: Date;
  /**
   * The last worker heartbeat the engine persisted for this step (throttled — the true beat cadence
   * may be finer). A `pending` remote step with a RECENT beat is alive mid-flight; one silent past
   * its expected cadence is hung or lost. Absent when the handler never called `log.heartbeat`.
   */
  lastHeartbeatAt?: Date | undefined;
  /** The progress payload carried by that last persisted heartbeat, verbatim. */
  heartbeatProgress?: unknown;
}

/**
 * What a worker's result changes on its step's checkpoint (see
 * {@link StateStore.settleCheckpointsIfPending}): these columns are written and `wakeAt` is cleared;
 * every other column of the row stays as stored.
 */
export interface StepSettlement {
  runId: string;
  seq: number;
  status: 'completed' | 'failed';
  output?: unknown;
  error?: StepError | undefined;
  events?: StepEvent[] | undefined;
  startedAt: Date;
  finishedAt: Date;
}

/**
 * A step's worker result as {@link StateStore.settleResultsIfPending} writes it onto the step's
 * `pending` checkpoint. Unlike a {@link StepSettlement}, what the result does not carry keeps the
 * stored value: `output` is written only for a `completed` result, `events` and `startedAt` only when
 * present. The row's `wakeAt` is cleared, as {@link StateStore.settleCheckpointsIfPending} clears it.
 */
export interface StepResultSettlement {
  runId: string;
  seq: number;
  status: 'completed' | 'failed';
  output?: unknown;
  error?: StepError | undefined;
  events?: StepEvent[] | undefined;
  startedAt?: Date | undefined;
  finishedAt: Date;
}

/** One entry {@link StateStore.settleResultsIfPending} settled: the row read back, and its run. */
export interface SettledStepResult {
  checkpoint: StepCheckpoint;
  run: Pick<WorkflowRun, 'status' | 'wakeAt'>;
  /** The run as leased by the same call, when it was given a {@link SettleLease} and took it. */
  leased?: WorkflowRun | undefined;
}

/**
 * The run statuses a step result settles in through {@link StateStore.settleResultsIfPending}: the
 * run is alive. A result for a run in any other status (finished, cancelled, dead) takes the engine's
 * read-first path, which drops it or salvages it.
 */
export const SETTLEABLE_RUN_STATUSES: readonly RunStatus[] = [
  'pending',
  'running',
  'suspended',
  'blocked',
  // A dispatched saga undo's result lands while the run unwinds.
  'cancelling',
];

/**
 * The run statuses crash recovery looks at ({@link StateStore.listIncompleteRuns} /
 * `listOrphanedRuns`): a `running` run whose turn died, and a `cancelling` run whose saga undo died
 * (or never started). A store must return both, or a crashed compensating cancel is never finished.
 */
export const RECOVERABLE_RUN_STATUSES: readonly RunStatus[] = ['running', 'cancelling'];

/**
 * A structured event a step (or its worker) emits while running — a log line and/or a sub-step
 * outcome. The dashboard renders these under the step, so you can see what happened inside a step
 * that the workflow treats as one unit (e.g. which of N parallel sub-processes ok/failed/skipped).
 */
export interface StepEvent {
  /** Epoch ms. */
  at: number;
  level: 'debug' | 'info' | 'warn' | 'error';
  message: string;
  /** Stable run identity for a sub-process. Distinct invocations of the same `name` carry distinct
   *  ids, so their phases and log trails never collapse into one. Absent on events emitted by the
   *  legacy `sub()` path, which keys by `name` instead. */
  subId?: string;
  /** For a sub-step/sub-process within the step: its name. */
  name?: string;
  /** Open, consumer-defined grouping label for a sub-process (e.g. a handler/lane). The dashboard
   *  groups rows by it. The library never interprets it. */
  group?: string;
  /** For a sub-step: its terminal outcome (closed enum — drives colour + aggregation). */
  status?: 'ok' | 'failed' | 'skipped';
  /** Open, consumer-defined intermediate phase label for a sub-process transition. Carries no
   *  terminal `status`; the library timestamps and orders it but never interprets it. */
  phase?: string;
  /** For a log line emitted *inside* a sub-process: that owning sub-process's name, so the dashboard
   *  can group a step's log trail under each sub-process instead of one flat list. Set on logs (no
   *  `status`); a worker stamps it from the sub-process it's running. The Python worker still sends
   *  it, and stored checkpoints carry it, so it stays; the TS step logger groups by `subId` instead. */
  process?: string;
  /** Optional structured payload. `data.durationMs` (number) overrides the derived duration. */
  data?: unknown;
}

/**
 * Handed to a local step's body (`ctx.step(name, (log) => …)`) so it can record what happened
 * inside the step — debug/info/warn/error lines and per-sub-process outcomes. The events are
 * checkpointed with the step and rendered under it in the dashboard. The remote/cross-language
 * counterpart is the worker attaching the same `StepEvent[]` to its `StepResult` (see the Python
 * SDK's `StepContext`), so observability is symmetric regardless of where the step ran.
 */
export interface StepLogger {
  debug(message: string, data?: unknown): void;
  info(message: string, data?: unknown): void;
  warn(message: string, data?: unknown): void;
  error(message: string, data?: unknown): void;
  /**
   * Signal "this step is ALIVE mid-flight" — the missing half of step liveness. Logs and sub-events
   * ship WITH the result when the step finishes, so a long step (a 15-minute browser batch) is
   * indistinguishable from a hung one until its `timeoutMs` fires. A heartbeat travels NOW: it
   * rearms the step's `timeoutMs` window on the engine (a beating step never falsely times out —
   * so `timeoutMs` can be tightened to "max silence", not "max duration") and the engine persists
   * the latest beat on the step's checkpoint (throttled), making liveness visible cross-process
   * (`durable:runs`, status commands, dashboard). Optional `progress` is any JSON-safe payload
   * (`log.heartbeat({done: 12, total: 50})`). Throttled internally (min ~5s between emissions) —
   * call it as often as you like, e.g. once per item of a batch. No-op where no emitter is wired
   * (local steps run in-process; the run itself is live).
   */
  heartbeat(progress?: unknown): void;
  /**
   * Aborted when the process running this step starts shutting down: a transport's `close()` on a
   * worker, the engine's `beginDrain()`/`drain()` for a local step. Shutdown waits for in-flight
   * steps only for a bounded time (`closeTimeoutMs` / `drainTimeoutMs`), so a long step — a batch,
   * a crawl — should check it between units of work and return (or throw) early instead of being cut
   * off mid-item when the process exits. Pass it to `fetch` and other APIs that take an `AbortSignal`.
   *
   * ```ts
   * for (const item of batch) {
   *   if (log.signal.aborted) break // the rest goes to the next run
   *   await process(item)
   * }
   * ```
   *
   * Returning early completes the step with whatever it returns. A step still running when the
   * shutdown budget runs out is handed back to the broker for another worker (queue, db and bullmq
   * transports), so stopping early is about not wasting that work, not about losing the step.
   * Never aborted outside a shutdown; also reachable ambiently as `currentStep()?.signal`.
   */
  readonly signal: AbortSignal;
  /** Record a sub-step / sub-process outcome (e.g. one of N parallel p-processes). */
  sub(name: string, status: 'ok' | 'failed' | 'skipped', message?: string, data?: unknown): void;
  /** Record a sub-process event. Typically pass `phase` for an intermediate transition (carrying no
   *  terminal status), or `status` for the terminal outcome — the type permits either; the engine
   *  interprets which is set. `id` is the run identity (distinct per invocation); `group` is an
   *  open grouping label. */
  subEvent(e: {
    id: string;
    name: string;
    group?: string | undefined;
    phase?: string | undefined;
    status?: 'ok' | 'failed' | 'skipped' | undefined;
    message?: string | undefined;
    data?: unknown;
  }): void;
  /**
   * Ergonomic sub-process lifecycle: run `body`, timing it, and record a terminal `ok` with the
   * measured `durationMs` on success — or `failed` (with the error message) if it throws, then
   * re-throw. `sp.phase(label)` records an intermediate transition; `sp.skip(reason)` a terminal
   * `skipped`. Logs emitted inside `body` are tagged to this sub-process so the dashboard groups
   * them under it. Returns whatever `body` returns. The TS twin of the Python SDK's `sub_process`.
   *
   * ```ts
   * const rows = await log.subProcess('fetch-data', async () => readEverything());
   * await log.subProcess('export-file', () => upload(rows));
   * ```
   */
  subProcess<T>(
    name: string,
    body: (sp: SubProcessHandle) => Promise<T> | T,
    opts?: { group?: string; id?: string },
  ): Promise<T>;
}

/** The handle a {@link StepLogger.subProcess} body receives to mark phases / a non-`ok` outcome. */
export interface SubProcessHandle {
  /** Record an intermediate phase transition (a consumer-defined label, no terminal status). */
  phase(phase: string, data?: unknown): SubProcessHandle;
  /** Record a terminal `skipped` outcome (e.g. nothing to do / validation failed). */
  skip(reason?: string, data?: unknown): void;
  /** Record a terminal `failed` outcome explicitly (the wrapper also does this if the body throws). */
  fail(reason?: string, data?: unknown): void;
}

export interface StepError {
  message: string;
  /** Optional machine-readable code, e.g. `declined`, `timeout`. */
  code?: string | undefined;
  /** Structured, JSON-serializable detail of the failure (e.g. validation issues), from
   *  `FatalError`'s third argument or a `details` on what a step handler threw. */
  details?: unknown;
  /** Whether the engine should treat this as retryable. */
  retryable?: boolean | undefined;
  stack?: string | undefined;
}

// ---------------------------------------------------------------------------
// StateStore — where runs and checkpoints live (Postgres / MySQL / SQLite via ORM adapters)
// ---------------------------------------------------------------------------

/** One buffered signal, as {@link StateStore.listBufferedSignals} returns it. */
export interface BufferedSignalRow {
  /** The store's row id (an auto-increment), as a string. Orders rows by insertion. */
  id: string;
  token: string;
  payload: unknown;
}

/**
 * A push channel between engine instances for "there is work": a run another process should pick up
 * now instead of on its next poll. Every message is a HINT, never the source of truth: a lost message
 * costs latency until the poll (the correctness backstop) finds the work, and a duplicate costs one
 * idle tick, since every pickup is arbitrated by the run's lease. 2.0 ships one over Postgres
 * `LISTEN/NOTIFY` (`LucidStateStore.createWakeBus`); the Redis control plane's `enqueued` message
 * plays the same role where a control plane is configured.
 */
export interface WakeBus {
  /** Tell every subscribed instance (this one included) that `runId` has work. */
  publish(runId: string): Promise<void>;
  /**
   * Be told of published work. `runId` is `undefined` after the channel (re)connected: messages
   * published while it was down are lost, so the subscriber should look for work once.
   */
  subscribe(listener: (runId: string | undefined) => void): () => void;
  /**
   * Whether this process is told of published work. `false` for one that only publishes. Absent reads
   * as `true`.
   */
  readonly listening?: boolean | undefined;
  /** Start listening, in a process that only published so far (a worker loop starting). Idempotent. */
  startListening?(): void;
  /** Stop listening and release the channel's connection. */
  close(): Promise<void>;
}

/** How {@link StateStore.settleTurn} lets go of the lease. */
export interface SettleTurnOptions {
  release: 'always' | 'unlessWakeRequested';
  /** Checkpoint seqs to report back as settled (see {@link TurnSettle.settledSeqs}). */
  waitSeqs?: readonly number[] | undefined;
  /** The run holds no singleton slot: a terminal settle has no admission marker to drop. */
  slotFree?: boolean | undefined;
  /**
   * Report, from the same write, whether a signal waiter exists on `token` and whether any exists
   * whose token starts with `prefix` (see {@link TurnSettle.waiters}). Optional to honour.
   */
  waiterProbe?: { token: string; prefix: string } | undefined;
  /**
   * Dispatched steps' `pending` rows to write with the outcome, each only if its position has no row
   * yet, and only when the outcome applies (see {@link TurnSettle.inserted}). Only passed to a store
   * with {@link StateStore.foldsTurnWrites}.
   */
  insert?: readonly StepCheckpoint[] | undefined;
}

/** The outcome of {@link StateStore.settleTurn}. */
export interface TurnSettle {
  applied: boolean;
  /** The lease is no longer the caller's (meaningful when `applied`). */
  released: boolean;
  /** The `waitSeqs` whose checkpoints were settled, read after the release. */
  settledSeqs: number[];
  /**
   * Whether the run carried a {@link WorkflowRun.wakeRequestedAt} when the outcome was written, when
   * the store reads it back (`undefined`: not known). A run never asked for a wake has no wake
   * reasons kept to clean up.
   */
  woken?: boolean | undefined;
  /** {@link SettleTurnOptions.waiterProbe}'s answer, when the store read it (else `undefined`). */
  waiters?: { token: boolean; prefix: boolean } | undefined;
  /** The seqs of {@link SettleTurnOptions.insert} that were written. */
  inserted?: number[] | undefined;
}

/** The lease {@link StateStore.settleResultsIfPending} may take on the run its results belong to. */
export interface SettleLease {
  owner: string;
  leaseUntilMs: number;
  nowMs: number;
  /** As {@link BeginTurnOptions.namespaces}. */
  namespaces?: readonly string[] | undefined;
}

/** What {@link StateStore.beginTurn} does besides taking the lease. */
export interface BeginTurnOptions {
  /**
   * Flip a `pending` run to `running` (and stamp its `updatedAt` with `nowMs`) when its workflow is one
   * of these, each given as {@link turnStartKey}`(workflow, version)`: the workflows the caller will
   * run as soon as it holds the lease. A run of any other workflow keeps its status.
   */
  startWorkflows?: readonly string[] | undefined;
  /** Read the run's history (and its frontier) after taking the lease. */
  history?: boolean | undefined;
  /** Statuses whose runs are neither leased nor returned (e.g. the terminal ones). */
  skipStatuses?: readonly RunStatus[] | undefined;
  /**
   * Only lease a run whose namespace is one of these (a missing namespace matches when `'default'`
   * is listed, as `namespaceFilterValues` builds it). Omit for any namespace.
   */
  namespaces?: readonly string[] | undefined;
}

/** How {@link BeginTurnOptions.startWorkflows} names a workflow version. */
export function turnStartKey(workflow: string, version: string): string {
  return `${workflow}\u001f${version}`;
}

/** A turn begun by {@link StateStore.beginTurn}: the leased run as it reads after the call. */
export interface TurnStart {
  run: WorkflowRun;
  /** This call flipped the run from `pending` to `running` (`run.status` reads `running`). */
  started: boolean;
  /** The run's checkpoints, when `history` was asked for (see {@link StateStore.beginTurn}). */
  history?: StepCheckpoint[] | undefined;
  /** The highest checkpoint or waiter seq of the run, `-1` for none; with `history`. */
  frontier?: number | undefined;
}

export interface StateStore {
  /**
   * Provision the tables/collections this store needs, idempotently. Called on boot when the
   * module's `autoSchema` is on. Optional: stores that need no setup (in-memory) omit it.
   */
  ensureSchema?(): Promise<void>;

  /**
   * Persist a NEW run. MUST reject a duplicate id (throw `RunAlreadyExistsError`) rather than
   * overwrite. A SQL store should detect the duplicate without a failing statement (an insert that
   * writes nothing on conflict): a primary-key violation aborts a surrounding Postgres transaction,
   * such as an app's test `wrapInGlobalTransaction`. The engine treats the throw as "someone else already
   * started this id", re-reads the existing run and returns its state, which is what makes
   * `start`/`signalWithStart`/scheduler double-fires converge on one run instead of forking or
   * clobbering the winner's state.
   */
  createRun(run: WorkflowRun): Promise<void>;
  updateRun(runId: string, patch: Partial<WorkflowRun>): Promise<void>;

  /**
   * Conditional (compare-and-set) variant of {@link updateRun}: apply `patch` ONLY IF the run's
   * CURRENTLY PERSISTED `status` is one of `expectedStatuses` at write time. Returns `true` when the
   * write was applied, `false` when the predicate did not match — a non-match is a normal outcome,
   * never a throw.
   *
   * The predicate MUST be evaluated atomically with the write — part of the same UPDATE statement for
   * a SQL store, or the same synchronous check (no `await` between read and mutate) for an in-process
   * store. A JS read-then-write is a TOCTOU race, not a substitute: two racing callers could both
   * observe a matching status before either writes.
   *
   * Exists so a terminal-status write (settling a run `completed`/`failed`, or re-suspending it) can't
   * silently clobber a state change — e.g. an operator's `cancelled` — that landed while the write's
   * outcome was still being computed from a now-stale run snapshot.
   */
  updateRunIf(
    runId: string,
    expectedStatuses: RunStatus[],
    patch: Partial<WorkflowRun>,
  ): Promise<boolean>;

  /**
   * End `owner`'s turn of `runId` with its outcome, in one atomic step where the store can (one
   * statement on Postgres and SQLite): {@link updateRunIf}`(runId, expectedStatuses, patch)`, and, when
   * that applied, let go of the lease `owner` holds in the SAME write:
   *
   * - `release: 'always'` (a terminal outcome): clear the lease if `owner` holds it.
   * - `release: 'unlessWakeRequested'` (a suspend): clear it only while the run carries no
   *   {@link WorkflowRun.wakeRequestedAt}, exactly like {@link releaseRunLockUnlessWakeRequested}.
   *
   * `released` is `true` when the lease is not `owner`'s any more (released by this call, or already
   * someone else's), `false` when a wake request kept it. With `waitSeqs`, `settledSeqs` lists those of
   * them whose checkpoint is `completed` or `failed`, read in the same atomic step, AFTER the release:
   * a result that landed before the release is seen here, one that lands after it finds the lease free
   * (see the engine's suspend). When `patch` settles the run terminally, the singleton admission marker
   * is dropped from its tags as {@link updateRunIf} does, unless `slotFree` says the run holds no slot
   * (then the store need not read the tags first).
   *
   * Not applied (`applied: false`): nothing is written and the lease is left as it was.
   */
  settleTurn(
    runId: string,
    owner: string,
    expectedStatuses: RunStatus[],
    patch: Partial<WorkflowRun>,
    opts: SettleTurnOptions,
  ): Promise<TurnSettle>;

  /**
   * Atomically claim a singleton slot for `runId` — the store half of the `singleton` gate. Required
   * for ATOMIC singleton admission; without it the engine falls back to a non-atomic scan and warns once.
   *
   * Inside ONE critical section that serializes competing claims BEFORE it reads (a transaction with
   * `SELECT … FOR UPDATE`, or a write lock taken first; a plain list-then-update is unsafe across
   * engine instances): read the active (`pending`/`running`/`suspended`/`blocked`) runs of `workflow`
   * carrying `tag`, then decide with {@link singletonAdmissionTags} — runs already carrying the
   * reserved `durable:singleton:admitted` tag keep their slots, and the free ones go to the oldest
   * unadmitted waiters by `(createdAt, id)`. On admission persist the returned tags and return `true`
   * (also `true`, without a write, when the run already holds a slot).
   *
   * On denial, when `retryWakeAt` is given, park the candidate `suspended` with that `wakeAt` under the
   * same locks ({@link singletonAdmissionDenialPatch}), and never write a run that is no longer active
   * (a concurrent cancel must not be resurrected). Return `false` for a missing or inactive run.
   *
   * The slot is released by the terminal settle: `updateRun`/`updateRunIf` writing a terminal status
   * must drop the reserved tag. An expired execution lease never releases it.
   */
  tryAdmitSingleton?(
    runId: string,
    tag: string,
    workflow: string,
    limit: number,
    retryWakeAt?: number,
  ): Promise<boolean>;

  getRun(runId: string): Promise<WorkflowRun | null>;
  /**
   * The runs with these ids, in any order; an id with no run (or one outside the store's read scope)
   * is left out. One `IN (...)` read: the engine looks up a fan's children with it (which to start,
   * which already finished) instead of one {@link getRun} per child. Callers pass bounded batches.
   *
   * Optional: without it the engine reads each run with {@link getRun}, a few at a time.
   */
  getRuns?(runIds: string[]): Promise<WorkflowRun[]>;

  /**
   * Hard-delete a run and everything tied to it (its checkpoints, signal waiters, and search-attribute
   * index rows). Idempotent: deleting an unknown run is a no-op. This removes exactly the one run — the
   * engine's {@link WorkflowEngine.deleteRun} handles the child-subtree cascade.
   */
  deleteRun(runId: string): Promise<void>;

  /**
   * {@link deleteRun} for a batch of runs: every id's checkpoints, signal waiters, attribute rows and
   * run row, as a few `IN (...)` statements in one transaction instead of four statements per run.
   * Unknown ids are ignored. Like {@link deleteRun} it removes exactly the listed runs; the engine's
   * `purgeRuns` and retention sweep walk the child edges first.
   *
   * Optional: a store that omits it gets one {@link deleteRun} per id.
   */
  deleteRuns?(runIds: string[]): Promise<void>;

  getCheckpoint(runId: string, seq: number): Promise<StepCheckpoint | null>;
  /**
   * The run's checkpoints at `seqs`, in `seq` order; a seq with no checkpoint is left out, and an
   * empty `seqs` reads nothing. The engine reads a batch of one run's step results' checkpoints
   * through it, one call per batch. Optional: without it, one {@link getCheckpoint} per seq.
   */
  getCheckpoints?(runId: string, seqs: number[]): Promise<StepCheckpoint[]>;
  /**
   * {@link getCheckpoints} as a step result's settle reads them: the same rows, each without its
   * `input` (left out of the read, not dropped after it). A settle needs the row's status, name,
   * group, queue and timings, never what the step was called with, and the step being settled is the
   * one whose input is still fresh: an LLM step's prompt was otherwise read back on every result.
   * The engine reads through it only when the store also has {@link settleCheckpointsIfPending},
   * since the whole-row write it falls back to needs the input. Optional: without it,
   * {@link getCheckpoints} (or {@link getCheckpoint} per result).
   */
  getCheckpointsForSettle?(runId: string, seqs: number[]): Promise<StepCheckpoint[]>;
  /**
   * Persist a checkpoint and advance the run atomically. Durable semantics depend on this
   * being a single transaction; stores without transactions cannot give the strong guarantee.
   */
  saveCheckpoint(checkpoint: StepCheckpoint): Promise<void>;
  /**
   * {@link saveCheckpoint} for many checkpoints in one call: each is written (inserted, or
   * overwriting the row at its `(runId, seq)`), in a few statements and one transaction, so a
   * rejection writes nothing. The entries name distinct rows. The engine writes a step fan's new
   * `pending` checkpoints through it before dispatching them. Optional: without it, one
   * {@link saveCheckpoint} per checkpoint.
   */
  saveCheckpoints?(checkpoints: StepCheckpoint[]): Promise<void>;
  /**
   * Overwrite the checkpoint at `(runId, seq)` with `checkpoint`, but only while the stored row is
   * still `pending`; resolves whether it wrote. The engine writes a dispatched step's row from two
   * places at once (a turn stamping its redispatch deadline, and the worker's result settling it),
   * so a blind {@link saveCheckpoint} from a row read a moment earlier can put a `completed` step
   * back to `pending`. This is the compare-and-set that prevents it.
   *
   * Optional: a store that omits it falls back to {@link saveCheckpoint}, which keeps that race.
   */
  saveCheckpointIfPending?(checkpoint: StepCheckpoint): Promise<boolean>;
  /**
   * {@link saveCheckpointIfPending} for many checkpoints in one call: resolves, per entry and in
   * input order, whether it wrote. Same result as calling it on each entry in turn (a later entry for
   * the same `(runId, seq)` is compared against the earlier one's write), with each row's
   * compare-and-set still atomic. The call as a whole is atomic too: if it rejects, nothing was
   * written. The engine settles a batch of one run's step results through it, one call per batch.
   *
   * Optional: a store that omits it gets one {@link saveCheckpointIfPending} per entry.
   */
  saveCheckpointsIfPending?(checkpoints: StepCheckpoint[]): Promise<boolean[]>;
  /**
   * Renew (or, with `undefined`, clear) a dispatched step's lease: set the checkpoint's `wakeAt` to `wakeAt`, but only while the row
   * at `(runId, seq)` is still `pending` AND its `wakeAt` still equals `expectedWakeAt` (`undefined`
   * = absent); every other column stays as stored. Resolves whether it wrote. The engine renews a
   * step's lease from a worker heartbeat with a read followed by this write, and in between another
   * instance may settle the step (its result) or re-dispatch it (a new `attempts` and deadline). This
   * is the compare-and-set that keeps the renewal from undoing either.
   *
   * Optional: a store that omits it gets the read row written back through
   * {@link saveCheckpointIfPending}, which still never touches a settled row but can roll back a
   * concurrent re-dispatch.
   */
  renewCheckpointLease?(
    runId: string,
    seq: number,
    expectedWakeAt: number | undefined,
    wakeAt: number | undefined,
  ): Promise<boolean>;
  /**
   * Settle step results onto their checkpoints: per entry and in input order, while the row at
   * `(runId, seq)` is still `pending`, write the entry's `status`, `output`, `error`, `events`,
   * `startedAt` and `finishedAt` (an absent value is written as absent), clear `wakeAt` (on a
   * `pending` row it is the lost-dispatch lease, which ends with the settle: kept, a failed step's
   * retry would wait for it instead of its backoff) and leave every other column as stored;
   * resolves whether each entry wrote. Same claim as {@link saveCheckpointsIfPending}: a
   * later entry for a row an earlier one settled loses, and a rejection writes nothing. The engine
   * settles worker results through it, so a step's `input` (an LLM step carries its whole prompt)
   * is written once, when the step is dispatched, not again when its result lands.
   *
   * Optional: a store that omits it gets the whole row rewritten through
   * {@link saveCheckpointsIfPending} / {@link saveCheckpointIfPending}.
   */
  settleCheckpointsIfPending?(settlements: StepSettlement[]): Promise<boolean[]>;
  /**
   * Settle steps from their worker results and read them back, in one round trip where the store
   * can: per entry and in input order, while the row at `(runId, seq)` is still `pending` and its run
   * is in one of {@link SETTLEABLE_RUN_STATUSES} (a result for a finished run settles nothing here),
   * write the result (see {@link StepResultSettlement} for what keeps its stored value) and resolve
   * the row as it now reads, without its `input` (as {@link getCheckpointsForSettle} reads it),
   * together with the run's `status` and `wakeAt` as they read when it settled. `null` for an entry
   * that wrote nothing: the row is absent or already settled, or its run is not settleable. Claims
   * like {@link settleCheckpointsIfPending}: a later entry for a row an earlier one settled loses,
   * and a rejection writes nothing.
   *
   * The engine settles a batch of one run's results through it without reading the rows or the run
   * first; an entry that comes back `null` goes through the read-first path (a redelivery, a step
   * gone, a late result for a finished run).
   *
   * Optional: a store that omits it gets the reads followed by {@link settleCheckpointsIfPending}.
   */
  settleResultsIfPending?(
    results: StepResultSettlement[],
    opts?: { lease?: SettleLease | undefined },
  ): Promise<(SettledStepResult | null)[]>;
  /**
   * The store writes a dispatched step's two boundaries together: {@link settleTurn} honours
   * {@link SettleTurnOptions.insert} (the next step's `pending` row, with the suspend that waits on
   * it), and {@link settleResultsIfPending} honours `opts.lease`: having settled a result, take the
   * lease of its run when the run is `suspended` and unleased, in the same atomic step. `opts.lease`
   * comes with results of ONE run. That halves the commits of a dispatched step. Needs
   * {@link renewCheckpointLease}.
   *
   * Optional: with it absent the engine writes the row, and takes the lease, on their own.
   */
  readonly foldsTurnWrites?: boolean | undefined;
  /**
   * Write `checkpoint` only if the run has no checkpoint at its `seq` yet; resolves whether it wrote.
   * The engine writes a step it dispatches for the first time through it, instead of reading the
   * position first: a row already there (written by a turn it did not see) is then read and acted on.
   *
   * Optional: a store that omits it gets a {@link getCheckpoint} before the {@link saveCheckpoint}.
   */
  insertCheckpointIfAbsent?(checkpoint: StepCheckpoint): Promise<boolean>;
  /**
   * Which of `transports` (transport ids) a `pending` checkpoint still names
   * ({@link StepCheckpoint.transport}): the transports a step's result may still come back on. An
   * engine that builds transports on demand reads it at boot, so a result dispatched on a transport
   * before a restart is still consumed after it.
   *
   * Optional: a store that omits it cannot tell, and such a transport is built again only when a
   * step pins it (list it in `transportPool` to build it at every boot).
   */
  listPendingTransports?(transports: string[]): Promise<string[]>;

  /**
   * Pull the timer of every run in `runIds` that is still `suspended` IN to `wakeAt`: write `wakeAt`
   * where the run's `wakeAt` is absent or later, and leave every other run (another status, or a
   * timer already due by then) untouched. One statement for the whole list in a SQL store — the
   * predicate lives in its WHERE clause, so no prior read is involved.
   *
   * The engine marks the runs a batch of settled step results owes a turn through it, before the
   * results are acknowledged, so a pod dying between the acknowledgement and the resume leaves every
   * such run due one lease later instead of on its reconcile timer.
   *
   * Optional: without it the engine writes each run with {@link updateRunIf}.
   */
  pullRunWakesIn?(runIds: string[], wakeAt: number): Promise<void>;

  /**
   * Used by recovery on boot to find runs to resume: the {@link RECOVERABLE_RUN_STATUSES} (crashed,
   * left `running`, or a compensating cancel left `cancelling`). When `namespace` is
   * given, restrict to runs in that worker-pool partition (ANDed); omit it to return all (back-compat).
   */
  listIncompleteRuns(namespace?: string): Promise<WorkflowRun[]>;

  /**
   * {@link RECOVERABLE_RUN_STATUSES} runs (`running` or `cancelling`) whose recovery lease is free
   * (`locked_until` NULL or `<= nowMs`) — the ORPHANS a
   * periodic recovery pass should reclaim, capped at `limit`. Optional but strongly recommended:
   * without it the engine falls back to {@link listIncompleteRuns} and filters in process, which on
   * a busy fleet fetches (and lock-probes) every healthy running run once per tick per worker. When
   * `namespace` is given, restrict to that worker-pool partition (ANDed).
   *
   * When `owner` is given, ALSO return `running` runs whose lease is still live but held by `owner`
   * (`locked_by = owner`, ORed with the free/expired predicate). The engine passes its own
   * `instanceId` for one lease window after boot, so an instance that restarts under a stable id
   * (a pod name) after a crash reclaims the leases its previous incarnation left behind at once,
   * instead of waiting up to `leaseMs` for them to expire; the engine itself filters out the runs
   * the live process is executing. A store that ignores `owner` keeps the expiry-only behaviour.
   */
  listOrphanedRuns?(
    nowMs: number,
    limit: number,
    namespace?: string,
    owner?: string,
  ): Promise<WorkflowRun[]>;

  /**
   * The oldest `pending` runs awaiting dispatch (FIFO, by `createdAt`), capped at `limit`. When
   * `namespace` is given, restrict to runs in that worker-pool partition (ANDed); omit it for all.
   */
  listPendingRuns(limit: number, namespace?: string): Promise<WorkflowRun[]>;

  /**
   * Claim up to `limit` of the oldest `pending` runs that no instance holds (no lease, or one that
   * expired by `nowMs`): lease each to `owner` until `leaseUntilMs` and resolve them as locked, in
   * one statement where the store can. Rows another claimer is locking right now are skipped, not
   * waited on (`FOR UPDATE SKIP LOCKED`), so instances polling at once split the backlog instead of
   * racing for the same rows. `namespace` and the read scope filter like {@link listPendingRuns}.
   * Concurrent claimers never get the same run; a row one of them skipped may be left for a later
   * claim.
   *
   * Optional: a store that omits it gets {@link listPendingRuns} and a {@link tryLockRun} per run.
   */
  claimPendingRuns?(
    limit: number,
    owner: string,
    leaseUntilMs: number,
    nowMs: number,
    namespace?: string,
  ): Promise<WorkflowRun[]>;

  /**
   * Suspended runs whose durable timer is due (`wakeAt <= nowMs`), or that carry a
   * {@link WorkflowRun.wakeRequestedAt}, ready to resume. When `namespace`
   * is given, restrict to runs in that worker-pool partition (ANDed); omit it to return all. `limit`
   * (when given) caps the batch — a backlog drains over several polls; a store may ignore it
   * (back-compat), the engine tolerates larger batches.
   */
  listDueTimers(nowMs: number, namespace?: string, limit?: number): Promise<WorkflowRun[]>;

  /**
   * When the next run {@link listDueTimers} returns comes due: the smallest `wakeAt` of the
   * `suspended` runs (of `namespace`, when given), `0` when one carries a
   * {@link WorkflowRun.wakeRequestedAt} (due now), `undefined` when none waits on either. The worker
   * loop asks it before an idle wait longer than its tick, so the wait never outlasts a timer.
   * Optional: without it the loop never backs off. Two indexed reads on the SQL store.
   */
  nextDueTimerAt?(namespace?: string): Promise<number | undefined>;

  /**
   * Atomically acquire the recovery lease on a run for `owner` until `leaseUntilMs`, but only if
   * it is currently unlocked or its lease has expired (`<= nowMs`). Returns whether it was
   * acquired — so concurrent engine instances never recover the same run twice.
   */
  tryLockRun(runId: string, owner: string, leaseUntilMs: number, nowMs: number): Promise<boolean>;
  /**
   * Begin a turn of `runId` for `owner`, in one atomic step where the store can (one statement on
   * Postgres): take the run's lease exactly like {@link tryLockRun}, optionally start it (flip
   * `pending` → `running`, stamping `updatedAt`; see {@link BeginTurnOptions.startWorkflows}), and
   * optionally read its history. Resolves `null`, and
   * changes nothing, when the lease is held by someone else, the run does not exist, its status is in
   * `opts.skipStatuses`, or it is outside `opts.namespaces` or the store's read scope.
   *
   * The history is the run's checkpoints in `seq` order, with `input` left out of `completed` ones
   * (as a replay needs them), read AFTER the lease was taken, plus the run's history frontier: the
   * highest `seq` of any checkpoint or signal waiter of the run (`-1` when it has neither). Nothing
   * can be written past the frontier while the lease is held, which lets a turn skip reading those
   * positions (see `HistoryFrontier`).
   *
   * Required in 2.0 (it replaces 1.x's optional `tryLockRunAndGet`).
   */
  beginTurn(
    runId: string,
    owner: string,
    leaseUntilMs: number,
    nowMs: number,
    opts?: BeginTurnOptions,
  ): Promise<TurnStart | null>;

  /**
   * Release a run's recovery lease so another instance can pick it up (e.g. once it suspends).
   *
   * When `owner` is given, release ONLY if that owner still holds the lease (a conditional write,
   * atomic like {@link renewRunLock}) — so an executor whose lease was already taken over (its turn
   * outlived the lease and another instance re-acquired) cannot wipe the NEW owner's lease and open
   * the door to a third concurrent executor. Omit `owner` only for an operator-style unconditional
   * clear (e.g. `requeue`'s explicit stale-lease reset). A store implemented against the older
   * single-argument signature simply ignores `owner` — that degrades to the previous (unfenced)
   * behavior, never breaks.
   */
  releaseRunLock(runId: string, owner?: string): Promise<void>;
  /**
   * Release `owner`'s lease on `runId` only while the run carries no
   * {@link WorkflowRun.wakeRequestedAt}, in one conditional write; resolve whether it released. A turn
   * that suspends lets go through it, so a wake refused during the turn (it set the marker) is never
   * lost between the holder's last look and its release: the holder keeps the lease and runs another
   * turn instead. Optional: without it the engine releases, then reads the run back.
   */
  releaseRunLockUnlessWakeRequested?(runId: string, owner: string): Promise<boolean>;

  /**
   * Extend a run's lease to `leaseUntilMs`, but ONLY if `owner` still holds it — so a live worker
   * heartbeating its long run keeps the lease, while a dead worker's lease still expires and gets
   * reclaimed. Returns false if the lease was lost (taken over or released).
   */
  renewRunLock(runId: string, owner: string, leaseUntilMs: number): Promise<boolean>;

  /** Record that a run is suspended waiting for an external signal `token`. */
  putSignalWaiter(waiter: SignalWaiter): Promise<void>;
  /** Atomically take (and remove) the run waiting on `token`, if any. */
  takeSignalWaiter(token: string): Promise<SignalWaiter | null>;
  /** List waiters whose `token` starts with `prefix` — used to fan out an event to its subscribers. */
  listSignalWaiters(prefix: string): Promise<SignalWaiter[]>;

  /**
   * All waiters registered BY these runs (`run_id IN (...)`). Optional but strongly recommended:
   * the dashboard stamps "waiting on X" onto a page of runs and the engine resolves a parent's
   * children — without this they fall back to `listSignalWaiters('')`, a full-table scan per page
   * load. Pair the implementation with an index on `run_id`.
   */
  listSignalWaitersByRunIds?(runIds: string[]): Promise<SignalWaiter[]>;

  /**
   * Whether run `runId` still has at least one waiter whose `token` starts with `tokenPrefix` (an
   * exact prefix: `%`/`_` in the prefix are literal characters, not wildcards, and the match is
   * case-sensitive). The `ctx.all` join barrier asks this after each child settles, so it must stay
   * O(1)-ish however many siblings are still waiting: answer it with a bounded lookup, never by
   * listing the whole group.
   *
   * Optional: a store without it keeps `ctx.all` correct, but the parent replays once per settled
   * child instead of once per fan.
   */
  hasSignalWaiter?(runId: string, tokenPrefix: string): Promise<boolean>;

  /**
   * Register a batch of awaited children: for each entry, put `waiter` and upsert `checkpoint` (the
   * parent's `running` placeholder for that child). `ctx.all` calls it once per chunk of a fan, so a
   * wide fan costs a handful of round trips instead of two per child.
   *
   * Every entry's waiter must be durable no later than its checkpoint: the engine reads an existing
   * placeholder as proof the waiter was put, and never re-puts it. Writing both in one transaction
   * satisfies that.
   *
   * Optional: without it the engine puts each waiter, then saves each checkpoint.
   */
  registerChildWaits?(entries: ChildWait[]): Promise<void>;

  /**
   * Atomically replace run `runId`'s checkpoints with `seq` in `[fromSeq, toSeq]` by the single
   * checkpoint `into`, whose `seq` lies in that range. `ctx.all` folds a settled group of children
   * into one checkpoint this way, so every later turn of the parent loads one row instead of one per
   * child. A delete over a contiguous seq range, served by the `(run_id, seq)` primary key.
   *
   * Optional: without it a settled fan keeps one checkpoint per child.
   */
  compactCheckpoints?(
    runId: string,
    fromSeq: number,
    toSeq: number,
    into: StepCheckpoint,
  ): Promise<void>;

  /**
   * Delete the EXACT waiter row — `token` AND `runId` AND `seq` must all match — no-op if absent.
   * Unlike {@link takeSignalWaiter}, which deletes ANY row for `token` (fine when the caller just won
   * the race to consume it), this is for a caller removing its OWN registration after resolving the
   * wait some other way (a buffered hit, a timeout): blind `takeSignalWaiter(token)` there could steal
   * a DIFFERENT run's waiter that has since claimed the same token (`token` is the store's primary key,
   * so a later `putSignalWaiter` for the same token replaces the row). The exact-match variant only
   * ever removes the row this caller itself put there.
   */
  removeSignalWaiter(waiter: SignalWaiter): Promise<void>;

  /**
   * Buffer a signal whose waiter hasn't arrived yet, so the next `waitForSignal(token)` consumes it
   * instead of it being lost (FIFO per token). Makes signals reliable regardless of timing and
   * powers `signalWithStart`.
   */
  bufferSignal(token: string, payload: unknown): Promise<void>;
  /** Take the oldest buffered signal for `token` (FIFO), or null if none is buffered. */
  takeBufferedSignal(token: string): Promise<{ payload: unknown } | null>;
  /**
   * A page of buffered signals whose token starts with `tokenPrefix` (matched literally, `%` and `_`
   * included), in insertion (`id`) order, after `afterId` (exclusive; `undefined` = from the start),
   * at most `limit` rows. The read behind {@link WorkflowEngine.sweepBufferedSignals}, which deletes
   * buffered child completions nothing will consume; it pages by primary key, so it stays cheap on a
   * large table. Optional: without it (or {@link deleteBufferedSignals}) the sweep does nothing.
   */
  listBufferedSignals?(
    tokenPrefix: string,
    afterId: string | undefined,
    limit: number,
  ): Promise<BufferedSignalRow[]>;
  /** Delete the buffered signals with these {@link BufferedSignalRow.id}s; unknown ids are ignored. */
  deleteBufferedSignals?(ids: string[]): Promise<void>;
  /**
   * Up to `limit` distinct tokens starting with `prefix` that have at least one buffered signal.
   * Reads no payload and consumes nothing. Optional: the entity lost-wake reconcile
   * (`engine.reconcileEntityWakes`) uses it to find entity ops buffered while no wake reached their
   * entity; without it that reconcile is a no-op.
   */
  listBufferedSignalTokens?(prefix: string, limit: number): Promise<string[]>;

  /**
   * Buffer a published event that matched NO live waiter, so a LATER `ctx.waitForEvent(name, { match })`
   * still consumes it instead of it being silently dropped — the events analog of {@link bufferSignal}'s
   * reliability contract for signals, but MATCH-based rather than token-based: an event's buffer is keyed
   * by `name` alone (many waiters can share a name with different `match` criteria), so consumption is
   * list ({@link listBufferedEvents}) + evaluate the WAITER's own match predicate + claim
   * ({@link removeBufferedEvent}) — never a blind take, because the store has no way to know which
   * candidate a given waiter wants. `input.id` is minted by the caller (engine.publishEvent) so
   * {@link removeBufferedEvent} can later target this exact row.
   */
  bufferEvent(input: {
    name: string;
    payload: unknown;
    id: string;
    publishedAt: number;
  }): Promise<void>;
  /**
   * Buffered events for `name`, OLDEST (`publishedAt`) first, capped at `limit`. A waiter scans these,
   * evaluates its own `eventMatches(payload, match)` locally, and claims the one it wants via
   * {@link removeBufferedEvent} — the match predicate belongs to the WAITER, never the store.
   */
  listBufferedEvents(
    name: string,
    limit: number,
  ): Promise<Array<{ id: string; payload: unknown; publishedAt: number }>>;
  /**
   * Atomically delete the buffered event `id`. Returns `true` iff a row was actually deleted, `false`
   * if it was already gone (claimed by a concurrent waiter, reclaimed by `engine.publishEvent`'s own
   * late re-check, or pruned as expired) — the arbiter under concurrency: whichever caller's delete
   * returns `true` is the one that gets to deliver the payload; every other caller backs off.
   */
  removeBufferedEvent(id: string): Promise<boolean>;
  /**
   * Delete up to `limit` buffered events published before `publishedBefore` (epoch ms), oldest
   * first, across every name; resolves how many it deleted. What the engine's `eventBufferTtlMs`
   * prune calls, so an event nobody ever waits for does not stay in the table forever.
   *
   * Optional: without it the prune has no way to enumerate names, and expired events are only skipped
   * (and removed) when a `waitForEvent` for their name scans them.
   */
  pruneBufferedEvents?(publishedBefore: number, limit: number): Promise<number>;

  /**
   * Run `work` in a SINGLE store transaction — giving it the store-native transaction handle (`raw`)
   * for the caller's own DB writes plus a `saveCheckpoint` that commits IN THE SAME transaction, so a
   * business write and the step's "done" checkpoint are atomic (exactly-once). Optional — only the SQL
   * adapters implement it; `ctx.transaction` errors on a store without it.
   */
  transaction?<T>(work: (tx: StoreTransaction) => Promise<T>): Promise<T>;

  // Dashboard queries
  listRuns(query: RunQuery): Promise<WorkflowRun[]>;
  /**
   * How many runs match `query` — a single `COUNT(*)` over the same predicates {@link listRuns}
   * applies, without materializing a row. What the start-time concurrency quota asks on every start
   * (`tag = concurrency:<key> AND status IN (...)`), so it must stay an aggregate, not a listing.
   * Optional: without it the engine counts a {@link listRuns} result.
   */
  countRuns?(query: Omit<RunQuery, 'page' | 'size'>): Promise<number>;

  /**
   * Count the runs matching `query`, grouped by `(status, origin)`: the totals behind a console's
   * status and origin chips in ONE aggregate, instead of a listing counted in memory. Cells with a
   * zero count are absent; a run with no (or a blank) origin counts under `origin: null`.
   *
   * Optional: without it `runFacetsOf` counts a {@link listRuns} result, which is correct but
   * unbounded.
   */
  runFacets?(query: RunFacetQuery): Promise<RunFacetRow[]>;

  // Persisted schedules (optional) — see {@link ScheduleRecord}. A store implements all five or none;
  // `engine.schedules` refuses to run on a store without them.

  /** Insert or fully replace the schedule `record.id`. */
  saveSchedule?(record: ScheduleRecord): Promise<void>;
  /** The schedule `id`, or null. */
  getSchedule?(id: string): Promise<ScheduleRecord | null>;
  /**
   * Patch the schedule `id`. With `expectedNextFireAt`, a compare-and-set: the patch applies only if
   * the stored `nextFireAt` still equals it (`null` matching NULL) — how two schedulers racing on the
   * same due schedule agree on who advanced it. Returns whether a row was updated.
   */
  updateSchedule?(
    id: string,
    patch: Partial<Omit<ScheduleRecord, 'id' | 'createdAt'>>,
    expectedNextFireAt?: number | null,
  ): Promise<boolean>;
  /** Delete the schedule `id`. Returns whether it existed. Its past runs are left alone. */
  deleteSchedule?(id: string): Promise<boolean>;
  /** Schedules matching `query`, ordered by `nextFireAt` ascending (never-firing last), then `id`. */
  listSchedules?(query: ScheduleQuery): Promise<ScheduleRecord[]>;
  listCheckpoints(runId: string): Promise<StepCheckpoint[]>;
  /**
   * {@link listCheckpoints}, except that a `completed` row comes back without its `input`. The
   * engine reads a run's checkpoints through it at the start of every turn, and replaying a
   * completed step needs only its output; a `pending`, `running` or `failed` row keeps its `input`,
   * which a re-dispatch or a retry sends again. The input is left out of the query itself, so it is
   * never read from the database.
   *
   * Optional: a store that omits it gets {@link listCheckpoints}.
   */
  listCheckpointsForReplay?(runId: string): Promise<StepCheckpoint[]>;

  /**
   * The distinct values of ONE filter axis over the runs matching `query`, with counts — what a
   * console's workflow/tenant/tag/attribute pickers list instead of asking an operator to type a
   * value blind.
   *
   * Scoped by the SAME predicates the list is under (`query`), so the options narrow as the operator
   * narrows: picking a tenant leaves the tag picker offering only tags that tenant's runs actually
   * carry, and a picker never offers a value that would return an empty list.
   *
   * Bounded by {@link RunValueFacetOptions} — read its `scan` note before trusting a `tag` count.
   *
   * Optional: a store that omits it still works — callers fall back to counting a bounded
   * {@link listRuns} scan in-process (see `run-value-facets.ts`), which is correct but approximate
   * on the non-column axes.
   */
  runValueFacets?(
    axis: RunValueAxis,
    query: RunFacetQuery,
    opts?: RunValueFacetOptions,
  ): Promise<RunValueFacetRow[]>;

  /**
   * Persist the latest worker heartbeat for the step at (`runId`, `seq`) — see
   * {@link StepCheckpoint.lastHeartbeatAt}. Optional: the engine calls it best-effort and throttled
   * (a store without it simply has no persisted step liveness; nothing else degrades). A no-matching-
   * checkpoint update is a silent no-op (the beat may race the checkpoint's own insert or outlive a
   * completed step). An absent `progress` (a liveness or pickup beat) keeps the stored
   * {@link StepCheckpoint.heartbeatProgress}: only `lastHeartbeatAt` moves, so an automatic
   * liveness beat never erases the handler's last progress.
   */
  recordStepHeartbeat?(runId: string, seq: number, at: Date, progress?: unknown): Promise<void>;

  /**
   * The LATEST checkpoint for `runId` whose `name` equals `name` exactly (highest `seq` wins), or
   * `undefined` if none. A targeted read that avoids fetching + deserializing every checkpoint just to
   * keep one match — the store does the filter (`WHERE name = … ORDER BY seq DESC LIMIT 1`). Preserves
   * the "last in seq order wins" semantics the engine relies on for `getEvent` (a re-published key
   * overwrites the prior value at a higher seq, so the highest-seq match is the current value).
   *
   * Optional: a store that omits it still works — the engine falls back to {@link listCheckpoints}
   * plus an in-JS filter that produces the identical result.
   */
  getLatestCheckpointByName?(runId: string, name: string): Promise<StepCheckpoint | undefined>;

  /**
   * All checkpoints for `runId` whose `name` starts with ANY of `prefixes`, ordered by `seq` ascending
   * (same order as {@link listCheckpoints}). A targeted read that avoids scanning every checkpoint just
   * to keep the prefix matches — the store does the filter (`WHERE name LIKE 'prefix%' …`). Used by the
   * run-tree to find a parent's child edges (`signal:child:` / `spawn:` checkpoints) without loading the
   * whole history. An empty `prefixes` array matches nothing.
   *
   * Optional: a store that omits it still works — the engine falls back to {@link listCheckpoints}
   * plus an in-JS prefix scan that produces the identical result.
   */
  listCheckpointsByNamePrefix?(runId: string, prefixes: string[]): Promise<StepCheckpoint[]>;

  /**
   * How many of the run's checkpoints with `fromSeq <= seq <= toSeq` have one of `statuses`. The join
   * barrier of a step fan (`ctx.all` over a `@Step`) asks it on a store without
   * {@link hasCheckpoints}, so it must be a count, not a load of the fan. An empty `statuses` counts
   * nothing.
   *
   * Optional: a store that omits it still works — the engine falls back to {@link listCheckpoints}
   * and counts in JS, which loads the whole run on every result of a fan.
   */
  countCheckpoints?(
    runId: string,
    fromSeq: number,
    toSeq: number,
    statuses: StepCheckpoint['status'][],
  ): Promise<number>;

  /**
   * Whether any of the run's checkpoints with `fromSeq <= seq <= toSeq` has one of `statuses`: the
   * question the join barrier of a step fan asks on each batch of results ("is any step of the fan
   * still `pending`?"). Read it from the TOP of the range down and stop at the first match: a fan's
   * steps are dispatched in seq order, so its highest seqs are the last to settle, and the answer
   * comes from the first rows read instead of a count over the whole range. An empty `statuses`
   * answers `false`.
   *
   * Optional: a store that omits it still works — the engine asks {@link countCheckpoints} instead.
   */
  hasCheckpoints?(
    runId: string,
    fromSeq: number,
    toSeq: number,
    statuses: StepCheckpoint['status'][],
  ): Promise<boolean>;

  /**
   * The run's checkpoints aggregated into {@link CheckpointStat} buckets — one per
   * `(parallelGroup, status, nameKind)` present — with `opts.group` narrowing it to one group. A
   * `GROUP BY`, not a load: it is what lets a run detail draw a 40,000-member fan from a few rows.
   * Ungrouped checkpoints come back under `group: null`. Bucket order is unspecified.
   *
   * Optional: a store that omits it still works — the run detail then loads every checkpoint and
   * summarizes it in JS (`summarizeTimeline`), which is the same answer read the expensive way. A
   * store that implements it must implement {@link queryCheckpoints} too.
   */
  checkpointStats?(runId: string, opts?: { group?: string | undefined }): Promise<CheckpointStat[]>;

  /**
   * The run's checkpoints that match `query`, in `seq` order (the order of {@link listCheckpoints}),
   * paged by `offset`/`limit`. Every filter is optional; an absent one does not narrow. An EMPTY
   * `statuses` or `namePrefixes` matches nothing; an empty `excludeGroups` excludes nothing.
   *
   * Optional, paired with {@link checkpointStats}: the run detail reads a fan's failures, its folded
   * checkpoints and one page of its members through it, instead of the run's whole history.
   */
  queryCheckpoints?(runId: string, query: CheckpointQuery): Promise<StepCheckpoint[]>;
}

/**
 * How a checkpoint's name classifies it, for {@link CheckpointStat}: an awaited child's
 * `signal:child:` checkpoint, a folded `fan:` checkpoint standing for many children, a `spawn:`
 * edge to a fire-and-forget child, or any other step.
 */
export type CheckpointNameKind = 'child' | 'folded' | 'spawn' | 'step';

/** The {@link CheckpointNameKind} of a checkpoint name — what a store's SQL `CASE` must agree with. */
export function checkpointNameKind(name: string): CheckpointNameKind {
  if (name.startsWith('signal:child:')) return 'child';
  if (name.startsWith('fan:')) return 'folded';
  if (name.startsWith('spawn:')) return 'spawn';
  return 'step';
}

/**
 * One bucket of {@link StateStore.checkpointStats}: the checkpoints of one run sharing a
 * `parallelGroup`, a `status` and a {@link CheckpointNameKind}, reduced to aggregates.
 */
export interface CheckpointStat {
  /** The bucket's `parallelGroup`, or `null` for ungrouped checkpoints. */
  group: string | null;
  status: StepCheckpoint['status'];
  nameKind: CheckpointNameKind;
  /** Rows in the bucket (at least 1). */
  count: number;
  minSeq: number;
  maxSeq: number;
  /** Smallest and largest `name`, by the database's string order. Equal when every row shares one. */
  minName: string;
  maxName: string;
  /** Earliest `enqueuedAt`, read as {@link StateStore.listCheckpoints} reads it (falling back to `startedAt`). */
  minEnqueuedAt: Date;
  minStartedAt: Date;
  maxStartedAt: Date;
  maxFinishedAt: Date;
  /** Sum of `attempts` — moves when a step is retried in place, so a change marker sees it. */
  sumAttempts: number;
}

/** What {@link StateStore.queryCheckpoints} selects. */
export interface CheckpointQuery {
  /** Only this `parallelGroup`'s checkpoints. */
  group?: string | undefined;
  /** Leave out these groups' checkpoints (ungrouped checkpoints are kept). */
  excludeGroups?: string[] | undefined;
  statuses?: StepCheckpoint['status'][] | undefined;
  /** Only names starting with one of these. */
  namePrefixes?: string[] | undefined;
  offset?: number | undefined;
  limit?: number | undefined;
}

/**
 * One `(status, origin)` cell of {@link StateStore.runFacets} — a `GROUP BY` row, not a page of runs.
 * `origin` is `null` for runs carrying none (absent or blank).
 */
export interface RunFacetRow {
  status: RunStatus;
  origin: string | null;
  count: number;
}

/** Typed, queryable per-run data — exact values for `eq`/`ne`, numbers/strings for range ops. */
export type SearchAttributes = Record<string, string | number | boolean>;

/**
 * A Standard Schema (https://standardschema.dev — zod, valibot, arktype, …) whose validated OUTPUT is
 * search-attribute-shaped: flat `string`/`number`/`boolean` values only. Declared via
 * `static workflow = { searchAttributes }` (or `register(..., { searchAttributesSchema })`), it makes
 * `ctx.upsertSearchAttributes` validate the MERGED attributes and reject a non-conforming write with a
 * `SchemaValidationError`. The `Output extends SearchAttributes` bound is enforced at the declaration
 * site — a schema whose output has a nested object/array value is a compile-time error. Its
 * `validate` must be synchronous (an async refinement could make replay nondeterministic).
 *
 * @example
 * ```ts
 * const orderAttrs = z.object({ tier: z.enum(['free', 'pro']), amount: z.number() })
 *
 * export default class CheckoutWorkflow extends BaseWorkflow {
 *   static workflow = { name: 'checkout', searchAttributes: orderAttrs }
 *   async run(ctx: WorkflowCtx<InferSearchAttributes<typeof orderAttrs>>, input: Order) {
 *     await ctx.upsertSearchAttributes({ tier: input.tier, amount: input.total })
 *   }
 * }
 * ```
 */
export type SearchAttributesSchema<A extends SearchAttributesShape = SearchAttributesShape> =
  StandardSchemaV1<unknown, A>;

/**
 * The bound a TYPED search-attributes shape must satisfy: {@link SearchAttributes} whose values may
 * also be `undefined` — so an optional key (`v.optional(v.number())`, `z.number().optional()`), which
 * infers as `key?: number | undefined`, still type-checks under `exactOptionalPropertyTypes`.
 */
export type SearchAttributesShape = Record<string, string | number | boolean | undefined>;

/** Infer the validated OUTPUT shape of a {@link SearchAttributesSchema} — feed it to
 *  `WorkflowCtx<A>`: `WorkflowCtx<InferSearchAttributes<typeof mySchema>>`. */
export type InferSearchAttributes<S extends StandardSchemaV1<unknown, SearchAttributesShape>> =
  StandardSchemaV1.InferOutput<S>;

export type AttributeOp = 'eq' | 'ne' | 'gt' | 'gte' | 'lt' | 'lte' | 'in';

/** One value a search attribute can hold, and so one operand a predicate compares against. */
export type AttributeValue = string | number | boolean;

/**
 * One predicate over a run's {@link SearchAttributes}; a {@link RunQuery} ANDs them all.
 *
 * The scalar ops carry a single `value`. `in` carries a SET of values matched as OR, and it needs to
 * exist as its own op because ORing inside ONE predicate is the only way to express "tier is pro or
 * enterprise": two `eq` predicates on the same key are ANDed like every other pair, which no run can
 * satisfy. An empty `values` matches nothing, mirroring {@link RunQuery.statuses}.
 */
export type AttributeFilter =
  | { key: string; op: Exclude<AttributeOp, 'in'>; value: AttributeValue; values?: never }
  | { key: string; op: 'in'; values: AttributeValue[]; value?: never };

/** The single-operand members of {@link AttributeFilter} — every op except the `in` set. */
export type ScalarAttributeFilter = Exclude<AttributeFilter, { op: 'in' }>;

export interface RunQuery {
  workflow?: string | undefined;
  /**
   * Match any of these workflows (`workflow IN (...)`). ORed with each other, ANDed with everything
   * else, and further narrowed by a concurrent single `workflow`. Empty array = matches nothing.
   */
  workflows?: string[] | undefined;
  /**
   * Leave out the runs of these workflows (`workflow NOT IN (...)`). The engine's read API sets it
   * to hide its internal bookkeeping rows (the lifecycle subscription registry) from run lists.
   */
  excludeWorkflows?: string[] | undefined;
  status?: RunStatus | undefined;
  /**
   * Restrict to runs in this worker-pool partition (exact match against {@link WorkflowRun.namespace}),
   * ANDed with the other predicates. Omit to span all namespaces — read surfaces (dashboard, CLI) stay
   * namespace-agnostic by default; the engine passes its own namespace here on the poll paths it scopes.
   */
  namespace?: string | undefined;
  /**
   * Match any of these statuses (a `status IN (...)` filter). ORed together, and ANDed with the other
   * predicates. Use this instead of issuing one {@link listRuns} call per status — e.g. the singleton
   * admission gate counts `running` + `suspended` in-flight runs in a single scan. If both `status` and
   * `statuses` are set, both must hold (the single `status` further narrows the set). Empty array =
   * matches nothing.
   */
  statuses?: RunStatus[] | undefined;
  /** Exact-match origin attribution (see {@link WorkflowRun.origin}). Cannot express "absent" —
   *  the console's `app` (no-origin) facet filters client-side over the page it already holds. */
  origin?: string | undefined;
  /** Only runs carrying this tag (exact match against {@link WorkflowRun.tags}). */
  tag?: string | undefined;
  /**
   * Only runs carrying ANY of these tags. A run's tags are already a set, so the useful multi-value
   * question is "in this set", not "has all of them" — an operator picking `etl` and `nightly` from a
   * facet list means the union. ANDed with a concurrent single `tag`; empty = matches nothing.
   */
  tags?: string[] | undefined;
  /**
   * Restrict to runs in ANY of these namespaces (`namespace IN (...)`), so a console can compare a
   * few tenants side by side. ANDed with a concurrent single `namespace`; empty = matches nothing.
   */
  namespaces?: string[] | undefined;
  /**
   * Typed/range predicates over {@link WorkflowRun.searchAttributes}, ANDed together (e.g. `amount`
   * >= 200 and `tier` = 'pro'). Applied in-process after the coarse filters, so pair with
   * `workflow`/`status`/`tag` to bound the scan on large stores.
   */
  attributes?: AttributeFilter[] | undefined;
  /**
   * Only runs created at or before this epoch-ms instant (`created_at <= createdBefore`). Lets a
   * caller push an age predicate into the store — e.g. the execution-timeout sweep asks for "in-
   * flight runs older than the timeout" instead of fetching every in-flight run and comparing
   * `createdAt` in process. Also the console's time-range filter.
   */
  createdBefore?: number | undefined;
  /** Only runs created at or after this epoch-ms instant (`created_at >= createdAfter`). */
  createdAfter?: number | undefined;
  /**
   * Only runs last touched at or before this epoch-ms instant (`updated_at <= updatedBefore`) —
   * what a retention sweep means by "completed 30 days ago" (a run's terminal write bumps
   * `updatedAt`; its `createdAt` may be much older on a long workflow).
   */
  updatedBefore?: number | undefined;
  /**
   * Only runs last touched at or after this epoch-ms instant (`updated_at >= updatedAfter`): what the
   * lifecycle sweep means by "settled in the last two minutes".
   */
  updatedAfter?: number | undefined;
  /**
   * Only runs whose durable wake timer is due at this instant (`wake_at IS NOT NULL AND wake_at <=
   * wakeBefore`). Lets the blocked-run recovery poll ask the store for due rows instead of listing
   * every blocked run and comparing in process.
   */
  wakeBefore?: number | undefined;
  /**
   * Only runs of these tenants ({@link WorkflowRun.tenantId}); `null` in the list matches runs with no
   * tenant. Empty array = matches nothing. Omit for every tenant.
   */
  tenantIds?: Array<string | null> | undefined;
  /** Only runs of this tenant. ANDed with {@link tenantIds}. */
  tenantId?: string | undefined;
  /**
   * 1-based page number for offset pagination, defaulting to `1`. Structurally the same paging
   * shape `@adonis-agora/filter` takes (`FilterInput.page`/`.size`, resolved to its
   * `ResolvedPagination`), so every Agora listing — this engine's, a Lucid model's — is paged the
   * same way and a console can drive them with one query-string builder.
   *
   * Declared here rather than imported from the filter package on purpose: `RunQuery` is the core
   * engine contract, implemented by stores that have no Lucid (and no filter) dependency at all,
   * and filter's barrel re-exports Lucid-typed members. The dashboard layer — the one place that
   * DOES depend on filter — asserts the two shapes still match (see
   * `test/dashboard/pagination-shape.spec.ts`).
   *
   * Meaningful only together with {@link size}: with no page size there is one unbounded page.
   * A store resolves the pair to its 0-based window with `runPageWindow`.
   */
  page?: number | undefined;
  /** Page size — how many runs one page returns. Omit for "every matching run" (no bound). */
  size?: number | undefined;
  /**
   * Keyset paging instead of {@link page}: only runs strictly past this position in the newest-first
   * order `(createdAt DESC, id DESC)` — the `createdAt`/`id` of the last run the previous page
   * returned. `page` is ignored; {@link size} bounds the page. A deep page then costs what the first
   * one does (no offset to skip). Every built-in store honours it; a store that predates it returns
   * from the top, which the console notices and ends the listing on rather than repeating rows.
   */
  after?: RunListPosition | undefined;
}

/** A position in the newest-first run listing — see {@link RunQuery.after}. */
export interface RunListPosition {
  /** The run's `createdAt`, epoch milliseconds. */
  createdAt: number;
  id: string;
}

/**
 * The predicates a value enumeration is taken over — a {@link RunQuery} minus the status axes and
 * minus paging. A console narrows by workflow/tag/tenant/attribute, and the one call back tells it
 * which values the matching runs take on ONE axis. Keeping status out of the type is what lets a
 * picker stay usable while a status chip is lit: the offered values don't collapse to the one status
 * being viewed.
 */
export type RunFacetQuery = Omit<RunQuery, 'status' | 'statuses' | 'page' | 'size' | 'after'>;

/**
 * The run predicates a bulk operation (a scoped retention policy, `engine.purgeRuns`) is confined
 * to — the identity axes of a {@link RunQuery}: which tenant (`namespace`), which kind of run
 * (`workflow`/`tags`), which business entity (`attributes`). Status, time and paging are left out on
 * purpose: each bulk operation owns its own rule for those.
 */
export type RunScope = Pick<
  RunQuery,
  'workflow' | 'workflows' | 'tag' | 'tags' | 'namespace' | 'namespaces' | 'attributes'
>;

/** True when `scope` sets at least one predicate — a bulk delete refuses an empty (match-all) scope. */
export function isNonEmptyRunScope(scope: RunScope | undefined): boolean {
  if (!scope) return false;
  return (
    scope.workflow !== undefined ||
    scope.workflows !== undefined ||
    scope.tag !== undefined ||
    scope.tags !== undefined ||
    scope.namespace !== undefined ||
    scope.namespaces !== undefined ||
    (scope.attributes !== undefined && scope.attributes.length > 0)
  );
}

/**
 * The input a dead-letter workflow is started with when a run goes `dead` (see the engine's
 * `deadLetterWorkflow` and a workflow's own `deadLetterWorkflow` / `deadLetter()` method): which run
 * died, of which workflow, with what input, and why (`max_recovery_attempts`). The handler run's id is
 * `dlq:<deadRunId>`.
 */
export interface DeadLetter<TInput = unknown> {
  deadRunId: string;
  workflow: string;
  input: TInput;
  error?: StepError | undefined;
}

/** The terminal run statuses — the only ones retention may delete. */
export type TerminalRunStatus = 'completed' | 'failed' | 'cancelled' | 'dead';
export const TERMINAL_RUN_STATUSES: readonly TerminalRunStatus[] = [
  'completed',
  'failed',
  'cancelled',
  'dead',
];

/**
 * A retention rule confined to a {@link RunScope}: terminal runs in `statuses` matching `scope` are
 * hard-deleted once their last activity is older than `maxAgeMs`, and/or once more than `maxCount`
 * newer ones exist. Sits next to the per-status `retention` ages, so e.g. chat turns can age out
 * after a day while everything else keeps 30.
 *
 * `maxCount` keeps the `maxCount` newest runs (by start time, `createdAt`) of the whole status set
 * WITHIN the scope — "keep acme's newest 100" counts acme's runs only — and deletes the older ones.
 * With both bounds the most restrictive wins: a run goes once it is past either. At least one of the
 * two must be set.
 */
export interface ScopedRetentionPolicy {
  statuses: TerminalRunStatus[];
  maxAgeMs?: number | undefined;
  maxCount?: number | undefined;
  scope: RunScope;
}

/**
 * Which axis {@link StateStore.runValueFacets} enumerates the distinct VALUES of. Every member is an
 * axis {@link RunQuery} can then filter by, which is the point: the answer to "what can I pick here"
 * has to be spendable as a predicate, or a console is offering choices that return nothing.
 *
 * `attributeKey` lists the search-attribute keys in use (the left-hand side of a predicate);
 * `attributeValue` lists the values recorded under ONE key (its right-hand side).
 */
export type RunValueAxis =
  | { field: 'workflow' | 'status' | 'namespace' | 'origin' | 'tenant' | 'tag' | 'attributeKey' }
  | { field: 'attributeValue'; key: string };

/**
 * One distinct value of a {@link RunValueAxis} and how many of the matching runs carry it — the rows
 * behind a console's value picker. `value` is `null` only where the axis itself has an absent bucket;
 * a count is never zero, since a value with no runs produces no row.
 */
export interface RunValueFacetRow {
  value: string | null;
  count: number;
}

/**
 * How much of the store {@link StateStore.runValueFacets} may read to answer.
 *
 * `limit` bounds the ROWS RETURNED (highest count first): tag and attribute-value cardinality is
 * unbounded in principle — a run tagged `singleton:<key>` mints a new tag per key — so a picker asks
 * for the top slice rather than the whole domain, and keeps free text for everything else.
 *
 * `scan` bounds the RUNS READ, for a store that cannot group an axis in the database and has to
 * count it in memory instead. Those axes report over the newest `scan` matching runs rather than
 * over all of them — a bounded, deliberately approximate answer, where the alternative is a full
 * scan on every keystroke.
 *
 * `offset` skips rows, for a picker that pages as it scrolls. Meaningful only because the ordering
 * is fixed (most runs first, ties alphabetical, engine-minted tags last), so page two continues page
 * one instead of re-shuffling it.
 *
 * `search` narrows to values CONTAINING this text, case-insensitively — what a picker's search box
 * sends. Server-side on purpose: a picker that filters an already-fetched page can only search what
 * it happened to receive, so a rare value is unfindable precisely when searching is the only way to
 * reach it.
 */
export interface RunValueFacetOptions {
  limit?: number | undefined;
  scan?: number | undefined;
  offset?: number | undefined;
  search?: string | undefined;
}

/** The transaction handle `StateStore.transaction` hands to its work callback. */
export interface StoreTransaction {
  /** The store-native transaction handle (TypeORM `EntityManager`, Prisma tx client, MikroORM `EntityManager`,
   *  Drizzle tx) — do your business DB writes on THIS so they commit atomically with the checkpoint. */
  readonly raw: unknown;
  /** Persist the step checkpoint inside this transaction. */
  saveCheckpoint(checkpoint: StepCheckpoint): Promise<void>;
}

/** Options for {@link WorkflowCtx.all}. */
export interface AllOptions {
  /** `waitAll` (default) or `failFast` — see {@link WorkflowCtx.all}. */
  mode?: 'waitAll' | 'failFast';
  /**
   * The most children running at once. Unset sends the whole fan immediately. When set, children go
   * out in waves of `floor(concurrency / 2)`, two at a time (an odd limit runs one child under it):
   * a new wave starts as soon as an earlier one settles, so one slow child does not idle the rest of
   * the window. Each settled wave costs the parent one turn. Must be a positive integer.
   *
   * Part of the fan's identity: child ids carry the wave (`<runId>.all.<firstSeq>.w<k>.<i>`), so
   * changing it for an in-flight run is a non-deterministic change like changing `inputs`. A limit
   * at or above the fan size keeps the unbounded ids.
   */
  concurrency?: number;
}

/**
 * Options for `ctx.all` over a `@Step` — one durable step per input instead of one child workflow
 * per input. The per-call step policy (`retries`, `backoff`, …) applies to every step of the fan.
 * Flow-control `queue`s and a liveness `timeoutMs` are not supported on a fan.
 */
export interface AllStepsOptions
  extends Omit<StepDispatchOpts, 'queue' | 'timeoutMs' | 'pickupTimeoutMs'> {
  /** `waitAll` (default) or `failFast` — see {@link WorkflowCtx.all}. */
  mode?: 'waitAll' | 'failFast';
  /**
   * The most steps in flight at once. Unset sends the whole fan immediately. When set, steps go out
   * in waves of `concurrency`, the next once the previous has settled; each wave costs the parent one
   * turn. Must be a positive integer.
   */
  concurrency?: number;
}

/** Options for {@link WorkflowCtx.allSettled} over child workflows: {@link AllOptions} without `mode`. */
export type AllSettledOptions = Omit<AllOptions, 'mode'>;

/** Options for {@link WorkflowCtx.allSettled} over a `@Step`: {@link AllStepsOptions} without `mode`. */
export type AllStepsSettledOptions = Omit<AllStepsOptions, 'mode'>;

/**
 * One item of a {@link WorkflowCtx.allSettled} fan, in input order. `id` is the child run id (child
 * fan) or the step id (step fan); `error` is the failure message the child or step settled with.
 */
export type Settled<T> =
  | { status: 'fulfilled'; value: T }
  | {
      status: 'rejected';
      id: string;
      error: string;
      /** The failure's `code` (e.g. a `FatalError`'s), so a parent can tell its kinds apart. */
      code?: string | undefined;
      /** The failure's structured `details`, when it carried any. */
      details?: unknown;
    };

/** One child of a fan as {@link StateStore.registerChildWaits} writes it. */
export interface ChildWait {
  waiter: SignalWaiter;
  checkpoint: StepCheckpoint;
}

/** Binds an external signal `token` to the suspended run/step position waiting for it. */
export interface SignalWaiter {
  token: string;
  runId: string;
  seq: number;
  /**
   * The parallel-fan group this waiter belongs to, carried from the awaiting command so the resolving
   * `signal:<token>` checkpoint (notably `signal:child:<id>` for an awaited child run) can be tagged
   * with it. A worker's `ctx.gather_children`/`ctx.all` fan-out stamps every `startChild` with the same
   * group; without threading it through the waiter, the child-await checkpoint comes out untagged and the
   * dashboard renders the fan as a sequential chain instead of one parallel group. Undefined for an
   * ordinary (non-fan) signal/child await.
   */
  parallelGroup?: string | undefined;
}

// ---------------------------------------------------------------------------
// Transport — how a remote task travels to a worker and the result returns
// ---------------------------------------------------------------------------

/** A unit of work dispatched to a remote worker. This is the documented wire payload. */
export interface RemoteTask {
  runId: string;
  seq: number;
  /** Handler name the worker registered, e.g. `payments.charge-card`. */
  name: string;
  stepId: string;
  /** Worker group expected to handle this task. */
  group: string;
  input: unknown;
  /** W3C traceparent so the worker can continue the distributed trace. */
  traceparent?: string | undefined;
  /**
   * Opaque context carrier (tenant / user / correlation ids) the worker re-exposes to the step
   * handler, for cross-process propagation alongside the {@link traceparent}. The engine treats it
   * as a pass-through object and never inspects its shape — the producer (e.g. `@dudousxd/nestjs-context`)
   * owns the keys. Absent when no `context` provider is configured.
   */
  context?: Record<string, unknown> | undefined;
  /**
   * Id of the transport this task was dispatched on (when the engine runs a pool — see
   * {@link NamedTransport}). A worker that consumes several transports replies via the matching one,
   * so failover is symmetric without the worker choosing a transport. Absent for a single transport.
   */
  transport?: string | undefined;
  /**
   * Admission priority carried through to the broker (the queue job `priority`) so a transport that
   * supports priority ordering lets an urgent task jump ahead of already-enqueued lower-priority
   * ones at the worker. Mirrors the per-call `priority` from `ctx.step(..., { priority })`. Higher
   * wins; absent means default/unprioritised. Transports without priority support ignore it.
   */
  priority?: number | undefined;
  /**
   * Set on a step nothing awaits with a liveness `timeoutMs` (a `ctx.all` fan step). Its automatic
   * pickup heartbeat only stamps `lastHeartbeatAt` and feeds the lease renewal, so a worker sends it
   * once the step has run for `PICKUP_BEAT_GRACE_MS` (1 s), and not at all for a step that settles
   * sooner: a wide fan does not publish one heartbeat per step to every engine. A worker that does
   * not know the field sends the beat at pickup, as for every other task.
   */
  lazyPickupBeat?: boolean | undefined;
  /**
   * Ask the worker for automatic step LIVENESS beats: while the handler runs, it sends a step-scoped
   * {@link Heartbeat} marked {@link Heartbeat.liveness} every this many ms on its own timer, whatever
   * the handler's code does. The engine sets it on a durably-suspended step (no `timeoutMs`) when the
   * lost-step recovery is on, so a long step that never calls `log.heartbeat()` still reads as alive
   * and is never re-dispatched (see `WorkflowEngineDeps.lostStepRecoveryMs`). Absent: no liveness
   * beats (a step with `timeoutMs` keeps its "max silence of the handler's own beats" meaning). A
   * worker that does not know the field ignores it and sends none, which the engine treats as "no
   * evidence".
   */
  livenessBeatMs?: number | undefined;
  attempt: number;
  /**
   * The engine instance that dispatched the task and wants its result back, when the transport
   * routes replies ({@link Transport.consumeRepliesFor}): that instance keeps the workflow body
   * parked on the step, so its result continues the body there instead of replaying it elsewhere.
   * A worker sends the result to that instance while it is alive, else to the shared results, like
   * a task without it. Absent when replies are not routed (a step fan's tasks never carry it).
   */
  replyTo?: string | undefined;
}

export interface StepResult {
  runId: string;
  seq: number;
  stepId: string;
  status: 'completed' | 'failed';
  output?: unknown;
  error?: StepError | undefined;
  /** Epoch ms when the worker began processing — lets the engine report queue-wait time. */
  startedAt?: number | undefined;
  /** Structured events the worker emitted while running the step (sub-step outcomes, logs). */
  events?: StepEvent[] | undefined;
}

export interface Heartbeat {
  runId: string;
  seq: number;
  /**
   * The in-flight step this beat keeps alive. ABSENT (or `''`) for a RUN-scoped (workflow-turn)
   * heartbeat: a worker replaying a long workflow turn beats for its `runId` so the engine pushes the
   * awaited turn's re-drive deadline forward (see `WorkflowEngineDeps.remoteAdvanceSilenceMs`). The
   * Python `durable-worker` sends `{ runId, seq: 0, group }` with no `stepId` for exactly this.
   */
  stepId?: string | undefined;
  group: string;
  /** Worker-side emission time (epoch ms). Optional on the wire: NestJS workers do not send it. */
  at?: number | undefined;
  /**
   * Opaque JSON-safe progress payload the step handler attached (`log.heartbeat({done: 12, total: 50})`).
   * The engine persists the latest one on the step's checkpoint (throttled), so ops surfaces can show
   * "alive AND advancing: 12/50" instead of inferring liveness from domain tables.
   */
  progress?: unknown;
  /**
   * `true` on an automatic LIVENESS beat (see {@link RemoteTask.livenessBeatMs}): the worker's own
   * timer, not the handler. It carries no {@link progress}, keeps the step's lease and
   * `lastHeartbeatAt` fresh, and never rearms a `timeoutMs` window (which measures the handler's own
   * beats). Absent on a pickup or `log.heartbeat()` beat, and on every beat of an older worker.
   */
  liveness?: boolean | undefined;
}

/** One step dispatch {@link Transport.inspectDispatch} looks up. */
export interface DispatchProbe {
  runId: string;
  seq: number;
  stepId: string;
  /** The step's handler name. */
  name: string;
  /** The routing token the task was sent to. */
  group: string;
  /** The attempt the step's checkpoint last dispatched. */
  attempt: number;
  /** The dispatch's key (see `dispatch-key.ts`), from which a keyed broker derives the job id. */
  key: string;
}

/** What {@link Transport.inspectDispatch} found. `detail` is a short reason for the logs. */
export interface DispatchPresence {
  state: 'held' | 'gone' | 'unknown';
  detail: string;
}

// ---------------------------------------------------------------------------
// Polyglot workflows — the workflow-task / commands protocol
//
// A workflow authored in a non-TS SDK (e.g. Python) runs coordinator-driven: the engine stays the
// sole owner of the durable state + recovery/timers and advances the run one TURN at a time by
// dispatching a {@link WorkflowTask} (the run's history) to a workflow worker, which REPLAYS the
// function locally and returns a {@link WorkflowDecision} (the commands it produced). The engine
// applies the decision (persist checkpoints, dispatch steps, schedule timers, settle the run). The
// worker never touches the store. See docs/plans/2026-06-15-polyglot-workflows-protocol.md.
// ---------------------------------------------------------------------------

/** engine → workflow worker: advance this run one turn by replaying the function against `history`. */
export interface WorkflowTask {
  /** Dedupe id for this turn (a re-delivered task must be idempotent). */
  taskId: string;
  runId: string;
  /** Registered workflow name + the version the run started on — replay must use that version. */
  workflow: string;
  workflowVersion: string;
  input: unknown;
  /** Completed durable ops so far, ordered by seq — what the worker replays its results from. */
  history: HistoryEvent[];
  /** Signals delivered to the run but not yet consumed, so `wait_signal` resolves on replay. */
  pendingSignals?: Array<{ seq: number; signal: string; payload: unknown }>;
  group: string;
  /** Id of the transport this task was dispatched on (pool failover) — see {@link NamedTransport}. */
  transport?: string;
  traceparent?: string;
  /**
   * Admission priority carried to the broker (the queue job `priority`) so an urgent child workflow
   * can jump ahead of already-enqueued lower-priority ones at the worker. Higher wins; absent means
   * default/unprioritised. Transports without priority support ignore it.
   */
  priority?: number | undefined;
  attempt: number;
}

/** One resolved durable op in a run's history — a superset of a completed {@link StepCheckpoint}. */
export interface HistoryEvent {
  seq: number;
  kind: 'step' | 'call' | 'timer' | 'signal' | 'child';
  name?: string | undefined;
  /** Resolved value: a step/call output, a child run's output, a signal payload. */
  output?: unknown;
  /** Set when the op resolved to a failure (e.g. a failed remote step the workflow may catch). */
  error?: StepError | undefined;
}

/** A decision the workflow function produced at a `seq` that was not yet in history. */
export type WorkflowCommand =
  /** `ctx.step(handlerOrName, input)` — dispatch a step (by ref or name) and await it. A worker's
   *  `ctx.gather_calls([...])` fan-out tags every dispatched call with the same `parallelGroup` so the
   *  dashboard renders the remote steps as one parallel fan (parity with the gathered `recordStep` /
   *  `startChild` tags). Undefined for a lone sequential `ctx.step`. */
  | {
      kind: 'call';
      seq: number;
      name: string;
      group: string;
      input: unknown;
      parallelGroup?: string;
    }
  /** `ctx.step(name, body)` — a LOCAL step the worker already ran this turn; the engine persists its
   *  result so replay returns it instead of re-running (durability for side-effectful work).
   *  `startedAt`/`finishedAt` (epoch ms) carry the step's real wall-clock window so the dashboard
   *  shows a true duration instead of 0ms, and `events` carry the sub-process/log trail the step
   *  emitted (so each handler's p-processes show under it). All optional for back-compat. */
  | {
      kind: 'recordStep';
      seq: number;
      name: string;
      output?: unknown;
      error?: StepError;
      startedAt?: number;
      finishedAt?: number;
      events?: StepEvent[];
    }
  /** `ctx.sleep(ms)` — a durable timer of `ms` duration. The engine computes the absolute deadline
   *  (now + ms) when it applies the command, so the worker never reads the clock (determinism). */
  | { kind: 'sleep'; seq: number; ms: number }
  /** `ctx.wait_signal(name)` — block until a signal `name` is delivered to the run. */
  | { kind: 'waitSignal'; seq: number; signal: string }
  /** `ctx.start_child(workflow, input)` — start a child run with its own lifecycle. A worker's
   *  `ctx.gather_children(...)` fan-out tags every started child with the same `parallelGroup`, which
   *  the engine threads onto the child-await signal waiter and its resolving `signal:child:<id>`
   *  checkpoint. Undefined for a lone (non-fan) child. */
  | {
      kind: 'startChild';
      seq: number;
      workflow: string;
      input: unknown;
      parallelGroup?: string;
    };

/** workflow worker → engine: the result of replaying one turn of a remote workflow. */
export interface WorkflowDecision {
  taskId: string;
  runId: string;
  /** `continue` = produced `commands` and is blocked on an await; otherwise the run settles.
   *  `cancelled` = the worker bailed at an op boundary because the run was cancelled mid-turn. */
  status: 'continue' | 'completed' | 'failed' | 'cancelled';
  /** New durable ops the replay produced this turn (status === 'continue'), ordered by seq. */
  commands: WorkflowCommand[];
  /** Final workflow output (status === 'completed'). */
  output?: unknown;
  /** Terminal error (status === 'failed'). */
  error?: StepError;
}

/**
 * workflow worker → engine: a LOCAL step's lifecycle, streamed AS IT HAPPENS (not batched into the
 * turn's final {@link WorkflowDecision}). A Python `@workflow` runs its `ctx.step`s inline over one
 * turn that can last minutes; without this the engine learns of the steps only when the turn ends,
 * so the dashboard shows nothing mid-run. The worker emits `running` when a step's body starts and
 * `completed`/`failed` when it settles; the engine checkpoints each immediately, so a step appears
 * in-flight and then resolves live. The turn's final `recordStep` command re-persists the same
 * checkpoint idempotently (replay history), so this is purely additive observability.
 */
export interface WorkflowStepEvent {
  runId: string;
  seq: number;
  name: string;
  phase: 'running' | 'completed' | 'failed';
  /** Epoch ms the step body began (all phases) and settled (`completed`/`failed`). */
  startedAt: number;
  finishedAt?: number;
  /** The replayed result / failure for the settled phases. */
  output?: unknown;
  error?: StepError;
  /** Sub-process + log trail the step emitted so far (the handler's p-processes). */
  events?: StepEvent[];
}

/**
 * Advances a workflow run one turn. The engine has one per workflow: the default {@link InProcess}
 * one runs a registered TS function with the in-process replay machinery; a remote one dispatches a
 * {@link WorkflowTask} to a worker (Python) and awaits its {@link WorkflowDecision}. Either way the
 * engine applies the returned decision — so recovery, timers, singleton and dead-letter stay engine
 * concerns, identical for in-process and remote workflows.
 */
export interface WorkflowExecutor {
  /**
   * INLINE replay: advance the turn and RETURN its decision (e.g. `LocalWorkflowTurnExecutor`
   * runs the turn body in-process). The engine awaits this under the run's lease, so it is
   * single-instance by nature. Provide this OR {@link dispatch}; when both exist the engine uses
   * `dispatch`.
   */
  advance?(
    run: WorkflowRun,
    history: HistoryEvent[],
    pendingSignals?: WorkflowTask['pendingSignals'],
  ): Promise<WorkflowDecision>;
  /**
   * DISPATCH-AND-SUSPEND (broker-backed, multi-instance safe): enqueue the turn to a worker under the
   * ENGINE-SUPPLIED, globally unique `taskId`, WITHOUT awaiting the decision. Before calling this the
   * engine has already recorded `taskId` on the run ({@link WorkflowRun.awaitingDecisionTaskId}),
   * suspended it and released its lease, so the worker's {@link WorkflowDecision} — delivered over
   * {@link Transport.onDecision} to WHICHEVER engine replica consumes it — always finds its marker and
   * a free lease. This method only enqueues; a throw fails the run.
   */
  dispatch?(
    run: WorkflowRun,
    history: HistoryEvent[],
    taskId: string,
    pendingSignals?: WorkflowTask['pendingSignals'],
  ): Promise<void>;
  /**
   * Subscribe the engine's decision handler to the transport this executor dispatches over. Called
   * once per registration with the SAME handler function, so a transport that keeps a handler set
   * (bullmq, queue, db) dedupes it across executors. Required for {@link dispatch} to make progress.
   */
  subscribeDecisions?(handler: (decision: WorkflowDecision) => Promise<void>): void;
  /**
   * Optional per-workflow liveness window (ms) for a dispatched turn: with no decision and no
   * run-scoped heartbeat for this long, the turn is re-driven (re-dispatched under a fresh `taskId`).
   * Combined with the engine's `remoteAdvanceSilenceMs` (the shorter wins). Heartbeats rearm it.
   */
  readonly decisionTimeoutMs?: number | undefined;
}

/**
 * A transport in an ordered pool, identified by `id`. The engine dispatches on the first by default
 * and fails over to the next on a dispatch error; a step can pin one via `ctx.step(…, { transport })`.
 * The chosen `id` is stamped on the {@link RemoteTask} so a worker replies through the matching one.
 */
export interface NamedTransport {
  id: string;
  transport: Transport;
}

/**
 * Transports an engine can build when a step first pins one (`ctx.step(step, input, { transport })`)
 * instead of at construction. A built one joins the pool AFTER the transports it was constructed
 * with, so it never changes the failover order of unpinned steps, and gets the treatment every pool
 * member gets: the engine's namespace, its result / heartbeat / step-event handlers, reply routing,
 * and consumer start once the engine is a worker ({@link WorkflowEngine.startConsumers}).
 */
export interface OnDemandTransports {
  /** The ids that can be built (e.g. the keys of `config.transports` not built at boot). */
  ids: readonly string[];
  /**
   * Build transport `id`. Called at most once at a time per id: concurrent first uses share the
   * same build. A rejected build is not kept: the dispatch that asked for it fails with its error,
   * and the next use builds again.
   */
  build(id: string): Promise<Transport>;
  /** How the ids are named in the error a pin to an unknown id gets (default `built on demand`). */
  describe?: string | undefined;
  /** Appended to that error: how to make the id known. */
  hint?: string | undefined;
}

/**
 * Decides where a freshly-`start`ed run executes. `start` creates the run as `pending` and hands its
 * id here instead of running the body inline — so the API/caller never blocks on workflow execution.
 * The default in-process dispatcher runs it on this instance (a microtask); a broker-backed one
 * enqueues the id for a worker pool to consume (`engine.runOne(runId)`); a no-op one leaves it
 * `pending` in the store for a worker's `runPending` poll to pick up (DB-only, caller-doesn't-execute).
 */
export interface RunDispatcher {
  dispatch(runId: string): void | Promise<void>;
}

// ---------------------------------------------------------------------------
// P4 — store-less read/control/start wire DTOs (byte-compatible with aviary)
//
// A store-less `tenant` pod owns no store; every read/control/start round-trips over the transport to
// the control plane and back. These four DTOs are the wire contract, and they cross the queue / pub-sub
// as PLAIN JSON with NO envelope (the DTO IS the payload) — byte-for-byte identical to aviary's
// `StartRunMessage`/`RunRequest`/`RunReply`/`TenantEvent` so a Python/NestJS worker interoperates
// unchanged (spec §8, Appendix A). Dates nested in an `EngineEvent`/`WorkflowRun` carried by a
// `TenantEvent`/`RunReply` cross as ISO strings (`Date.toJSON`), exactly what `JSON.stringify` produces.
// ---------------------------------------------------------------------------

/**
 * A store-less `tenant` pod → control-plane request to start a run, published on `${P}-start-run`
 * (BullMQ queue, job `startRun`). The control plane's `onStartRun` consumer turns it into a durable
 * run via the engine. `tenant` names the namespace/partition that owns the run (the responder trusts
 * a verified token over this claim — spec §9); it is separate from the wire-level key prefix so one
 * transport can serve multiple tenants. Byte-compatible with aviary's `StartRunMessage`.
 */
export interface StartRunMessage {
  /** The tenant/namespace the run belongs to (a claim; the responder derives the real one from the token). */
  tenant: string;
  /** Registered workflow name. */
  workflow: string;
  input: unknown;
  /** Caller-supplied run id (idempotency key). The proxy always mints one so it can correlate the reply. */
  runId?: string | undefined;
  /** Tags to stamp on the run (merged with the workflow's static tags). */
  tags?: string[] | undefined;
  /** Typed, queryable run data to stamp on the run (same as {@link StartOptions.searchAttributes}). */
  searchAttributes?: SearchAttributes | undefined;
  /**
   * The customer (organization, …) the run belongs to, as the pod's request saw it — not the
   * partition. Optional and ignored by peers that do not know it. The control plane keeps it only
   * when the pod's verified token grants `tenancy:<tenantId>`, `tenancy:*` or `*`; otherwise the run
   * has no tenant.
   */
  tenantId?: string | undefined;
  /** The kind of {@link tenantId}. */
  tenantKind?: string | undefined;
}

/**
 * A store-less `tenant` pod → control-plane read/control request, enqueued on `${P}-run-request`
 * (BullMQ queue, job `runRequest`). The control plane's `onRunRequest` consumer answers it — scoped to
 * `tenant` (spec §9) — and publishes a correlated {@link RunReply} on `${P}-run-reply`. Envelope is
 * byte-compatible with aviary; the {@link RunRequestKind} verb set mirrors THIS package's
 * {@link RunGateway} surface (see the note on `RunRequestKind`).
 */
export interface RunRequest {
  /** Correlation id minted by the tenant; the matching {@link RunReply} carries it back. */
  requestId: string;
  /** The requesting tenant — the responder scopes the run's namespace/ownership to this. */
  tenant: string;
  body: RunRequestKind;
}

/**
 * The discriminated verb + args of a {@link RunRequest}. Mirrors THIS package's tenant-facing
 * {@link RunGateway}: aviary's whole verb set in aviary's EXACT shapes (`getRunDetail`,
 * `getFanMembers`, `listRuns`, `runFacets`, `runValueFacets`, `workerHealth`, `cancel`, `retry`,
 * `continue`, `retryWithInput`, `redispatch`, `waitingFor`), plus this package's own
 * `getRun`/`getCheckpoints`/`getRunChildren`/`getSearchAttributes`/`signal`. The request/reply
 * ENVELOPE stays byte-compatible.
 * `start` and `subscribe` are NOT here — they ride `${P}-start-run` and `${P}-tenant-events-<tenant>`
 * respectively.
 */
export type RunRequestKind =
  | { kind: 'getRun'; runId: string }
  | { kind: 'listRuns'; query: RunQuery }
  | { kind: 'getCheckpoints'; runId: string }
  | { kind: 'getSearchAttributes'; runId: string }
  // Parent→child fan-out (the ids of the runs `runId` spawned). runId-bearing, so the responder
  // enforces the tenant-ownership check before answering (anti-IDOR). Additive to the wire: an older
  // control plane simply rejects the unknown verb, an older tenant never sends it.
  | { kind: 'getRunChildren'; runId: string }
  // The run detail in one read, optionally with wide fans summarized, and one page of a summarized
  // fan's members — aviary's `getRunDetail` / `getFanMembers` shapes. runId-bearing, so ownership is
  // checked on the run first.
  | { kind: 'getRunDetail'; runId: string; options?: RunDetailOptions }
  | { kind: 'getFanMembers'; runId: string; group: string; query: FanPageQuery }
  // Per-group worker health — the responder answers it scoped to the requester's own `@<tenant>`
  // groups (see `RunRequestResponder`), so a tenant's Workers panel shows ITS queues, never another's.
  | { kind: 'workerHealth' }
  | { kind: 'signal'; runId: string; signal: string; payload?: unknown }
  | { kind: 'cancel'; runId: string; opts?: { compensate?: boolean } }
  | { kind: 'redispatch'; runId: string }
  // Aviary's verbs, in aviary's shapes. `runFacets`/`runValueFacets` are namespace-forced like
  // `listRuns`; `waitingFor` is bulk and filtered to the requester's own runs; the rest are
  // runId-bearing and ownership-checked first. A control plane that does not answer one replies
  // `unsupported-request`, which `ProxyRunGateway` reports as such.
  | { kind: 'runFacets'; query: RunFacetQuery }
  | {
      kind: 'runValueFacets';
      axis: RunValueAxis;
      query: RunFacetQuery;
      opts?: RunValueFacetOptions | undefined;
    }
  | { kind: 'retry'; runId: string }
  | { kind: 'continue'; runId: string }
  | { kind: 'retryWithInput'; runId: string; input: unknown }
  | { kind: 'waitingFor'; runIds: string[] }
  // Publish settled runs' lifecycle events again (`engine.republishLifecycle`): one run (ownership
  // checked on the run first) or a workflow's runs (forced to the tenant's namespace). Nested under
  // `target`, whose own `kind` would collide with the verb's; `since`/`until` travel as ISO strings.
  | { kind: 'republishLifecycle'; target: RepublishLifecycleTarget }
  // Who starts whom through lifecycle events, for one workflow (`engine.workflowLifecycle`).
  | { kind: 'workflowLifecycle'; workflow: string };

/** The control plane's answer to a {@link RunRequest} (or to a start-run, correlated by the minted
 *  runId), keyed by `requestId`. Byte-compatible with aviary's `RunReply`. */
export interface RunReply {
  requestId: string;
  result: RunReplyResult;
}

/** Success carries the verb's payload (JSON-serialised); failure carries a re-throwable domain error
 *  (run not found, cross-tenant, unknown workflow). Transport/timeout failures are gateway-level, never
 *  a `RunReply`. */
export type RunReplyResult =
  | { ok: true; data: unknown }
  | { ok: false; error: { message: string; code?: string } };

/**
 * A lifecycle {@link EngineEvent} re-published to a single tenant's channel
 * (`${P}-tenant-events-<tenant>`) so a store-less tenant can live-tail ITS OWN runs. Scoped by the
 * run's namespace at publish time (spec §8). Byte-compatible with aviary's `TenantEvent`.
 */
export interface TenantEvent {
  tenant: string;
  event: EngineEvent;
}

export interface Transport {
  /** engine → worker */
  dispatch(task: RemoteTask): Promise<void>;
  /**
   * {@link dispatch} for many tasks in a few broker calls. Rejects if any task may not have been
   * dispatched (some may have been: the engine then dispatches the batch again one task at a time,
   * and a task delivered twice runs twice, as any redelivery does). The engine sends a step fan's new
   * steps through it. Optional: without it, one {@link dispatch} per task.
   */
  dispatchMany?(tasks: RemoteTask[]): Promise<void>;
  /** worker → engine: a step finished (ok or error). */
  onResult(handler: (result: StepResult) => Promise<void>): void;
  /**
   * Also consume the results workers address to engine instance `replyTo` (tasks dispatched with
   * {@link RemoteTask.replyTo}), handing them to the {@link onResult} handlers; resolves whether this
   * transport routes them. A transport that does must never lose such a result: while `replyTo` is
   * gone (crashed, scaled down, drained), its results go, or are moved, to the shared results.
   * Optional: a transport without it gets tasks without `replyTo`, and every result comes back on
   * the shared results.
   */
  consumeRepliesFor?(replyTo: string): boolean;
  /** worker → engine: liveness signal for an in-flight long step. */
  onHeartbeat(handler: (beat: Heartbeat) => Promise<void>): void;
  /**
   * Partition this transport's queues/keys by `namespace` (matching the engine's store namespace), so
   * multiple logical deployments can share one broker. Idempotent. An explicit namespace passed to the
   * transport's constructor TAKES PRECEDENCE over this. No-op when `namespace === "default"` (the
   * un-namespaced and `"default"` schemes stay byte-identical — production names never change).
   * Optional — transports that don't partition simply omit it.
   */
  useNamespace?(namespace: string): void;
  /**
   * Park consumer subscriptions (task/result/heartbeat/control loops) instead of starting them,
   * until {@link Transport.startConsumers}. Optional — only broker transports whose queues are
   * point-to-point implement it: there, ANY subscribing process competes with the worker fleet for
   * production jobs, so a process that is not a worker (an ace command, a REPL) must be able to
   * stay a pure producer. In-process transports have no cross-process queues to protect. Must be
   * called before subscriptions are made; dispatching is never deferred.
   */
  deferConsumers?(): void;
  /** Start every consumer subscription parked by {@link Transport.deferConsumers} — the explicit
   *  "this process IS a worker" declaration. Idempotent; a no-op when nothing was deferred. */
  startConsumers?(): void;
  /** Called by the provider when this transport backs a store-less `tenant` pod, before anything is
   *  registered on it. Optional — a transport whose behaviour does not depend on the topology omits it (the
   *  queue transport uses it to forward worker advertisement to the control plane when it has no key
   *  store of its own). */
  useTenantTopology?(): void;
  /** Release the transport's resources (broker workers, queues, connections) for a clean shutdown.
   *  Optional — an in-process transport has nothing to close. Called on `onApplicationShutdown`
   *  after the engine drains, so a deploy hands off instead of leaving the broker to time out. */
  close?(): Promise<void>;
  /** engine → workflow worker: dispatch a {@link WorkflowTask} (the polyglot-workflow path). Optional
   *  — only transports that carry workflow tasks (BullMQ, queue, db) implement it; the {@link RemoteWorkflowExecutor}
   *  uses it + {@link onDecision} to advance a remote workflow over the broker. */
  dispatchWorkflowTask?(task: WorkflowTask): Promise<void>;
  /** workflow worker → engine: a replayed turn's {@link WorkflowDecision}. Pair with dispatchWorkflowTask. */
  onDecision?(handler: (decision: WorkflowDecision) => Promise<void>): void;
  /** workflow worker → engine: a LOCAL step's {@link WorkflowStepEvent}, streamed mid-turn so the
   *  engine can checkpoint it live. Point-to-point (a single engine instance consumes each event and
   *  persists it once — no cross-pod duplicate writes). Optional; only broker transports carry it. */
  dispatchStepEvent?(event: WorkflowStepEvent): Promise<void>;
  /** engine ← workflow worker: consume streamed {@link WorkflowStepEvent}s. Pair with dispatchStepEvent. */
  onStepEvent?(handler: (event: WorkflowStepEvent) => Promise<void>): void;
  /** Worker-health for a group: queue backlog + live worker heartbeats. Optional — only broker
   *  transports (BullMQ, queue, db) that can introspect the task queue and the worker-heartbeat keys
   *  implement it. The engine aggregates this across its groups in {@link WorkflowEngine.workerHealth}. */
  groupHealth?(group: string): Promise<GroupHealth>;
  /** Distinct groups that currently have a live worker heartbeat — discovered from the heartbeat
   *  keyspace, so a group with workers but no engine-side registration (e.g. a local-step group)
   *  still surfaces. Pairs with {@link groupHealth}. */
  listWorkerGroups?(): Promise<string[]>;
  /**
   * The LIVE worker handshake descriptors advertised on a routing `token` — read from the
   * `${P}-worker-descriptor:<token>:*` keys a {@link WorkerDescriptor}-publishing worker runtime
   * writes (design §7.2). The control-plane consults these BEFORE dispatch to route capability-aware
   * and negotiate protocol compatibility (design §7.5): if none is capable/compatible the run parks
   * `blocked` instead of hanging. OPTIONAL and additive — a transport that can't introspect the
   * descriptor keyspace (in-process, or a pre-handshake broker) simply omits it, and the engine then
   * skips the guard and dispatches as before (legacy assume-compatible, design §7.7). MUST degrade to
   * `[]` (never throw) when the keyspace is empty or unreadable. Pairs with {@link listWorkerGroups}.
   */
  listWorkerDescriptors?(
    token: string,
    opts?: { fresh?: boolean | undefined },
  ): Promise<WorkerDescriptor[]>;
  /**
   * EVERY live worker descriptor, across all routing tokens — the fleet-wide read behind
   * {@link WorkflowEngine.workflowDirectory}. Optional, and MUST degrade to `[]` when unreadable.
   */
  readAllWorkerDescriptors?(): Promise<WorkerDescriptor[]>;
  /**
   * EVERY live worker heartbeat, across all routing tokens — the liveness floor of
   * {@link WorkflowEngine.workflowDirectory}, which is how a worker too old to publish a descriptor
   * still shows up. Optional, same as {@link readAllWorkerDescriptors}.
   */
  readAllWorkerHeartbeats?(): Promise<WorkerHeartbeat[]>;
  /**
   * Whether the broker still holds one step dispatch: the evidence the engine's lost-step recovery
   * needs before it re-dispatches a silent step (see `WorkflowEngineDeps.lostStepRecoveryMs`).
   * `held`: the job is queued, delayed or active, so the broker (or its own stalled-job handling)
   * still delivers it, and a re-dispatch would run the step twice. `gone`: the broker no longer has
   * it, or holds it only as finished (completed or failed) with no result recorded. `unknown`: it
   * cannot tell (no deterministic job id for this dispatch, or the lookup failed). MUST NOT throw:
   * resolve `unknown` instead. Optional: a transport without it never gives the evidence, and its
   * silent steps are only reported stale.
   */
  inspectDispatch?(probe: DispatchProbe): Promise<DispatchPresence>;

  // -------------------------------------------------------------------------
  // P4 — store-less read/control/start protocol (spec §6.2, §8). All OPTIONAL:
  // only broker transports that carry the hosted-control-plane protocol (BullMQ, queue, db) implement them,
  // so a caller capability-checks (`transport.dispatchRunRequest?.(…)`) before wiring the proxy/responder.
  // start-run & run-request ride QUEUES (durable, one consumer); on BullMQ run-reply & tenant-events
  // ride Redis PUB/SUB (fan-out) — the same substrate `RedisControlPlane` uses (spec §6 note) — and on
  // the `@adonisjs/queue` transport they ride per-instance inbox queues (`transports/queue-remote.ts`);
  // on the db transport they are rows addressed to one instance (`transports/db-remote.ts`).
  // -------------------------------------------------------------------------

  /** tenant → control plane: publish a {@link StartRunMessage} on `${P}-start-run` (queue, job
   *  `startRun`) requesting a new run. Pair with {@link onStartRun}. */
  dispatchStartRun?(msg: StartRunMessage): Promise<void>;
  /** control plane ← tenant: consume {@link StartRunMessage}s and start runs. Pair with
   *  {@link dispatchStartRun}. Idempotent — a second call is a no-op. */
  onStartRun?(handler: (msg: StartRunMessage) => Promise<void>): void;
  /** tenant → control plane: publish a {@link RunRequest} (read/control) on `${P}-run-request` (queue,
   *  job `runRequest`). Pair with {@link onRunRequest}. */
  dispatchRunRequest?(msg: RunRequest): Promise<void>;
  /** control plane ← tenant: consume {@link RunRequest}s. Pair with {@link dispatchRunRequest}.
   *  Idempotent — a second call is a no-op. */
  onRunRequest?(handler: (msg: RunRequest) => Promise<void>): void;
  /** control plane → tenant: publish a correlated {@link RunReply} on `${P}-run-reply` (pub/sub; every
   *  tenant subscribes and filters by `requestId` client-side). Pair with {@link onRunReply}. */
  publishRunReply?(reply: RunReply): Promise<void>;
  /** tenant ← control plane: consume {@link RunReply}s (filter by `requestId` client-side). Pair with
   *  {@link publishRunReply}. Idempotent — a second call is a no-op. */
  onRunReply?(handler: (reply: RunReply) => void): void;
  /** control plane → tenant: re-publish a lifecycle {@link TenantEvent} on the run's per-tenant channel
   *  `${P}-tenant-events-<tenant>`. Pair with {@link onTenantEvent}. */
  publishTenantEvent?(evt: TenantEvent): Promise<void>;
  /** tenant ← control plane: subscribe to THIS tenant's event channel. Returns an unsubscribe fn.
   *  Several tenants (or several callers per tenant) may subscribe independently. */
  onTenantEvent?(tenant: string, handler: (evt: TenantEvent) => void): () => void;

  // -------------------------------------------------------------------------
  // Run dispatch — where a run's turn executes. OPTIONAL: a transport with a queue shared by every
  // engine instance implements both, and the engine then sends every run it would otherwise execute
  // on itself (a start, a child, a signal or child-completion wake, a due timer) through it, so the
  // turns spread over the instances consuming it. Without them the engine executes on itself.
  // -------------------------------------------------------------------------

  /**
   * engine → engines: hand runs to the shared run queue of `opts.namespace` (the runs' pool; absent:
   * this transport's own). At-least-once: a run delivered twice is harmless (the consumer re-reads
   * the run and the run lease admits one executor). A rejection means some runs may not have been
   * enqueued; the engine leaves them for its pending-run poll.
   */
  dispatchRuns?(
    runs: readonly RunDispatch[],
    opts?: { namespace?: string | undefined },
  ): Promise<void>;
  /**
   * engine ← run queue: consume the runs dispatched to `opts.namespace` (absent: this transport's
   * own), at most `opts.concurrency` handler calls at once on this instance. Parked by
   * {@link deferConsumers} like every other point-to-point consumer. Returns a stop function: no new
   * run is taken from then on, and its promise resolves once the handler calls in flight settle. Pair
   * with {@link dispatchRuns}.
   */
  onDispatchedRun?(
    handler: (run: RunDispatch) => Promise<void>,
    opts: { concurrency: number; namespace?: string | undefined },
  ): () => Promise<void>;
}

/**
 * One run handed to a transport's run queue (see {@link Transport.dispatchRuns}). The consumer acts
 * on the run's state, whatever the `reason`: a `pending` run is run, a suspended one is leased and
 * resumed, a finished one is skipped.
 */
export interface RunDispatch {
  runId: string;
  /**
   * The run's dispatch priority (higher = more urgent; see {@link WorkflowRun.priority}). A
   * transport with a prioritised queue takes higher ones first; absent = unprioritised.
   */
  priority?: number | undefined;
  /**
   * Why the run is dispatched: `start` for a freshly created (or re-queued) `pending` run, `wake` for
   * a suspended run with something new to see (a delivered signal or child completion, a due timer,
   * a freed singleton or queue slot). Informational for the consumer; a transport may use it to
   * deduplicate starts (see {@link key}).
   */
  reason?: 'start' | 'wake' | undefined;
  /**
   * Which `pending` state of the run a `start` is for: the same for every dispatch of one pending
   * state (a re-sent start), different once the run went `pending` again (a retry, a recovery). A
   * transport that deduplicates may drop a start whose `runId` and `key` match one it still holds; it
   * must not drop one with a new key, even while the earlier one is being processed. Absent on a wake.
   */
  key?: string | undefined;
}

/** One worker's liveness record — a TTL'd heartbeat a worker refreshes while it's consuming. Its
 *  ABSENCE (the key expired) is the signal: a worker that died or stalled stops refreshing. */
/** How a worker decides its concurrency — part of {@link WorkerStatus}. */
export interface WorkerConcurrencyStatus {
  mode: 'fixed' | 'adaptive';
  limit: number;
  min?: number | undefined;
  max?: number | undefined;
}

/** One recorded concurrency adjustment (adaptive workers) — part of {@link WorkerStatus}. */
export interface WorkerAdjust {
  at: number;
  from: number;
  to: number;
  reason: 'ram_ceiling' | 'cpu_ceiling' | 'backpressure' | 'grow' | 'shrink';
}

/**
 * A live snapshot of a worker's execution state, carried on its liveness heartbeat so the console's
 * worker cards show concurrency / in-flight / resource usage — parity with the NestJS fleet's
 * heartbeat payload (the SPA's `WorkerStatusCells` renders exactly this shape).
 */
export interface WorkerStatus {
  runtime?: 'node' | 'python' | undefined;
  /**
   * `true` when this worker sends automatic step liveness beats when a task asks for them (see
   * {@link RemoteTask.livenessBeatMs}). The engine's lost-step recovery reads a silent step as lost
   * only while every live worker of its group says so: a worker without it (an older SDK, a Python
   * worker) may be running a long step without beating, and its silence proves nothing.
   */
  stepLiveness?: boolean | undefined;
  concurrency: WorkerConcurrencyStatus;
  inFlight: number;
  rssBytes?: number | undefined;
  rssLimitBytes?: number | undefined;
  rssPct?: number | undefined;
  cpuPct?: number | undefined;
  throughputPerMin?: number | undefined;
  p95Ms?: number | undefined;
  lastAdjust?: WorkerAdjust | undefined;
}

export interface WorkerHeartbeat {
  /** The worker group this instance serves (e.g. `pipeline`, `processing-workflows`). */
  group: string;
  /** Stable per-process id (host + pid), so N replicas of a group each show as a distinct worker. */
  instanceId: string;
  /** Epoch ms of the worker's most recent heartbeat. */
  lastBeatAt: number;
  /** Live execution/resource snapshot, when the worker's heartbeat carries one (see WorkerStatus). */
  status?: WorkerStatus | undefined;
}

/** Per-group worker-health snapshot: how much work is queued vs. how many workers are alive to do it.
 *  The actionable alert state is `depth > 0 && liveWorkers.length === 0` — work piling up with no
 *  consumer (exactly the failure where a worker is "alive but not consuming"). */
export interface GroupHealth {
  group: string;
  /** Outstanding jobs in the group's task queue (waiting + active + delayed + prioritized on BullMQ;
   *  pending only on the queue transport, whose adapter contract counts nothing else; pending +
   *  claimed task rows on the db transport). */
  depth: number;
  /** Workers with a non-expired heartbeat for this group. */
  liveWorkers: WorkerHeartbeat[];
  /**
   * The broker queue the group's tasks wait on, when it is shared with other groups (the BullMQ
   * transport's `taskQueues: 'grouped'`). Absent when the group has a queue of its own.
   */
  queue?: string;
  /** The shared {@link queue}'s depth across every group on it. */
  queueDepth?: number;
  /** `depth` was counted from a sample of the shared queue's jobs and may undercount. */
  depthSampled?: boolean;
  /**
   * The part of `depth` still waiting on the group's own (per-handler) queue while it is drained
   * after a switch to a shared {@link queue}. Not part of `queueDepth`.
   */
  drainingDepth?: number;
}

/**
 * The **control plane** — a broadcast pub/sub across ALL engine instances (every pod), separate
 * from the {@link Transport}'s point-to-point work queues (`dispatch`/`onResult`). It carries what
 * every instance may need regardless of who runs a given run: lifecycle events (so a dashboard-only
 * pod can live-tail a run executing on a worker pod) and cancellation (so the pod actually running a
 * run learns it was cancelled elsewhere). In-process implementations broadcast locally; a
 * cross-process one (BullMQ) fans out over its broker (Redis pub/sub). Give the engine a
 * `controlPlane` to enable cross-instance events/cancellation; omit it and the engine is local-only.
 * A transport that can broadcast may implement this too and be passed as both.
 */
/** Where a {@link ControlPlane.publishControl} message is about. */
export interface ControlPublishTarget {
  /**
   * The namespace of the run the message is about. A control plane that partitions its channel by
   * namespace (the Redis one) publishes there, so the instances serving that run's namespace hear it
   * whichever namespace the publisher is in. `''`, `'default'` and `undefined` are the default pool.
   */
  namespace?: string | undefined;
}

export interface ControlPlane {
  /**
   * Broadcast `msg`. `target` names the namespace of the run it is about, when there is one; without
   * it, the message goes where the publisher's own instances listen.
   */
  publishControl(msg: ControlMessage, target?: ControlPublishTarget): Promise<void>;
  onControl(handler: (msg: ControlMessage) => void): void;
  /**
   * Optional: hold the {@link onControl} subscription until {@link startSubscriptions} (a console or
   * REPL process publishes, but must not open a subscriber connection nothing would close).
   */
  deferSubscriptions?(): void;
  /** Optional: open the subscription {@link deferSubscriptions} held (a worker loop starting). */
  startSubscriptions?(): void;
  /**
   * Optional: adopt the engine's namespace, so a namespaced engine broadcasts on its own channel (the
   * Redis control plane folds it in like the BullMQ transport's names). Called once, before
   * {@link onControl}, and only when the engine has a namespace.
   */
  useNamespace?(namespace: string): void;
  /**
   * Optional: observe every namespace, not only the engine's own — the process mounts a console whose
   * live tail follows runs of every namespace. May be called after {@link onControl}.
   */
  observeAll?(): void;
  /**
   * Optional (federated console, as another app's entry in a console's `apps`): how that console
   * authenticates its commands to the app behind this plane ({@link ConsoleSideOptions}).
   */
  readonly console?: ConsoleSideOptions | undefined;
  /**
   * Optional (federated console): send a {@link ConsoleCommand} to the app this control plane
   * belongs to and wait for the one instance that runs it to answer. Rejects when no instance of the
   * app listens for console commands, or when none answers within `timeoutMs`. `auth` says how the
   * command is authenticated (the Redis control plane refuses to send without one); an answer that
   * does not authenticate as the app's is ignored.
   */
  sendConsoleCommand?(
    command: ConsoleCommand,
    options?: {
      timeoutMs?: number | undefined;
      auth?: ConsoleCommandAuthOptions | undefined;
      /** The app's name for the messages. */
      app?: string | undefined;
    },
  ): Promise<ConsoleCommandReply>;
  /**
   * Optional (federated console): run the {@link ConsoleCommand}s another app's console sends this
   * app. Exactly ONE instance of the app runs each command, however many listen. The handler's
   * result (or its error) is the reply. `auth` says which commands are authentic (the Redis control
   * plane answers none without one); `onError` hears the ones refused.
   */
  onConsoleCommand?(
    handler: (command: ConsoleCommand) => Promise<unknown>,
    options?: {
      auth?: ConsoleCommandAuthOptions | undefined;
      onError?: ((error: unknown) => void) | undefined;
    },
  ): void;
}

/**
 * A console action one app's durable console asks another app's engine to run (the federated
 * console): `verb` is a method of the console's read/control port, `args` its arguments. `actor` is
 * who asked, for the owning app's log line (the console says so; it is not verified).
 */
export interface ConsoleCommand {
  id: string;
  verb: string;
  args: unknown[];
  actor?: string | undefined;
  /**
   * What the console's viewer may do there (`durable:runs:write`, …): the console's `authorize`, or
   * the full console set when it does not narrow. Authenticated with the command; the owning app
   * refuses a command without them.
   */
  capabilities?: string[] | undefined;
  /**
   * Token mode: who the owning app verified the console as (its token's partition and
   * capabilities). Set by the control plane after verification, never taken from the wire.
   */
  verified?: VerifiedConsole | undefined;
}

/** The answer to a {@link ConsoleCommand}. */
export type ConsoleCommandReply =
  | { id: string; ok: true; data: unknown }
  | {
      id: string;
      ok: false;
      error: { message: string; code?: string | undefined; status?: number | undefined };
    };

/** A message on the {@link ControlPlane}. `from` is the originating engine's `instanceId`, so a
 *  broker that echoes a publish back to its own subscriber (e.g. Redis pub/sub) can be deduped by
 *  the originator. */
export type ControlMessage = { from?: string } & (
  | { kind: 'event'; event: EngineEvent }
  // Several step events of one instance in one message (see the engine's `broadcastEvents`). An
  // instance that does not know this kind ignores it: it only misses other instances' step events,
  // which no engine logic reads.
  | { kind: 'events'; events: EngineEvent[] }
  | { kind: 'cancel'; runId: string }
  // A run was just enqueued — nudge worker instances to pick it up now instead of on the next poll.
  | { kind: 'enqueued'; runId: string }
  // A schedule was paused/resumed at runtime (console/API) — every ticking instance applies it.
  // Runtime-only state: a deploy resets it to the config's `paused`; pin the config for permanence.
  | { kind: 'schedulePause'; key: string; paused: boolean }
);

// ---------------------------------------------------------------------------
// Authoring — workflows, local steps, and typed remote steps
// ---------------------------------------------------------------------------

export type BackoffStrategy = 'fixed' | 'exp';

/**
 * Options for `ctx.child` / `ctx.startChild`. A bare string passed instead is shorthand for
 * `{ childId }`, so the existing `ctx.child(ref, input, 'my-id')` form keeps working.
 */
export interface ChildCallOptions {
  /** Deterministic child run id; defaults to one derived from the parent run id + call position. */
  childId?: string | undefined;
  /**
   * Dispatch priority for a REMOTE child workflow — stamped on the child run and carried onto every
   * {@link WorkflowTask} dispatched to advance it, so an urgent child can jump ahead of enqueued
   * lower-priority ones at the worker. Higher wins; absent = unprioritised. Ignored for an in-process
   * (TS class) child, which runs in the engine and never hits a broker queue.
   */
  priority?: number | undefined;
}

/** Options for `ctx.waitForRun`. */
export interface WaitForRunOptions {
  /** Give up after this long (ms, or a duration like `'2h'`), throwing `SignalTimeoutError`. */
  timeoutMs?: number | string | undefined;
}

export interface StepOptions {
  /** Max attempts before the step (and run) fails. */
  retries?: number;
  /** How the delay between retries grows: `fixed` (constant) or `exp` (doubles each attempt). */
  backoff?: BackoffStrategy;
  /** Base delay in ms between retries. Omit (or 0) to retry with no delay. */
  backoffMs?: number;
  /** Upper bound on the (exponential) backoff delay. */
  backoffMaxMs?: number;
  /** Add random jitter (50–100% of the computed delay) to avoid thundering-herd retries. */
  jitter?: boolean;
  /**
   * Liveness window for a dispatched step (`ctx.step`): if the worker produces no result and no
   * heartbeat within this many ms, the engine presumes it dead and fails the dispatch with a
   * `RemoteStepTimeout` (retryable — it re-dispatches per `retries`). Each heartbeat resets the
   * window. Ignored for local steps. Omit to wait indefinitely.
   */
  timeoutMs?: number;
  /**
   * Liveness window (ms) for the stretch BEFORE the worker's first heartbeat — i.e. the queue wait
   * plus execution start. Defaults to `timeoutMs`. Set it LARGER than `timeoutMs` when jobs can
   * legitimately queue behind long work with no one beating for them (a single-concurrency worker
   * whose batches run ~15min: the next batch waits silently the whole time) — otherwise the
   * dispatch-anchored window false-fails a healthy-but-busy fleet. The worker emits an automatic
   * pickup beat when it claims the task, so once execution starts the (tighter) `timeoutMs` governs:
   * `pickupTimeoutMs` = "how long may it stay queued", `timeoutMs` = "max silence while running".
   * Only meaningful together with `timeoutMs`.
   */
  pickupTimeoutMs?: number;
  /**
   * Saga compensation: if this step completes but the run later **fails**, the engine runs the
   * registered `compensate` callbacks in reverse order (undo what was done). Local steps only.
   * Idempotency note: a step is already deduplicated by its deterministic `stepId` (runId:seq) —
   * remote workers can use it as the idempotency key, so there's no separate key option.
   */
  compensate?: () => Promise<void>;
  /**
   * Capabilities a live worker must advertise (in its handshake descriptor) to run this step
   * (design §7.5). The control-plane dispatches only to workers whose descriptor advertises EVERY
   * name here; if no live capable+protocol-compatible worker exists the run parks `blocked` with a
   * precise reason instead of dispatching into a queue nobody consumes. Absent/empty = "runs
   * anywhere" (the backward-compatible default — no requirement). Order-insensitive (a set).
   */
  requires?: string[] | undefined;
}

/**
 * The structural carrier a dispatched `ctx.step` call resolves to and hands the engine. `name` is
 * the routing contract: the worker registers a handler under the same name, and routing is BY that
 * name (a worker subscribes per registered handler name, not a hand-declared group). There is no
 * public factory for this anymore — `ctx.step(ref, input)` builds one internally from the
 * `@Step`-stamped name (see {@link StepRef}/`stepNameOf`) and a `ctx.step(name, input)` from the
 * literal string. `input`/`output` are OPTIONAL runtime Standard Schemas (zod, valibot, arktype, …)
 * an authoring layer MAY attach
 * (e.g. `@Step({ input, output })`) for validation at the dispatch boundary — a bare `@Step()`
 * carries neither, and the engine skips validation when they're absent. The `StepOptions` fields
 * (retries/backoff/timeoutMs …) carry the merged per-call/def dispatch policy.
 */
export interface StepDef<TInput = unknown, TOutput = unknown> extends StepOptions {
  name: string;
  /** Optional isolation partition; routing is by `name`. Suffixes the routing token as
   *  `<name>@<partition>` (via `tenantGroup`) — omit to route by the bare (sanitized) `name`. */
  partition?: string | undefined;
  input?: StandardSchemaV1<unknown, TInput> | undefined;
  output?: StandardSchemaV1<unknown, TOutput> | undefined;
}

/**
 * Options for a dispatched {@link WorkflowCtx.step} call. `retries`/`backoff`/`backoffMs`/
 * `backoffMaxMs`/`jitter`/`timeoutMs` are a PER-CALL override of the `@Step`-declared policy — the
 * effective policy `ctx.step` builds into the dispatched {@link StepDef} is
 * `{ ...stepConfigOf(ref), ...opts }`, so a call-site value wins field-by-field. The string
 * (cross-runtime) form of `ctx.step` has no stamped `@Step` to read, so it uses these fields as-is.
 */
export interface StepDispatchOpts {
  /** Subject the dispatch to a registered flow-control queue (concurrency / rate limit). */
  queue?: string;
  /** Admission priority within `queue`; higher is admitted first when a slot is contended
   *  (default 0). No effect without a `queue`. */
  priority?: number;
  /** The fairness bucket for a queue with `fairness: 'key'` (e.g. a tenant id) — the queue
   *  round-robins across distinct keys so one key can't monopolize the budget. Defaults to the run
   *  id when omitted. No effect without a `queue`. */
  fairnessKey?: string;
  /** Pin the dispatch to a named transport in the pool (else the pool's first, with failover to the
   *  rest). */
  transport?: string;
  /** Max attempts before the step (and run) fails. Overrides the `@Step`-declared value. */
  retries?: number;
  /** How the delay between retries grows: `fixed` (constant) or `exp` (doubles each attempt). */
  backoff?: BackoffStrategy;
  /** Base delay in ms between retries. Omit (or 0) to retry with no delay. */
  backoffMs?: number;
  /** Upper bound on the (exponential) backoff delay. */
  backoffMaxMs?: number;
  /** Add random jitter (50–100% of the computed delay) to avoid thundering-herd retries. */
  jitter?: boolean;
  /** Liveness window for this dispatched step (ms): presume the worker dead and re-dispatch on
   *  timeout (retryable per `retries`). Omit to wait indefinitely. Overrides the `@Step` value. */
  timeoutMs?: number;
  /** Pre-first-heartbeat liveness window (queue wait + pickup; see {@link StepOptions.pickupTimeoutMs}).
   *  Overrides the `@Step` value. Defaults to `timeoutMs`. */
  pickupTimeoutMs?: number;
  /** Capabilities a live worker must advertise to run this step (design §7.5). Overrides/augments the
   *  `@Step`-declared `requires`. If no live capable+compatible worker exists the run parks `blocked`
   *  with a precise reason rather than dispatching into a queue nobody consumes. Absent = no
   *  requirement (runs anywhere) — the backward-compatible default. */
  requires?: string[];
}

/** What a saga undo handler receives: the compensated step's original input and its result — the
 *  dispatched envelope handed to a `ctx.step(..., { compensate })` undo at unwind time. */
export interface StepUndo<TInput, TOutput> {
  input: TInput;
  output: TOutput;
}

/**
 * The {@link StepUndo} envelope for a step handler `H`, derived from its signature so the ref form of
 * `ctx.step(..., { compensate })` is compile-checked against the step it undoes:
 *
 * ```ts
 * async cancelBooking(undo: UndoOf<FlightService['book']>) { ... }
 * ```
 */
export type UndoOf<H> = H extends (input: infer I, ...rest: never[]) => infer R
  ? StepUndo<I, Awaited<R>>
  : StepUndo<unknown, unknown>;

/**
 * A durable webhook handle minted by {@link WorkflowCtx.webhook}. Hand `url` to a third party,
 * then `await wait()` — the run suspends with zero compute until the external system POSTs the
 * callback (delivered as `engine.signal(token, body)`), and resumes with the body.
 */
export interface DurableWebhook<TPayload = unknown> {
  /** Deterministic signal token (`wh:<runId>:<seq>`) the callback delivers on — stable across replay. */
  readonly token: string;
  /**
   * Public callback URL for `token`, built by the engine's `webhookUrl` option. Hand this to the
   * third party. `undefined` when no builder is configured (use {@link DurableWebhook.token} to
   * build your own).
   */
  readonly url?: string | undefined;
  /**
   * Suspend until the callback arrives, then resume with its payload. Waits indefinitely by default —
   * no compute consumed. Pass `{ timeoutMs }` to bound the wait: if the deadline passes first the call
   * throws a `SignalTimeoutError` (catch it in the workflow to branch) — same timeout semantics as
   * {@link WorkflowCtx.waitForSignal}. The deadline is computed once (on the first call) and persisted,
   * so a replay reuses the recorded deadline rather than recomputing it from the current clock.
   */
  wait(opts?: { timeoutMs?: number }): Promise<TPayload>;
}

/**
 * The context handed to a workflow function. Every interaction with the outside world goes
 * through it so the engine can checkpoint — the workflow body itself stays deterministic.
 *
 * Generic over `A`, the run's {@link SearchAttributes} shape — narrows {@link upsertSearchAttributes}
 * to a `Partial<A>` (pair it with a {@link SearchAttributesSchema}: annotate `run`'s ctx as
 * `WorkflowCtx<InferSearchAttributes<typeof mySchema>>`). Defaults to the untyped bag, so a bare
 * `WorkflowCtx` behaves exactly as before.
 */
export interface WorkflowCtx<A extends SearchAttributesShape = SearchAttributes> {
  readonly runId: string;
  /**
   * Run a durable step — always dispatched, always engine-scheduled: the ONE step primitive (no
   * local/remote placement choice). Pass the step's method **reference** (a `@Step`-decorated method
   * or a {@link import('./step-ref.js').defineStep} handle, typed by its own signature —
   * refactor-safe, autocompleted):
   *
   * ```ts
   * const r = await ctx.step(this.extraction.runExtractionPage, { page, key })
   * ```
   *
   * or its **name** for a cross-runtime handler (no JS reference to import, e.g. a Python worker):
   *
   * ```ts
   * const out = await ctx.step<ProcResult>('processing:proc', input)
   * ```
   *
   * Both forms dispatch identically — a step runs on whatever worker serves that name and the run
   * suspends (zero compute) until the result lands, then resumes with it (durable, replay-safe).
   * `opts.compensate` registers a saga undo (a `@Step` ref/name) run in reverse if the run later
   * fails or is cancelled `{ compensate: true }`; it receives this call's {@link StepUndo} envelope.
   */
  step<TInput, TOutput>(
    handler: StepRef<TInput, TOutput>,
    input: TInput,
    opts?: StepDispatchOpts & { compensate?: StepRef<StepUndo<TInput, TOutput>, unknown> | string },
  ): Promise<TOutput>;
  step<TOutput = unknown>(
    name: string,
    input: unknown,
    opts?: StepDispatchOpts & {
      compensate?: StepRef<StepUndo<unknown, TOutput>, unknown> | string;
    },
  ): Promise<TOutput>;
  /**
   * Run an **in-process** local durable step: executed once IN THE ENGINE, then its result is
   * checkpointed and replayed (never dispatched to a worker). Unlike {@link step} (always
   * dispatched), this runs the body right here — for cheap in-process work, or the deterministic
   * capture helpers. The body receives a {@link StepLogger} to record debug/error lines and
   * sub-process outcomes, checkpointed with the step. Supports `compensate` for in-process sagas.
   */
  localStep<TOutput>(
    name: string,
    fn: (log: StepLogger) => Promise<TOutput>,
    options?: StepOptions,
  ): Promise<TOutput>;
  /**
   * **Exactly-once** durable step for DB work: runs `fn` and writes the step's checkpoint in ONE
   * store transaction, so the business write and the "done" marker commit atomically — a crash can
   * never leave the write done-but-not-checkpointed (which a plain `ctx.step` would re-run). `fn`
   * receives the store-native transaction handle (`tx` — a TypeORM/MikroORM `EntityManager`, a Prisma
   * tx client, or a Drizzle tx); do your writes on it. Needs a SQL store that supports transactions
   * (the bundled SQL adapters do); throws otherwise.
   */
  transaction<TOutput>(name: string, fn: (tx: unknown) => Promise<TOutput>): Promise<TOutput>;
  /**
   * Call a durable **entity** op and await its result — the entity (`engine.registerEntity`) runs the
   * op serialized per `key` over durable state. e.g. `await ctx.callEntity('cart', userId, 'add', item)`.
   */
  callEntity<TResult = unknown>(
    name: string,
    key: string,
    op: string,
    arg?: unknown,
  ): Promise<TResult>;
  /** Send a durable entity op without awaiting a result (fire-and-forget, dispatched once). */
  signalEntity(name: string, key: string, op: string, arg?: unknown): Promise<void>;
  /**
   * Durable sleep: suspends the run for `duration` (e.g. `'30s'`, `'2h'`, `'7 days'`, or ms as a
   * number) without consuming resources, resuming automatically once the timer is due — even
   * across restarts.
   */
  sleep(duration: string | number): Promise<void>;
  /**
   * Durable sleep until an **absolute** time (a `Date` or epoch ms) — like {@link sleep} but for a
   * fixed deadline (e.g. "resume at midnight"). Resumes automatically once the time passes, across
   * restarts. The recorded wake time is fixed on the first run, so it's replay-stable.
   */
  sleepUntil(when: Date | number): Promise<void>;
  /**
   * End this run and **continue as a fresh execution** of the same workflow with `input` and a clean
   * history — for long-running / looping workflows that would otherwise accumulate unbounded
   * checkpoints (and slow replays). The next run gets id `<runId>~N`. Terminal: it always throws, so
   * code after it never runs. Carry forward whatever state the next iteration needs in `input`.
   */
  continueAsNew(input?: unknown): Promise<never>;
  /**
   * Suspend the run until an external `engine.signal(token, payload)` arrives (e.g. a webhook or
   * human approval), then resume with the payload. Waits indefinitely by default — no compute
   * consumed. Pass `{ timeoutMs }` to bound the wait: if the deadline passes first the call throws
   * a `SignalTimeoutError` (catch it in the workflow to branch).
   */
  waitForSignal<TPayload>(token: string, opts?: { timeoutMs?: number }): Promise<TPayload>;
  /**
   * Wait for a named **event** published via `engine.publishEvent(name, payload)`, then resume with
   * the payload. Unlike a signal (point-to-point by token), events are name-based pub/sub: pass an
   * optional `match` (a subset of the payload that must deep-equal) so a publish fans out only to the
   * runs it concerns — e.g. `ctx.waitForEvent('payment.settled', { match: { orderId } })`. `timeoutMs`
   * bounds the wait (throws `SignalTimeoutError`). No compute consumed while waiting.
   */
  waitForEvent<TPayload>(
    name: string,
    opts?: { match?: Record<string, unknown>; timeoutMs?: number },
  ): Promise<TPayload>;
  /**
   * Wait for ANY run (not only a child of this one) to settle, then resume with its
   * {@link WorkflowLifecycleEvent}: `status`, and `output` when it completed or `error` when it did
   * not. A run that has already settled resolves at once. `timeoutMs` (ms or a duration like `'2h'`)
   * bounds the wait and throws `SignalTimeoutError`; an unknown `runId` throws a non-retryable
   * `FatalError` (`run <id> not found`). No compute consumed while waiting.
   *
   * Pass the run's workflow class first (`ctx.waitForRun(IngestWorkflow, runId)`) to type the event
   * as `LifecycleEventOf<typeof IngestWorkflow>`.
   */
  waitForRun<C extends WorkflowClass>(
    workflow: C,
    runId: string,
    opts?: WaitForRunOptions,
  ): Promise<LifecycleEventOf<C>>;
  waitForRun<TOutput = unknown>(
    runId: string,
    opts?: WaitForRunOptions,
  ): Promise<WorkflowLifecycleEvent<unknown, TOutput>>;
  /**
   * An external task with **async completion**: run `dispatch` once (checkpointed — e.g. send to a
   * queue, kick off a non-durable worker or a foreign service like a Python process), then suspend
   * with zero compute until `engine.completeTask(runId, name, result)` (or `failTask`) reports back,
   * and resume with the result. The durable, first-class counterpart of the hand-rolled
   * "dispatch over SQS → wait for COMPLETE_PHASE → signal" pattern. `name` must be unique per run.
   */
  task<TResult>(
    name: string,
    dispatch: () => Promise<void>,
    options?: StepOptions,
  ): Promise<TResult>;
  /**
   * Run another registered workflow as a **tracked child** and await its result: starts it once and
   * suspends — zero compute — until the child reaches a terminal state, then resumes with the child's
   * output (or throws a FatalError if the child failed). `childId` defaults to a deterministic id
   * derived from this run and the call position, so it's stable across replay.
   *
   * Pass the child's **class** (`ctx.child(ShippingWorkflow, input)`) for a typed input + result; pass
   * a **string** name for a cross-runtime child (e.g. a Python workflow) where there's no class.
   */
  child<C extends WorkflowClass>(
    workflow: C,
    input: WorkflowInputOf<C>,
    options?: string | ChildCallOptions,
  ): Promise<WorkflowOutputOf<C>>;
  child<TOutput>(
    workflow: string,
    input: unknown,
    options?: string | ChildCallOptions,
  ): Promise<TOutput>;
  /**
   * Start a child workflow **fire-and-forget**: dispatches it once (checkpointed, replay-safe) and
   * returns its run id immediately — the parent keeps running instead of suspending. Use it to kick
   * off side work (an audit log, a notification) you don't need to wait on, or to fan out: collect
   * the ids, then later `await ctx.child(...)` each with the same id to join (the start is idempotent
   * by id, so the child runs exactly once). Class or string ref, like {@link child}.
   */
  startChild<C extends WorkflowClass>(
    workflow: C,
    input: WorkflowInputOf<C>,
    options?: string | ChildCallOptions,
  ): Promise<string>;
  startChild(
    workflow: string,
    input: unknown,
    options?: string | ChildCallOptions,
  ): Promise<string>;
  /**
   * Run N children of the SAME workflow **in parallel** and wait for ALL of them: dispatches one
   * child per entry in `inputs` (concurrently, each with its own durable lifecycle), suspends — zero
   * compute — until every child reaches a terminal state, then resumes with their outputs in **input
   * order**. Child ids are group-scoped and stable (`<runId>.all.<firstSeq>.<i>`), and the running
   * placeholders share a `parallelGroup` tag so the dashboard renders the fan-out as one group.
   *
   * `mode` (default `waitAll`): `waitAll` waits for all then throws an aggregate {@link GatherError}
   * if any failed; `failFast` throws as soon as a failed child is seen, and requests cancellation of
   * every sibling that hasn't completed yet (best-effort, plain cancel — no saga undo; a sibling
   * mid-step only observes it at its next checkpoint, it isn't force-killed mid-synchronous-execution,
   * so a fast sibling can still slip through and complete). Empty `inputs` returns `[]` with no side
   * effects. The wait-all / fan-out counterpart to {@link child}; parity with the Python SDK's
   * `gather_children`.
   *
   * `concurrency` caps how many children run at once (see {@link AllOptions.concurrency}).
   */
  all<C extends WorkflowClass>(
    workflow: C,
    inputs: WorkflowInputOf<C>[],
    opts?: AllOptions,
  ): Promise<WorkflowOutputOf<C>[]>;
  /**
   * Run one durable **step** per entry in `inputs` in parallel and wait for all of them — the same
   * fan as above with a `@Step` instead of a child workflow, so each item costs a step instead of a
   * whole run. The steps share a `parallelGroup` (`steps:<firstSeq>:<size>`, so the dashboard renders
   * them as one fan), the parent replays once per settled wave rather than once per result, and
   * outputs come back in input order; failures surface as a {@link GatherError}, like the child fan.
   */
  all<TInput, TOutput>(
    step: StepRef<TInput, TOutput>,
    inputs: TInput[],
    opts?: AllStepsOptions,
  ): Promise<TOutput[]>;
  all<TOutput = unknown>(
    workflow: string,
    inputs: unknown[],
    opts?: AllOptions,
  ): Promise<TOutput[]>;
  /**
   * {@link all} that never throws for a failed item: waits for every child (or step) to settle, then
   * resolves with one {@link Settled} per input, in **input order** — the durable
   * `Promise.allSettled`. Same fan as `all` in `waitAll` mode (ids, `parallelGroup`, `concurrency`
   * waves, one parent turn per settled wave); only the ending differs. Use it when one item failing
   * is an expected outcome the parent handles (record it, dead-letter it) rather than a reason to
   * fail the whole run. Cancelling the parent still propagates.
   */
  allSettled<C extends WorkflowClass>(
    workflow: C,
    inputs: WorkflowInputOf<C>[],
    opts?: AllSettledOptions,
  ): Promise<Settled<WorkflowOutputOf<C>>[]>;
  allSettled<TInput, TOutput>(
    step: StepRef<TInput, TOutput>,
    inputs: TInput[],
    opts?: AllStepsSettledOptions,
  ): Promise<Settled<TOutput>[]>;
  allSettled<TOutput = unknown>(
    workflow: string,
    inputs: unknown[],
    opts?: AllSettledOptions,
  ): Promise<Settled<TOutput>[]>;
  /**
   * Pause the run at this point until a human resumes it from the dashboard (or
   * `engine.continue(runId)`). Records a visible `pending` checkpoint so the breakpoint shows up
   * in the timeline, then suspends with zero compute — the durable equivalent of a debugger
   * breakpoint. Gate it on your own config to make breakpoints opt-in per run:
   * `if (cfg.breakAfterExtraction) await ctx.breakpoint('after-extraction')`.
   */
  breakpoint(label?: string): Promise<void>;
  /**
   * Mint a durable webhook: returns a handle with a deterministic `token` and (if the engine has a
   * `webhookUrl` builder) a public `url`. Hand the url to a third party — inside a `ctx.step` — then
   * `await handle.wait()` to suspend with zero compute until they POST the callback (the dashboard
   * turns that POST into `engine.signal(token, body)`). The first-class, replay-safe version of
   * "expose a callback URL and wait for it".
   */
  webhook<TPayload>(): DurableWebhook<TPayload>;
  /**
   * Publish a named, queryable value from inside the run — the latest value for `key` is readable
   * externally via `engine.getEvent(runId, key)` while the run is still in flight (progress, a
   * partial result, a status). Checkpointed and replay-safe (overwrites the previous value for the
   * same key). The read side has no effect on the run — the durable, suspend-model counterpart of a
   * Temporal query.
   */
  setEvent<TValue>(key: string, value: TValue): Promise<void>;
  /**
   * Expose a named **update point**: suspend until an external `engine.update(runId, name, arg)`
   * delivers `arg`, then resume with it. The update is run-scoped (`name` need only be unique within
   * the run) and gated by any validator registered via `engine.registerUpdateValidator` — a rejected
   * update never reaches here. Pass `{ timeoutMs }` to bound the wait (throws `SignalTimeoutError`).
   * The durable counterpart of a Temporal update handler.
   */
  onUpdate<TArg>(name: string, opts?: { timeoutMs?: number }): Promise<TArg>;
  /**
   * Guard an in-place workflow change without a new version. Wrap the changed code in
   * `if (await ctx.patched('my-change')) { …new… } else { …old… }`: a fresh run records a marker and
   * takes the new branch (`true`); a run already recorded under the old code keeps the old branch
   * (`false`), because its history has a real step where the marker would sit. The marker is
   * position-transparent for old runs (it doesn't shift their recorded steps), so guarding code is
   * replay-safe. Once every old run has drained, remove the guard (keep the new branch).
   */
  patched(id: string): Promise<boolean>;
  /**
   * Deterministic wall-clock (epoch ms): records the time on the first run and replays the SAME
   * value afterwards. Use this instead of `Date.now()` inside a workflow — a raw `Date.now()` returns
   * a different value on every replay, which silently corrupts a durable run.
   */
  now(): Promise<number>;
  /**
   * **Deterministic capture.** Run `fn` once, checkpoint its result, and on replay return the SAME
   * value WITHOUT re-running `fn` — the durable way to bring a non-deterministic value into a
   * workflow where you control the generator: `ctx.sideEffect(() => uuidv7())`, `() => ulid()`,
   * `() => Math.random()`, a config/env read. Prefer a {@link step} for real work with side effects
   * (a DB write, an API call): `fn` here runs only once and MUST be effectively pure (it produces a
   * value; it is not re-executed on replay), like Temporal's `sideEffect`. For a plain timestamp use
   * {@link now}. Replaces the removed `ctx.random()`/`ctx.uuid()` — pass your own generator.
   */
  sideEffect<TValue>(fn: () => TValue | Promise<TValue>): Promise<TValue>;
  /**
   * Merge `attrs` into THIS run's {@link WorkflowRun.searchAttributes} — the indexed metadata the
   * dashboard and {@link RunQuery} filter on. Shallow merge: keys you don't pass are kept. Durable +
   * exactly-once — recorded at this position on the first run and SKIPPED on replay, so it does one
   * write, not one per turn. Use this instead of injecting the {@link StateStore} to mutate the run
   * you're executing (`store.updateRun(ctx.runId, …)` becomes `ctx.upsertSearchAttributes(…)`).
   * With a declared {@link SearchAttributesSchema}, the merged result is validated first and a
   * non-conforming write throws a `SchemaValidationError` (nothing is written or recorded).
   */
  upsertSearchAttributes(attrs: Partial<A>): Promise<void>;
}

/**
 * {@link WorkflowCtx} with ONE signature per method: the string-addressed forms of the five overloaded
 * methods (`step`, `child`, `startChild`, `all`, `allSettled`), everything else unchanged.
 *
 * For code that drives the ctx DYNAMICALLY — an interpreter that runs a user-defined graph and only
 * ever knows workflow/step names as strings — and for test fakes. An overloaded method is awkward to
 * satisfy structurally (a fake must implement every overload, and a hand-written narrow interface has
 * to guess which overload TS will match), so depend on this instead — or on a `Pick` of it:
 *
 * ```ts
 * type InterpreterCtx = Pick<DynamicWorkflowCtx, 'runId' | 'localStep' | 'child' | 'all' | 'sleep'>;
 * new Interpreter(ctx); // a WorkflowCtx IS a DynamicWorkflowCtx — no `as unknown as` cast
 * ```
 *
 * Every `WorkflowCtx` is assignable to it (guarded by `test/types/dynamic-workflow-ctx.ts`).
 */
export interface DynamicWorkflowCtx<A extends SearchAttributesShape = SearchAttributes>
  extends Omit<WorkflowCtx<A>, 'step' | 'child' | 'startChild' | 'all' | 'allSettled'> {
  /** {@link WorkflowCtx.step} by step name. */
  step<TOutput = unknown>(
    name: string,
    input: unknown,
    opts?: StepDispatchOpts & { compensate?: string },
  ): Promise<TOutput>;
  /** {@link WorkflowCtx.child} by workflow name. */
  child<TOutput = unknown>(
    workflow: string,
    input: unknown,
    options?: string | ChildCallOptions,
  ): Promise<TOutput>;
  /** {@link WorkflowCtx.startChild} by workflow name. */
  startChild(
    workflow: string,
    input: unknown,
    options?: string | ChildCallOptions,
  ): Promise<string>;
  /** {@link WorkflowCtx.all} by workflow name. */
  all<TOutput = unknown>(
    workflow: string,
    inputs: unknown[],
    opts?: AllOptions,
  ): Promise<TOutput[]>;
  /** {@link WorkflowCtx.allSettled} by workflow name. */
  allSettled<TOutput = unknown>(
    workflow: string,
    inputs: unknown[],
    opts?: AllSettledOptions,
  ): Promise<Settled<TOutput>[]>;
}

/** Result of executing or resuming a workflow run. */
export interface RunResult {
  runId: string;
  status: RunStatus;
  output?: unknown;
  error?: StepError | undefined;
}

/**
 * Validates an incoming `engine.update` before it is delivered to the run. Throw (or return a
 * non-empty string) to reject — the run is left untouched. Return nothing/void to accept. May be
 * async (e.g. a business-rule check against a DB).
 */
// A validator may return nothing (accept) or a reason string (reject); `void` is the intended
// "returned nothing" case, sync or async.
export type UpdateValidator<TArg = unknown> =
  // biome-ignore lint/suspicious/noConfusingVoidType: `void` here means "returned nothing" (accept).
  (arg: TArg) => void | string | Promise<void | string>;

/** Outcome of `engine.update`: rejected by the validator, or accepted and delivered. */
export type UpdateResult =
  | { accepted: false; reason: string }
  | { accepted: true; run: RunResult | null };

export type EngineEventType =
  | 'run.started'
  | 'run.completed'
  | 'run.failed'
  | 'run.suspended'
  | 'step.started'
  | 'step.completed'
  | 'step.failed'
  // A single step event (log line / sub-process outcome) emitted WHILE a step is still running, so
  // observers tail a long step's progress live instead of waiting for `step.completed` to deliver
  // the whole `events` array at once. Carries `event`; never persisted (live-tail only).
  | 'step.progress'
  // The run parked `blocked`: no live worker advertised a capability it required (design §7.5/§7.6).
  // Carries `error` (the human reason) + `diagnostics` (the missing-capability delta + descriptors).
  | 'capability.unavailable'
  // The run parked `blocked`: a capable worker existed but every live one is protocol-incompatible
  // (no common major, design §7.4/§7.6). Carries `error` + `diagnostics` (the protocol-range delta).
  | 'protocol.incompatible'
  // A failed run handed its failure to an onError handler (`name` is the handler workflow, `error`
  // the failure). The run now waits on the handler and settles with its outcome.
  | 'run.routed'
  // A failed run had onError routes that could not be applied — its live workers announce different
  // ones (`reason` says so) — so it failed instead of being handed off.
  | 'run.unrouted'
  // A settled run started a subscriber of its lifecycle event (`run.completed:<workflow>` /
  // `run.failed:<workflow>`). `runId` is the settled run, `name` the subscriber workflow and
  // `triggeredRunId` the run it started (absent when the subscriber debounces/batches its events).
  | 'run.triggered'
  // A settled run's lifecycle event could not start a subscriber: its `where` threw, or starting it
  // failed (e.g. its input was rejected). `runId` is the settled run, `name` the subscriber workflow
  // and `error` the cause. The event is not retried.
  | 'run.trigger_failed'
  // A singleton run took a slot after waiting in its key's queue (a holder confirming its own slot
  // emits nothing). `name` is the singleton key and `queueMs` how long the run waited since it was
  // created.
  | 'singleton.admitted';

/**
 * A lifecycle event emitted by the engine. The observability surfaces (dashboard, OTel, the
 * Telescope integration) all subscribe to these rather than reaching into the store.
 */
export interface EngineEvent {
  type: EngineEventType;
  runId: string;
  workflow?: string | undefined;
  /** The worker-pool partition the run belongs to (stamped on `run.*` lifecycle events), so an
   *  operator control plane can attribute each event to its tenant/pool. The engine leaves it off
   *  step events; a control plane's diagnostics bridge fills it in on every event of a tenant's run
   *  it forwards (with `app`, see `attachDurableDiagnostics`). */
  namespace?: string | undefined;
  seq?: number | undefined;
  name?: string | undefined;
  kind?: StepKind | undefined;
  output?: unknown;
  error?: StepError | undefined;
  /** Wall-clock duration of the unit that just finished (step or run), when known. */
  durationMs?: number | undefined;
  /** For a remote step: how long it waited in the queue before a worker picked it up. On a
   *  `singleton.admitted`: how long the run waited for its slot. */
  queueMs?: number | undefined;
  /** The live step event carried by a `step.progress` (the single log line / sub-process outcome a
   *  running step just emitted). Absent on lifecycle events. */
  event?: StepEvent | undefined;
  /** The structured routing delta carried by a `capability.unavailable`/`protocol.incompatible`
   *  diagnostics event (design §7.6): required capabilities, the live descriptors considered and the
   *  control-plane descriptor negotiated against — enough to render WHY the run parked. Absent on all
   *  other event types. */
  diagnostics?: DispatchDiagnostics | undefined;
  /**
   * On a `step.started`: this dispatch is a lost-dispatch RE-DRIVE, not a first attempt — the step's
   * lease lapsed with no result and no heartbeat (the worker holding it is presumed gone), so the
   * engine re-enqueued it (see `WorkflowEngineDeps.remoteRedispatchMs`). Absent on a normal dispatch
   * and on a failure retry, so a dashboard/alert can tell "re-driven after a lost worker" apart from
   * "retried after a failure". The step's persisted event trail carries the same fact durably
   * (`step.redispatched`).
   */
  redispatched?: boolean | undefined;
  /** Why a `run.unrouted` run's onError routes were not applied. */
  reason?: string | undefined;
  /** The run a `run.triggered` event started. */
  triggeredRunId?: string | undefined;
  /**
   * On the `run.started` of a run a lifecycle event started: the W3C traceparent of the source run's
   * span, when it is known (see `WorkflowEngine.setRunTraceparent`). A tracer links the run's span
   * to it.
   */
  sourceTraceparent?: string | undefined;
  at: Date;
}

export type EngineListener = (event: EngineEvent) => void;

/** What a {@link StepInterceptor} is told about the local step it is wrapping. */
export interface StepInvocation {
  readonly runId: string;
  readonly workflow: string;
  /** The step name passed to `ctx.localStep(name, ...)` (also `'now'`/`'sideEffect'` internals). */
  readonly stepName: string;
  /** The step's logical position within the run. */
  readonly seq: number;
  /** 1-based attempt number — increments across `ctx.step` retries. */
  readonly attempt: number;
}

/**
 * Wraps the **real execution** of a local `ctx.step` (Template/Nest-style onion middleware). Call
 * `next()` to run the step body (or the next interceptor) and return — or transform — its result;
 * throw to fail the step. First-registered runs outermost. Interceptors fire only when a step
 * actually executes, NOT on replay (a replayed step returns its recorded output without running),
 * so they see true execution timing. Register with `engine.use`.
 */
export type StepInterceptor = (
  invocation: StepInvocation,
  next: () => Promise<unknown>,
) => Promise<unknown>;

/**
 * A persisted schedule as the STORE sees it: a handful of queryable columns plus two JSON documents
 * the store keeps verbatim (`spec`, `state`) and never interprets. The engine's schedule client owns
 * their meaning (cron/interval math, overlap, catch-up) — so a store only persists rows and answers
 * "which unpaused schedules are due by T".
 */
export interface ScheduleRecord {
  /** Caller-chosen, stable id (e.g. `digest:user-42`) — also part of every run id it starts. */
  id: string;
  /** Partition: the namespace its runs are stamped with, and which schedulers fire it. */
  namespace: string;
  /** Registered workflow name the schedule starts. */
  workflow: string;
  /** A paused schedule is never due. */
  paused: boolean;
  /** Epoch ms at which it is next due (jitter included), or null when it will never fire again. */
  nextFireAt: number | null;
  /** Labels to list/filter schedules by (also stamped onto the runs it starts). */
  tags?: string[] | undefined;
  /** The schedule's definition — opaque to the store. */
  spec: Record<string, unknown>;
  /** The schedule's bookkeeping (last fire, last run id, last error…) — opaque to the store. */
  state: Record<string, unknown>;
  /** The tenant it was created under; every run it fires carries it. */
  tenantId?: string | undefined;
  tenantKind?: string | undefined;
  createdAt: Date;
  updatedAt: Date;
}

/** Filter for {@link StateStore.listSchedules}. Every predicate is ANDed; absent = unrestricted. */
export interface ScheduleQuery {
  namespace?: string | undefined;
  workflow?: string | undefined;
  /** Only schedules carrying this tag. */
  tag?: string | undefined;
  paused?: boolean | undefined;
  /** Only DUE schedules: unpaused, `nextFireAt <= dueBy`. */
  dueBy?: number | undefined;
  limit?: number | undefined;
  offset?: number | undefined;
}
