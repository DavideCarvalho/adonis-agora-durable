import { runInStepLogger } from './ambient-step.js';
import { backoffDelay } from './backoff.js';
import { instantCheckpoint } from './checkpoints.js';
import { markChildDelivered } from './child-delivery.js';
import { type Completion, completionError, unwrapCompletion } from './completion.js';
import { parseDuration } from './duration.js';
import {
  ContinueAsNew,
  FatalError,
  GatherError,
  type GatherItemFailure,
  NestedWorkflowCallError,
  NonDeterminismError,
  SignalTimeoutError,
  WorkflowSuspended,
} from './errors.js';
import { EVENT_BUFFER_SCAN_LIMIT, eventMatches, eventToken } from './events.js';
import {
  allChildId,
  allFoldedName,
  allGroup,
  allWait,
  allWaves,
  FOLDED_PREFIX,
  type FoldedChildren,
  fanJoin,
} from './fan-join.js';
import {
  type AllOptions,
  type AllSettledOptions,
  type AllStepsOptions,
  type AllStepsSettledOptions,
  type ChildCallOptions,
  type ChildWait,
  type DurableWebhook,
  type SearchAttributes,
  type Settled,
  type StateStore,
  type StepCheckpoint,
  type StepDef,
  type StepDispatchOpts,
  type StepError,
  type StepEvent,
  type StepInvocation,
  type StepKind,
  type StepLogger,
  type StepOptions,
  type StepUndo,
  TERMINAL_RUN_STATUSES,
  type WaitForRunOptions,
  type WorkflowCtx,
  type WorkflowRun,
} from './interfaces.js';
import {
  lastRunOfChain,
  lifecycleEventOf,
  lifecycleKindOf,
  runWaitToken,
  type WorkflowLifecycleEvent,
} from './lifecycle-events.js';
import { codeAndDetails } from './on-error.js';
import { breakpointToken } from './protocol.js';
import { getRunsByIds } from './run-waiting.js';
import { createStepLogger } from './step-logger.js';
import { type StepConfig, type StepRef, stepConfigOf, stepNameOf } from './step-name-symbol.js';
import type { StickyContinuation } from './sticky-continuation.js';
import { currentStepScope, runInStepScope } from './workflow-als.js';
import { type WorkflowClass, type WorkflowRef, workflowName } from './workflow-ref.js';

/**
 * Merge a `@Step`-declared {@link StepConfig} with a per-call {@link StepDispatchOpts} override into
 * the dispatch-relevant `StepOptions` subset of a {@link StepDef} (`retries`/`backoff`/`backoffMs`/
 * `backoffMaxMs`/`jitter`/`timeoutMs`), `opts` winning field-by-field. Omits every field neither side
 * set — required under `exactOptionalPropertyTypes` (an explicit `undefined` value is a type error).
 */
function resolveStepPolicy(
  config: StepConfig | undefined,
  opts: StepDispatchOpts | undefined,
): StepOptions {
  const policy: StepOptions = {};
  const retries = opts?.retries ?? config?.retries;
  if (retries !== undefined) policy.retries = retries;
  const backoff = opts?.backoff ?? config?.backoff;
  if (backoff !== undefined) policy.backoff = backoff;
  const backoffMs = opts?.backoffMs ?? config?.backoffMs;
  if (backoffMs !== undefined) policy.backoffMs = backoffMs;
  const backoffMaxMs = opts?.backoffMaxMs ?? config?.backoffMaxMs;
  if (backoffMaxMs !== undefined) policy.backoffMaxMs = backoffMaxMs;
  const jitter = opts?.jitter ?? config?.jitter;
  if (jitter !== undefined) policy.jitter = jitter;
  const timeoutMs = opts?.timeoutMs ?? config?.timeoutMs;
  if (timeoutMs !== undefined) policy.timeoutMs = timeoutMs;
  const pickupTimeoutMs = opts?.pickupTimeoutMs ?? config?.pickupTimeoutMs;
  if (pickupTimeoutMs !== undefined) policy.pickupTimeoutMs = pickupTimeoutMs;
  const requires = opts?.requires ?? config?.requires;
  if (requires !== undefined) policy.requires = requires;
  return policy;
}

/** How many children of a fan are registered per store round trip. */
const FAN_CHUNK = 500;

const isTerminalStatus = (status: WorkflowRun['status']): boolean =>
  (TERMINAL_RUN_STATUSES as readonly string[]).includes(status);
/** The smallest fan whose settled waves are folded; a smaller one keeps per-child detail for the dashboard. */
const FOLD_MIN_FAN = 100;

/** Normalize the `ctx.child`/`ctx.startChild` 3rd arg: a bare string is shorthand for `{ childId }`. */
function normalizeChildOptions(options?: string | ChildCallOptions): ChildCallOptions {
  return typeof options === 'string' ? { childId: options } : (options ?? {});
}

/**
 * A saga undo registered by a completed step, kept with its step name for visibility on failure.
 * Two shapes, pushed onto the SAME `compensations` stack so the engine unwinds them together in one
 * strict reverse-completion order, regardless of which kind each one is:
 * - `fn`: a LOCAL undo (`ctx.localStep`'s `compensate` closure) — run in-process at unwind time.
 * - `dispatch`: a DISPATCHED undo (`ctx.step`'s `compensate` ref/string) — an ordinary step def the
 *   engine dispatches to a worker at unwind time, called with the {@link StepUndo} envelope (`args`).
 */
export type Compensation =
  | { name: string; fn: () => Promise<void> }
  | {
      name: string;
      dispatch: {
        def: StepDef<StepUndo<unknown, unknown>, unknown>;
        args: StepUndo<unknown, unknown>;
      };
    };

/** A finished local step the host should checkpoint and announce (completed or failed). */
export interface StepRecord {
  runId: string;
  seq: number;
  name: string;
  kind: StepKind;
  input?: unknown;
  events?: StepEvent[] | undefined;
  attempts: number;
  enqueuedAt: Date;
  startedAt: Date;
  workerGroup?: string | undefined;
}

/**
 * The narrow surface {@link createWorkflowCtx} needs from the engine — the seam between the
 * authoring API (this module) and the orchestrator (the engine owns lifecycle: emitting events,
 * suspending/resuming runs, dispatching remote steps).
 */
export interface CtxHost {
  readonly store: StateStore;
  /**
   * Per-execution checkpoint snapshot, loaded ONCE at execution start (the completed prefix this
   * replay walks). Lets each primitive read the prefix from memory instead of a per-call DB SELECT
   * (the O(N²) replay-reads fix). A seq ABSENT from the map is NOT cached — the primitive falls back
   * to the live store, so the checkpoint this resume is waking on (signal/timer/child, written after
   * the snapshot) is always read fresh. New checkpoints written during this execution are inserted
   * into the map so any later same-execution read sees them. Undefined ⇒ always hit the store.
   */
  readonly replay?: Map<number, StepCheckpoint> | undefined;
  /**
   * `true` when {@link replay} holds EVERY checkpoint the run had when this execution took its lease
   * (the engine's turn snapshot, plus what the execution wrote since). Then a `localStep` position
   * absent from it has no checkpoint: only the run's own execution writes a local step's position
   * (a signal, a child or a step result lands at the position of the primitive waiting for it), and
   * the lease keeps any other execution out. A fresh local step then skips its store read.
   */
  readonly replayComplete?: boolean | undefined;
  /**
   * The run's history frontier (see {@link HistoryFrontier}): no checkpoint can exist past it, so a
   * primitive at a position past it reads nothing from the store. Undefined ⇒ every position absent
   * from {@link replay} is read from the store.
   */
  readonly frontier?: HistoryFrontier | undefined;
  /**
   * The sticky continuation this ctx's body runs in, if any (see `sticky-continuation.ts`): every
   * primitive reports to it when it starts and settles, and a primitive started while the body is
   * detached (between turns) is refused before it does anything.
   */
  readonly sticky?: StickyContinuation | undefined;
  clock(): number;
  /** Aborted when this process starts shutting down; becomes each local step's `log.signal`. */
  readonly stepSignal?: AbortSignal | undefined;
  /** A buffered event older than this (ms) is expired: skipped and removed instead of consumed. */
  eventBufferTtlMs?: number | undefined;
  webhookUrl?: ((token: string) => string) | undefined;
  /** Mark a local step's body as started — emits `step.started` and (optionally) a `running` checkpoint. */
  startStep(step: StepRecord): Promise<void>;
  completeStep(step: StepRecord & { output: unknown }): Promise<void>;
  failStep(step: StepRecord & { error: StepError }): Promise<void>;
  callRemote<TInput, TOutput>(
    runId: string,
    seq: number,
    step: StepDef<TInput, TOutput>,
    input: TInput,
    queue?: string,
    transport?: string,
    admission?: { priority?: number | undefined; fairnessKey?: string | undefined },
  ): Promise<TOutput>;
  /** One durable step per input at the reserved `positions`, joined once (`ctx.all` over a step). */
  callRemoteAll<TInput, TOutput>(
    runId: string,
    positions: number[],
    step: StepDef<TInput, TOutput>,
    inputs: TInput[],
    opts: {
      mode: 'waitAll' | 'failFast';
      concurrency?: number | undefined;
      transport?: string | undefined;
      admission?: { priority?: number | undefined; fairnessKey?: string | undefined };
      /** `ctx.allSettled`: resolve with a `Settled` per step instead of throwing a `GatherError`. */
      settle?: boolean | undefined;
    },
  ): Promise<TOutput[] | Settled<TOutput>[]>;
  /** Start a child run once, deferred so it can't reentrantly resume a still-running parent. */
  startChild(workflow: string, input: unknown, id: string, priority?: number): void;
  /**
   * Best-effort cancel of a child run — deferred for the SAME reason as `startChild` (so ctx code
   * can't reentrantly mutate engine state while the parent's own step is still executing
   * synchronously). Plain cancel, no saga undo; used by `ctx.all`'s `failFast` mode to stop the
   * surviving siblings once one has failed. Cancelling an already-terminal/cancelled run is a no-op
   * (`engine.cancel`'s own idempotency guard), so a replay that re-issues the same calls is safe.
   * Optional: hosts that never construct a `ctx.all` failFast call (e.g. test fakes) can omit it.
   */
  cancelChild?(childId: string): void;
  /** Shallow-merge `attrs` into the run's `searchAttributes` (see {@link WorkflowCtx.upsertSearchAttributes}). */
  upsertSearchAttributes(runId: string, attrs: SearchAttributes): Promise<void>;
  /** Deliver an op to a durable entity (deferred), optionally with a `reply` token for the result. */
  signalEntity?(name: string, key: string, op: string, arg: unknown, reply?: string): void;
  /**
   * Durably buffer an entity op sent from a workflow, tagged with the caller's stable `id` so the
   * entity skips a re-sent copy. Resolves once stored (the caller checkpoints after it); `false` when
   * the host can't (the ctx then falls back to {@link signalEntity}).
   */
  enqueueEntityOp?(
    name: string,
    key: string,
    op: string,
    arg: unknown,
    id: string,
    reply?: string,
  ): Promise<boolean>;
  /** Start / wake the entity so it reads what {@link enqueueEntityOp} buffered (deferred, tracked). */
  kickEntity?(name: string, key: string): void;
  /** Run a local step body through the registered step interceptors (identity if none). */
  interceptStep?<T>(invocation: StepInvocation, body: () => Promise<T>): Promise<T>;
}

/**
 * The highest position of a run anything can have been written at: every checkpoint and every signal
 * waiter is written at a position a primitive of the run claimed, and something another process
 * writes for a run (a signal, a child's completion, a step result) lands at a position a primitive is
 * waiting on (a signal's or child's wait, a timer). Those all sit at or below the frontier, so a
 * position past it has no checkpoint, and reading it costs nothing. A read past the frontier raises
 * it to that position, so a later read at or below it still goes to the store. Valid only for the
 * turn that holds the run's lease and whose snapshot was taken under that lease: it is built by the
 * engine from {@link StateStore.beginTurn}'s `frontier`.
 */
export class HistoryFrontier {
  constructor(public seq: number) {}
  /** Whether `seq` is past the frontier (no checkpoint can exist there); raises the frontier to it. */
  claim(seq: number): boolean {
    if (seq <= this.seq) return false;
    this.seq = seq;
    return true;
  }
}

/** The per-run logical position counter. `rewind()` gives a position back (see `ctx.patched`). */
class Position {
  private seq = -1;
  next(): number {
    this.seq += 1;
    return this.seq;
  }
  rewind(): void {
    this.seq -= 1;
  }
  /** The position the NEXT primitive would claim, without claiming it. */
  peek(): number {
    return this.seq + 1;
  }
}

/**
 * {@link WorkflowCtx} plus the in-process `localStep` primitive. `localStep` is public on
 * `WorkflowCtx` too, so this is just a documentary alias for the library's own built-in workflows
 * (the durable-entity runner) that lean on the in-process step directly.
 */
export type InternalWorkflowCtx = WorkflowCtx;

/**
 * Build the {@link WorkflowCtx} handed to a workflow body. Every primitive is a closure over the
 * position counter (the per-run logical position) and the saga `compensations` stack, so `task`/
 * `child` compose `localStep`/`waitForSignal` directly. All durability goes through {@link CtxHost},
 * so the workflow body stays deterministic.
 */
export function createWorkflowCtx(
  host: CtxHost,
  runId: string,
  compensations: Compensation[],
  workflow = '',
): InternalWorkflowCtx {
  const { store, replay, frontier } = host;
  const pos = new Position();
  // This ctx's identity in the ambient step scope (see `runInStepScope`): lets a primitive tell "I am
  // being called from inside one of MY step bodies" apart from another run's body executing inline.
  const scopeOwner = {};

  // Read the checkpoint at `seq`: from the per-execution snapshot when present (no DB round-trip),
  // otherwise from the live store. Absence in the snapshot means "written after the snapshot" (the
  // signal/timer/child this resume wakes on, or nothing yet) — those MUST hit the store. Identical
  // behaviour to a raw `store.getCheckpoint`, just memoized for the completed prefix.
  const readCheckpoint = (seq: number): Promise<StepCheckpoint | null> | StepCheckpoint | null => {
    const hit = replay?.get(seq);
    if (hit !== undefined) return hit;
    if (frontier?.claim(seq)) return null;
    return store.getCheckpoint(runId, seq);
  };

  // Persist a checkpoint AND reflect it in the snapshot, so a later same-execution read of this seq
  // (e.g. a re-read within the same call) sees it instead of falling back to the store.
  const writeCheckpoint = async (cp: StepCheckpoint): Promise<void> => {
    await store.saveCheckpoint(cp);
    replay?.set(cp.seq, cp);
  };

  // The in-process local-step runner: checkpointed, replayed, retried. Public as `ctx.localStep`; also
  // backs the library's own primitives that need a checkpointed in-process body — `ctx.task`'s
  // dispatch step and the deterministic capture helpers `ctx.now`/`ctx.sideEffect`. Distinct from the
  // always-dispatched `ctx.step` below.
  const localStep = async <T>(
    name: string,
    fn: (log: StepLogger) => Promise<T>,
    options?: StepOptions,
  ): Promise<T> => {
    const current = pos.next();
    // A complete snapshot answers for a local step's position, present or not (see `replayComplete`).
    let existing: StepCheckpoint | null;
    if (host.replayComplete) {
      existing = replay?.get(current) ?? null;
      // The position is this step's: past the frontier, raise it (see HistoryFrontier).
      if (existing === null) frontier?.claim(current);
    } else {
      existing = await readCheckpoint(current);
    }
    if (existing && existing.name !== name) {
      throw new NonDeterminismError(runId, current, name, existing.name);
    }
    if (existing && existing.status === 'completed') {
      // Register the compensation on replay too, so a saga undoes ALL completed steps — even
      // those done in an earlier (since-suspended) pass — not just the ones run this pass.
      if (options?.compensate) compensations.push({ name, fn: options.compensate });
      return existing.output as T;
    }
    const maxAttempts = Math.max(1, options?.retries ?? 1);
    const startedAt = new Date();
    // Announce the body has begun (and, when enabled, checkpoint it `running`) so the step is
    // visible in flight — not only once it settles. Skipped on replay: a completed step returns
    // above before reaching here, so this fires once, when the body actually first runs.
    await host.startStep({
      runId,
      seq: current,
      name,
      kind: 'local',
      attempts: 1,
      enqueuedAt: startedAt,
      startedAt,
    });
    for (let attempt = 1; ; attempt += 1) {
      // Events are scoped per attempt — a retry starts a clean log, so the checkpoint reflects
      // only the attempt that actually completed (or the final failing one).
      const events: StepEvent[] = [];
      try {
        const invocation: StepInvocation = {
          runId,
          workflow,
          stepName: name,
          seq: current,
          attempt,
        };
        const body = () =>
          runInStepScope(scopeOwner, name, () => {
            const logger = createStepLogger(events, host.clock, undefined, host.stepSignal);
            return runInStepLogger(logger, () => fn(logger));
          });
        const output = host.interceptStep
          ? await host.interceptStep(invocation, body)
          : await body();
        await host.completeStep({
          runId,
          seq: current,
          name,
          kind: 'local',
          output,
          events,
          attempts: attempt,
          enqueuedAt: startedAt,
          startedAt,
        });
        if (options?.compensate) compensations.push({ name, fn: options.compensate });
        return output;
      } catch (err) {
        if (err instanceof FatalError || attempt >= maxAttempts) {
          await host.failStep({
            runId,
            seq: current,
            name,
            kind: 'local',
            error: {
              message: err instanceof Error ? err.message : String(err),
              stack: err instanceof Error ? err.stack : undefined,
              ...codeAndDetails(err),
            },
            events,
            attempts: attempt,
            enqueuedAt: startedAt,
            startedAt,
          });
          throw err;
        }
        // Wait out the backoff before the next attempt (no-op when backoffMs is unset).
        const wait = backoffDelay(attempt, options);
        if (wait > 0) await new Promise((resolve) => setTimeout(resolve, wait));
      }
    }
  };

  // Exactly-once DB step: run the body and write the step checkpoint in ONE store transaction, so the
  // business write commits atomically with the "done" marker (a plain step checkpoints AFTER the body,
  // so a crash in between re-runs it). Replay returns the recorded output without re-running.
  const transaction = async <T>(name: string, fn: (tx: unknown) => Promise<T>): Promise<T> => {
    if (!store.transaction) {
      throw new Error(
        'ctx.transaction needs a store that supports transactions (the SQL adapters do). Use ctx.step for non-transactional work.',
      );
    }
    const current = pos.next();
    const existing = await readCheckpoint(current);
    if (existing && existing.name !== name) {
      throw new NonDeterminismError(runId, current, name, existing.name);
    }
    if (existing && existing.status === 'completed') return existing.output as T;
    return store.transaction(async (tx) => {
      const output = await runInStepScope(scopeOwner, name, () => fn(tx.raw));
      const cp = instantCheckpoint({ runId, seq: current, name, kind: 'local', output });
      await tx.saveCheckpoint(cp);
      // Reflect the committed checkpoint in the snapshot, keeping the writeback invariant uniform.
      replay?.set(current, cp);
      return output;
    });
  };

  // Shared by sleep / sleepUntil: record a durable timer at this position and suspend until `wakeAt`
  // (epoch ms). The wakeAt is computed by the caller — but only used on the first run; on replay the
  // recorded checkpoint's wakeAt wins, so a clock change can't shift an already-scheduled timer.
  const suspendUntil = async (wakeAt: () => number): Promise<void> => {
    const current = pos.next();
    const now = host.clock();
    const existing = await readCheckpoint(current);
    if (existing) {
      // Timer already recorded: resume if due, otherwise re-suspend cheaply.
      if (now >= (existing.wakeAt ?? 0)) return;
      throw new WorkflowSuspended(existing.wakeAt ?? now);
    }
    const at = wakeAt();
    await writeCheckpoint(
      instantCheckpoint({ runId, seq: current, name: 'sleep', kind: 'sleep', wakeAt: at }),
    );
    throw new WorkflowSuspended(at);
  };

  const sleep = (duration: string | number): Promise<void> =>
    suspendUntil(() => host.clock() + parseDuration(duration));

  const sleepUntil = (when: Date | number): Promise<void> =>
    suspendUntil(() => (typeof when === 'number' ? when : when.getTime()));

  // End this run and hand off to a fresh execution (clean history) with the new input. Terminal —
  // it always throws, so any code after it in the workflow is unreachable.
  const continueAsNew = (input?: unknown): Promise<never> => {
    throw new ContinueAsNew(input);
  };

  // NOTE (determinism): a bounded wait consumes TWO logical positions (deadline + wait), an
  // unbounded one consumes ONE. So adding or removing `{ timeoutMs }` on an existing `waitForSignal`
  // shifts the seq of every later step — treat it as a workflow-version change for in-flight runs.
  // Consume a buffered signal (one delivered before this run was waiting), recording it as the
  // signal checkpoint at `seq` so it resumes immediately instead of suspending. Replay-safe: the
  // checkpoint makes the consumption deterministic.
  const consumeBuffered = async <T>(token: string, seq: number): Promise<{ value: T } | null> => {
    const buffered = await store.takeBufferedSignal(token);
    if (!buffered) return null;
    await writeCheckpoint(
      instantCheckpoint({
        runId,
        seq,
        name: `signal:${token}`,
        kind: 'signal',
        output: buffered.payload,
      }),
    );
    return { value: buffered.payload as T };
  };

  // Consume a buffered EVENT matching `match` (one published with no live waiter — see
  // engine.publishEvent's buffering), recording it as the resolving `signal:<token>` checkpoint at
  // `seq` so replay is deterministic — the event analog of `consumeBuffered` above, but match-aware:
  // an event's buffer is keyed by NAME only (many waiters can share a name with different `match`
  // criteria), so consumption scans the oldest candidates and evaluates each one's match HERE — the
  // match predicate belongs to the WAITER, never the store (see events.ts / interfaces.ts). A hit
  // atomically claims that one row via `removeBufferedEvent`'s boolean return, which arbitrates a
  // concurrent claim (notably engine.publishEvent's own late re-check reaching the same row first);
  // losing that race tries the NEXT oldest candidate instead of giving up, so a later non-matching
  // buffered event never blocks an earlier matching one behind it.
  const consumeBufferedEvent = async <T>(
    name: string,
    match: Record<string, unknown> | undefined,
    token: string,
    seq: number,
  ): Promise<{ value: T } | null> => {
    const candidates = await store.listBufferedEvents(name, EVENT_BUFFER_SCAN_LIMIT);
    const ttl = host.eventBufferTtlMs;
    const nowMs = ttl === undefined ? 0 : host.clock();
    for (const candidate of candidates) {
      if (ttl !== undefined && nowMs - candidate.publishedAt > ttl) {
        await store.removeBufferedEvent(candidate.id); // expired: prune it, whatever its match
        continue;
      }
      if (!eventMatches(candidate.payload, match ?? {})) continue;
      if (!(await store.removeBufferedEvent(candidate.id))) continue; // raced away — try the next
      // Resolved it ourselves — remove OUR OWN waiter row via the exact match (harmless here since an
      // event token is unique per call, but keeps this symmetric with the signal-side precedent).
      await store.removeSignalWaiter({ token, runId, seq });
      await writeCheckpoint(
        instantCheckpoint({
          runId,
          seq,
          name: `signal:${token}`,
          kind: 'signal',
          output: candidate.payload,
        }),
      );
      return { value: candidate.payload as T };
    }
    return null;
  };

  // Durably stamp the deadline for a BOUNDED wait, ONCE: the first run computes `clock() + timeoutMs`
  // and records it as a timer checkpoint at `deadlineSeq`; every later replay reads the SAME recorded
  // `wakeAt` back instead of recomputing it — so a slow replay (or a clock that moved between the
  // original run and the replay) can never shift an already-scheduled deadline. `label` only affects
  // the checkpoint's `name` (cosmetic, for the dashboard timeline) — the shared mechanic behind every
  // bounded-wait primitive (`waitForSignal`, `waitForEvent`, `DurableWebhook.wait`).
  const stampDeadline = async (
    deadlineSeq: number,
    label: string,
    timeoutMs: number,
  ): Promise<number> => {
    const recorded = await readCheckpoint(deadlineSeq);
    const deadline = recorded?.wakeAt ?? host.clock() + timeoutMs;
    if (!recorded) {
      await writeCheckpoint(
        instantCheckpoint({
          runId,
          seq: deadlineSeq,
          name: `timeout:${label}`,
          kind: 'sleep',
          wakeAt: deadline,
        }),
      );
    }
    return deadline;
  };

  const waitForSignal = async <T>(token: string, opts?: { timeoutMs?: number }): Promise<T> => {
    if (opts?.timeoutMs == null) {
      const current = pos.next();
      const existing = await readCheckpoint(current);
      if (existing && existing.status === 'completed') return existing.output as T;
      const buffered = await consumeBuffered<T>(token, current);
      if (buffered) return buffered.value;
      // Register, THEN check the buffer again before suspending — closes the lost-wake window
      // between the check above and this registration: a signal delivered in that sliver found no
      // waiter (we hadn't registered yet) and no buffer either by the time IT checked, so it buffered
      // the payload; without this re-check we'd suspend with the payload sitting unpaired forever.
      // (Registering UNCONDITIONALLY before even the first check — instead of only on a miss like
      // here — reopens a worse window: a token an entity loop reuses across iterations would expose
      // a "this turn is about to self-resolve from the buffer" waiter row to a concurrent signal for
      // the NEXT iteration's payload, which can steal it via engine.signal's plain takeSignalWaiter
      // and misdeliver. Checking first, so we only ever register when we're sure no buffer already
      // existed, avoids that.) See the interleaving proof at engine.signal for the mirror-image
      // take→buffer→re-take on the signaling side that this pairs with.
      await store.putSignalWaiter({ token, runId, seq: current });
      const lateBuffered = await consumeBuffered<T>(token, current);
      if (lateBuffered) {
        // Resolved it ourselves — remove OUR OWN row via the exact match, not
        // `takeSignalWaiter(token)`, which deletes ANY row for this token and could steal a
        // different run's waiter that has since claimed the same token.
        await store.removeSignalWaiter({ token, runId, seq: current });
        return lateBuffered.value;
      }
      throw new WorkflowSuspended(undefined, [current]);
    }
    const timeoutMs = opts.timeoutMs;
    const deadlineSeq = pos.next();
    const waitSeq = pos.next();
    // The run also gets a run-level wakeAt (via WorkflowSuspended) so the timer poller resumes it at
    // the deadline.
    const deadline = await stampDeadline(deadlineSeq, token, timeoutMs);
    const waited = await readCheckpoint(waitSeq);
    if (waited && waited.status === 'completed') return waited.output as T;
    const buffered = await consumeBuffered<T>(token, waitSeq);
    if (buffered) return buffered.value;
    if (host.clock() >= deadline) {
      // A PRIOR replay of this same call may have already registered the waiter (below) before this
      // one found the deadline past — clean up that exact row (own token/runId/seq only; a plain
      // `takeSignalWaiter(token)` could otherwise steal a different run's waiter on the same token).
      // A no-op if nothing was ever registered.
      await store.removeSignalWaiter({ token, runId, seq: waitSeq }).catch(() => undefined);
      throw new SignalTimeoutError(token, timeoutMs);
    }
    // Same reorder as the unbounded arm above: check, THEN register, THEN re-check before suspending.
    await store.putSignalWaiter({ token, runId, seq: waitSeq });
    const lateBuffered = await consumeBuffered<T>(token, waitSeq);
    if (lateBuffered) {
      await store.removeSignalWaiter({ token, runId, seq: waitSeq });
      return lateBuffered.value;
    }
    throw new WorkflowSuspended(deadline, [waitSeq]);
  };

  // Wait for a named event delivered by engine.publishEvent(name, payload). Like waitForSignal, but
  // name-based pub/sub with optional `match` filtering — the token embeds name + match (see events.ts),
  // so a publish fans out to the runs whose match the payload satisfies.
  //
  // Buffering (reliable events — mirrors signalWithStart's reliability contract for signals, see the
  // "Semantics" doc on engine.publishEvent): a publish that finds no live waiter buffers ONE copy, and
  // this call's post-registration scan is what consumes it. UNLIKE waitForSignal, this registers its
  // waiter FIRST and scans the buffer only ONCE after — no separate "check before registering" pass.
  // That's deliberate: waitForSignal's own token is a caller-chosen string an entity loop can legitimately
  // REUSE across iterations, so registering before checking would expose a "this turn is about to
  // self-resolve" waiter row to a concurrent signal for the NEXT iteration's token. An event token embeds
  // this call's OWN `runId#seq` (see eventToken in events.ts) — nothing else ever mints the same token —
  // so that hazard cannot arise here, and a single check-after-register closes the lost-wake window
  // symmetrically with engine.publishEvent's own buffer-then-recheck.
  const waitForEvent = async <T>(
    name: string,
    opts?: { match?: Record<string, unknown>; timeoutMs?: number },
  ): Promise<T> => {
    if (opts?.timeoutMs == null) {
      const current = pos.next();
      const token = eventToken(name, opts?.match, runId, current);
      const existing = await readCheckpoint(current);
      if (existing && existing.status === 'completed') return existing.output as T;
      await store.putSignalWaiter({ token, runId, seq: current });
      const bufferedHit = await consumeBufferedEvent<T>(name, opts?.match, token, current);
      if (bufferedHit) return bufferedHit.value;
      throw new WorkflowSuspended(undefined, [current]);
    }
    const timeoutMs = opts.timeoutMs;
    const deadlineSeq = pos.next();
    const waitSeq = pos.next();
    const token = eventToken(name, opts.match, runId, waitSeq);
    const deadline = await stampDeadline(deadlineSeq, `event:${name}`, timeoutMs);
    const waited = await readCheckpoint(waitSeq);
    if (waited && waited.status === 'completed') return waited.output as T;
    if (host.clock() >= deadline) {
      // Exact removal (see waitForSignal above) — takeSignalWaiter(token) deletes ANY row for this
      // token and could steal a different run's waiter registered on it after ours timed out.
      await store.removeSignalWaiter({ token, runId, seq: waitSeq }).catch(() => undefined);
      throw new SignalTimeoutError(`event:${name}`, timeoutMs);
    }
    await store.putSignalWaiter({ token, runId, seq: waitSeq });
    const bufferedHit = await consumeBufferedEvent<T>(name, opts.match, token, waitSeq);
    if (bufferedHit) return bufferedHit.value;
    throw new WorkflowSuspended(deadline, [waitSeq]);
  };

  // Wait for any run to settle (`ctx.waitForRun`). A signal waiter whose token embeds the target and
  // this call's own `runId#seq` (see runWaitToken), woken with the lifecycle event of the run that
  // ends the target's continue-as-new chain when it settles (the engine's notifyRunWaiters, or its
  // sweepRunWaits after a crash). Registered FIRST, then the target is read: one that settled
  // before the registration resolves here, one that settles after it finds the waiter.
  const settledTarget = async (
    target: string,
    token: string,
    seq: number,
  ): Promise<{ value: WorkflowLifecycleEvent } | null> => {
    const run = await lastRunOfChain((id) => store.getRun(id), target);
    if (!run) {
      await store.removeSignalWaiter({ token, runId, seq }).catch(() => undefined);
      throw new FatalError(`run ${target} not found`, 'run_not_found');
    }
    if (!lifecycleKindOf(run.status)) return null;
    // Claim our own waiter (the token is unique to this call). When the engine's settle delivery
    // took it first, that delivery writes the checkpoint and wakes the run: resolve from the
    // checkpoint if it is already there, else suspend and let the wake replay this call.
    if (!(await store.takeSignalWaiter(token))) {
      const delivered = await store.getCheckpoint(runId, seq);
      return delivered?.status === 'completed'
        ? { value: delivered.output as WorkflowLifecycleEvent }
        : null;
    }
    const event = lifecycleEventOf(run);
    await writeCheckpoint(
      instantCheckpoint({ runId, seq, name: `signal:${token}`, kind: 'signal', output: event }),
    );
    return { value: event };
  };

  const waitForRun = async (
    first: WorkflowClass | string,
    second?: string | WaitForRunOptions,
    third?: WaitForRunOptions,
  ): Promise<WorkflowLifecycleEvent> => {
    const target = typeof first === 'string' ? first : (second as string);
    const opts = typeof first === 'string' ? (second as WaitForRunOptions | undefined) : third;
    if (opts?.timeoutMs == null) {
      const current = pos.next();
      const existing = await readCheckpoint(current);
      if (existing && existing.status === 'completed') {
        return existing.output as WorkflowLifecycleEvent;
      }
      const token = runWaitToken(target, runId, current);
      await store.putSignalWaiter({ token, runId, seq: current });
      const settled = await settledTarget(target, token, current);
      if (settled) return settled.value;
      throw new WorkflowSuspended(undefined, [current]);
    }
    const timeoutMs = parseDuration(opts.timeoutMs);
    const deadlineSeq = pos.next();
    const waitSeq = pos.next();
    const token = runWaitToken(target, runId, waitSeq);
    const deadline = await stampDeadline(deadlineSeq, `run:${target}`, timeoutMs);
    const waited = await readCheckpoint(waitSeq);
    if (waited && waited.status === 'completed') return waited.output as WorkflowLifecycleEvent;
    if (host.clock() >= deadline) {
      await store.removeSignalWaiter({ token, runId, seq: waitSeq }).catch(() => undefined);
      throw new SignalTimeoutError(`run:${target}`, timeoutMs);
    }
    await store.putSignalWaiter({ token, runId, seq: waitSeq });
    const settled = await settledTarget(target, token, waitSeq);
    if (settled) return settled.value;
    throw new WorkflowSuspended(deadline, [waitSeq]);
  };

  // An external task = a checkpointed dispatch + a wait for its async-completion `Completion`
  // (delivered by engine.completeTask/failTask). The whole "fire at a foreign system, suspend,
  // resume when it reports back" pattern as one call.
  const task = async <T>(
    name: string,
    dispatch: () => Promise<void>,
    options?: StepOptions,
  ): Promise<T> => {
    await localStep(`task:dispatch:${name}`, dispatch, options);
    return unwrapCompletion<T>(await waitForSignal(`task:${runId}:${name}`), `task "${name}"`);
  };

  // Child workflow (await result): start it once, then suspend on a `child:<id>` waiter the child
  // signals on its terminal state (see engine.notifyParent).
  const child = async <T>(
    workflow: WorkflowRef,
    input: unknown,
    options?: string | ChildCallOptions,
  ): Promise<T> => {
    const { childId, priority } = normalizeChildOptions(options);
    const current = pos.next();
    const id = childId ?? `${runId}.child.${current}`;
    const existing = await readCheckpoint(current);
    if (existing && existing.status === 'completed') {
      return unwrapCompletion<T>(existing.output, `child "${id}"`);
    }
    // The waiter and a `running` placeholder at this seq go in together (one transaction when the
    // store can), BEFORE anything below can start the child: the child's completion overwrites the
    // placeholder, so a placeholder written after the start could land on top of a child that already
    // finished, and erase its completion. The placeholder also shows the child in the parent's
    // timeline while it runs; `running` is ignored by replay history. A placeholder proves the waiter
    // was put; re-putting it could leave one for a child that already settled after this execution's
    // snapshot, which nothing would ever take.
    if (!existing) {
      await registerChildWaits([
        {
          waiter: { token: `child:${id}`, runId, seq: current },
          checkpoint: instantCheckpoint({
            runId,
            seq: current,
            name: `signal:child:${id}`,
            kind: 'signal',
            status: 'running',
          }),
        },
      ]);
    }
    // Lost-wake guard (mirrors the engine's remote `startChild` command path): the child may have
    // ALREADY completed while no waiter was registered — e.g. this run failed on the child's
    // failure, the child was retried to completion, and this run is now being retried — leaving its
    // completion BUFFERED. Consume it here or the re-registered waiter waits forever for a signal
    // that already fired. Resolve exactly as engine.signal would: overwrite the placeholder with
    // the completed signal checkpoint, then unwrap.
    const buffered = await store.takeBufferedSignal(`child:${id}`);
    if (buffered) {
      await store.removeSignalWaiter({ token: `child:${id}`, runId, seq: current });
      await writeCheckpoint(
        instantCheckpoint({
          runId,
          seq: current,
          name: `signal:child:${id}`,
          kind: 'signal',
          output: buffered.payload,
        }),
      );
      return unwrapCompletion<T>(buffered.payload, `child "${id}"`);
    }
    const childRun = await store.getRun(id);
    if (!childRun) {
      host.startChild(workflowName(workflow), input, id, priority);
    } else if (
      childRun.status === 'completed' ||
      childRun.status === 'failed' ||
      childRun.status === 'cancelled' ||
      childRun.status === 'dead'
    ) {
      // Durable lost-notify recovery: the child is ALREADY terminal but neither a live signal nor a
      // buffered completion reached this waiter — the child's `notifyParent` write was lost (crash
      // between the child's terminal write and the signal insert, or a swallowed store error). The
      // signal was the MESSENGER; the child's run row is the durable source of truth, so re-derive
      // the exact completion `notifyParent` would have delivered and resolve the wait from it.
      // Without this, every reconcile re-drive replays back here and re-suspends forever.
      const completion =
        childRun.status === 'completed'
          ? { ok: true as const, value: childRun.output }
          : { ok: false as const, error: childRun.error?.message ?? childRun.status };
      await markChildDelivered(store, childRun);
      await store.removeSignalWaiter({ token: `child:${id}`, runId, seq: current });
      await writeCheckpoint(
        instantCheckpoint({
          runId,
          seq: current,
          name: `signal:child:${id}`,
          kind: 'signal',
          output: completion,
        }),
      );
      return unwrapCompletion<T>(completion, `child "${id}"`);
    }
    throw new WorkflowSuspended(
      undefined,
      undefined,
      fanJoin([{ waiterPrefix: `child:${id}`, checkpointPrefix: `signal:child:${id}` }]),
    );
  };

  // Parallel child workflows (wait-all): dispatch N children CONCURRENTLY and wait for ALL their
  // outputs. Reserves a contiguous position block in list order FIRST (the determinism anchor), then
  // dispatches every not-yet-completed item and suspends once. The engine's join barrier holds the
  // parent's wake until the fan's last waiter is consumed (or, for failFast, the first failure), so
  // the parent replays about once per fan rather than once per child, and the fan stays O(N).
  // With `concurrency`, children go out in waves and the parent wakes once per settled wave to send
  // the next one. When all resolve, outputs are returned in INPUT order (waitAll), or a GatherError
  // is thrown carrying the per-item failures. Parity with the Python SDK's `gather_children`.
  // `settle` is `ctx.allSettled`: the same waitAll fan, resolving with a `Settled` per item instead.
  const fan = async (
    workflow: WorkflowRef | StepRef,
    inputs: unknown[],
    opts: AllOptions | AllStepsOptions | undefined,
    settle: boolean,
  ): Promise<unknown[]> => {
    // Empty: reserve no positions and produce no side effects (degenerate identity).
    if (inputs.length === 0) return [];
    if (stepNameOf(workflow) !== undefined) {
      return allSteps(workflow as StepRef, inputs, opts as AllStepsOptions | undefined, settle);
    }
    const mode = settle ? 'waitAll' : (opts?.mode ?? 'waitAll');
    const name = workflowName(workflow as WorkflowRef);
    const waves = allWaves(inputs.length, opts?.concurrency);
    // Reserve the whole block in list order BEFORE any dispatch — replay re-derives identical seqs.
    const positions = inputs.map(() => pos.next());
    const firstSeq = positions[0] as number;
    const group = allGroup(firstSeq, inputs.length, mode);
    const waveOf = (i: number) => (waves ? Math.floor(i / waves.waveSize) : undefined);
    const id = (i: number) => allChildId(runId, firstSeq, i, waveOf(i));
    const { checkpoints: existing, folded } = await readFan(positions, [
      allWait(runId, firstSeq).checkpointPrefix,
      allFoldedName(runId, firstSeq),
    ]);
    // The unbounded fan is a single wave.
    const waveCount = waves ? Math.ceil(inputs.length / waves.waveSize) : 1;
    const waveItems = (k: number): number[] => {
      const indexes = inputs.map((_, i) => i);
      if (!waves) return indexes;
      return indexes.slice(k * waves.waveSize, (k + 1) * waves.waveSize);
    };

    // Lost-notify guard for children already sent (a `running` placeholder): a child's completion may
    // have been buffered while no waiter took it, or lost outright (a crash between the child's
    // terminal write and its parent notify). Consume the buffered copy, or re-derive the completion
    // from the child's own terminal run row. Without this a re-driven fan waits forever on
    // signals that already fired.
    const resolve = async (i: number, payload: unknown): Promise<void> => {
      const seq = positions[i] as number;
      await store.removeSignalWaiter({ token: `child:${id(i)}`, runId, seq });
      const resolved = instantCheckpoint({
        runId,
        seq,
        name: `signal:child:${id(i)}`,
        kind: 'signal',
        output: payload,
        parallelGroup: group,
      });
      await writeCheckpoint(resolved);
      existing[i] = resolved;
    };
    const placeholders = inputs
      .map((_, i) => i)
      .filter((i) => existing[i] && existing[i]?.status !== 'completed');
    // The children are read in batches (`getRuns`), not one by one: a replay of a wide fan has
    // thousands of placeholders, and this runs on every turn. Only a child that is finished or has no
    // run can have a completion to deliver, so only those are looked at further.
    const children =
      placeholders.length > 0
        ? await getRunsByIds(
            store,
            placeholders.map((i) => id(i)),
          )
        : new Map<string, WorkflowRun>();
    const deliverable = placeholders.filter((i) => {
      const childRun = children.get(id(i));
      return childRun === undefined || isTerminalStatus(childRun.status);
    });
    // Which of them have a buffered completion: one read for the fan when the store can list buffered
    // tokens (the fan's ids share `allChildId`'s prefix), else one take per child.
    let bufferedTokens: Set<string> | undefined;
    if (deliverable.length > 0 && store.listBufferedSignalTokens) {
      const limit = inputs.length + 1;
      const tokens = await store.listBufferedSignalTokens(`child:${runId}.all.${firstSeq}.`, limit);
      if (tokens.length < limit) bufferedTokens = new Set(tokens);
    }
    for (let at = 0; at < deliverable.length; at += FAN_CHUNK) {
      await Promise.all(
        deliverable.slice(at, at + FAN_CHUNK).map(async (i) => {
          const token = `child:${id(i)}`;
          const buffered =
            bufferedTokens === undefined || bufferedTokens.has(token)
              ? await store.takeBufferedSignal(token)
              : null;
          if (buffered) return resolve(i, buffered.payload);
          const childRun = children.get(id(i));
          // A placeholder written by a turn that crashed before the deferred start ran.
          if (!childRun) return host.startChild(name, inputs[i], id(i));
          await markChildDelivered(store, childRun);
          return resolve(
            i,
            childRun.status === 'completed'
              ? { ok: true, value: childRun.output }
              : { ok: false, error: childRun.error?.message ?? childRun.status },
          );
        }),
      );
    }

    // failFast: bail the moment any already-completed item is a failed Completion.
    if (mode === 'failFast') {
      for (let i = 0; i < inputs.length; i += 1) {
        const cp = existing[i];
        const c =
          cp?.status === 'completed' ? (cp.output as { ok?: boolean; error?: string }) : null;
        if (c && c.ok === false) {
          // Cancel every sibling that hasn't completed yet — plain cancel, no saga undo. Best-effort:
          // a sibling mid-step only observes the cancellation at its NEXT checkpoint (it isn't
          // force-killed mid-synchronous-execution), so a fast-enough sibling can still slip through
          // and complete before it notices. `cancelChild` is deferred (like `startChild`), and
          // cancelling an already-terminal/cancelled run is a no-op, so replaying this branch after a
          // resume (which re-executes this loop and re-issues the same cancels) is safe. A child of
          // a wave never sent has no run, and cancelling it is a no-op too.
          for (let j = 0; j < inputs.length; j += 1) {
            if (j !== i && existing[j] && existing[j]?.status !== 'completed') {
              host.cancelChild?.(id(j));
            }
          }
          throw new GatherError(
            [{ index: i, id: id(i), error: c.error ?? 'unknown' }],
            inputs.length,
          );
        }
      }
    }

    // Fold every wave whose children all succeeded into one checkpoint, so the parent's later turns
    // load one row for it instead of one per child. A wave with a failure keeps its per-child
    // checkpoints: requeue resets exactly those to retry the failed children.
    if (store.compactCheckpoints && inputs.length >= FOLD_MIN_FAN) {
      for (let k = 0; k < waveCount; k += 1) {
        const items = waveItems(k);
        const first = items[0] as number;
        const last = items[items.length - 1] as number;
        if (folded[first]) continue;
        const values: unknown[] = [];
        for (const i of items) {
          const c = existing[i]?.status === 'completed' ? existing[i]?.output : undefined;
          if (!c || typeof c !== 'object' || (c as { ok?: boolean }).ok !== true) break;
          values.push((c as { value?: unknown }).value);
        }
        if (values.length < items.length) continue;
        const into = instantCheckpoint({
          runId,
          seq: positions[first] as number,
          name: allFoldedName(runId, firstSeq, waves ? k : undefined),
          kind: 'signal',
          output: { from: first, values } satisfies FoldedChildren,
          parallelGroup: group,
        });
        await store.compactCheckpoints(
          runId,
          positions[first] as number,
          positions[last] as number,
          into,
        );
        for (const i of items) replay?.delete(positions[i] as number);
        replay?.set(into.seq, into);
      }
    }

    // A wave has been sent once any of its children has a checkpoint. Send more waves until
    // `maxWaves` are unsettled, in order.
    const sent = (k: number) => waveItems(k).some((i) => existing[i]);
    const settled = (k: number) => waveItems(k).every((i) => existing[i]?.status === 'completed');
    const active: number[] = [];
    let unsettled = 0;
    for (let k = 0; k < waveCount; k += 1) {
      if (settled(k)) continue;
      if (sent(k) || unsettled < (waves?.maxWaves ?? 1)) {
        active.push(k);
        unsettled += 1;
      }
    }

    if (active.length > 0) {
      // A placeholder proves its waiter was put (registerChildWaits writes the waiter no later than
      // the placeholder), so only children without one are registered. A child that settled after
      // this execution's snapshot has already consumed its waiter; re-putting it would leave one
      // nothing ever takes, and the join barrier would wait on it forever.
      const toRegister = active.flatMap((k) => waveItems(k).filter((i) => !existing[i]));
      for (let at = 0; at < toRegister.length; at += FAN_CHUNK) {
        const chunk = toRegister.slice(at, at + FAN_CHUNK);
        await registerChildWaits(
          chunk.map((i) => ({
            // Carry the fan `group` onto the waiter too: the child's terminal `signal:child:`
            // checkpoint is (re)written by engine.signal when the child notifies the parent,
            // OVERWRITING the running placeholder at the same seq — so without this the resolved
            // checkpoint would lose the group and the dashboard would render the resolved fan as a
            // sequential chain.
            waiter: {
              token: `child:${id(i)}`,
              runId,
              seq: positions[i] as number,
              parallelGroup: group,
            },
            checkpoint: instantCheckpoint({
              runId,
              seq: positions[i] as number,
              name: `signal:child:${id(i)}`,
              kind: 'signal',
              status: 'running',
              parallelGroup: group,
            }),
          })),
        );
        // `start` is idempotent by id; a child that already exists and has settled is re-delivered
        // to its waiter by the engine's deferred start, so no per-child run lookup is needed here.
        for (const i of chunk) host.startChild(name, inputs[i], id(i));
      }
      throw new WorkflowSuspended(
        undefined,
        undefined,
        fanJoin(active.map((k) => allWait(runId, firstSeq, waves ? k : undefined))),
      );
    }

    // All resolved: build outputs in INPUT order, aggregating any failures.
    const outputs: unknown[] = [];
    const results: Settled<unknown>[] = [];
    const failures: GatherItemFailure[] = [];
    for (let i = 0; i < inputs.length; i += 1) {
      const c = existing[i]?.output as Completion<unknown> | null;
      if (c && typeof c === 'object' && 'ok' in c && c.ok === false) {
        const { message, ...rest } = completionError({ ...c, error: c.error ?? 'unknown' });
        const failure = { id: id(i), error: message, ...rest };
        failures.push({ index: i, ...failure });
        results.push({ status: 'rejected', ...failure });
        outputs.push(undefined);
      } else {
        const value = (c as { value?: unknown } | null)?.value;
        results.push({ status: 'fulfilled', value });
        outputs.push(value);
      }
    }
    if (settle) return results;
    if (failures.length > 0) throw new GatherError(failures, inputs.length);
    return outputs;
  };
  const all = <T = unknown>(
    workflow: WorkflowRef | StepRef,
    inputs: unknown[],
    opts?: AllOptions | AllStepsOptions,
  ): Promise<T[]> => fan(workflow, inputs, opts, false) as Promise<T[]>;
  const allSettled = <T = unknown>(
    workflow: WorkflowRef | StepRef,
    inputs: unknown[],
    opts?: AllSettledOptions | AllStepsSettledOptions,
  ): Promise<Settled<T>[]> => fan(workflow, inputs, opts, true) as Promise<Settled<T>[]>;

  // `ctx.all` over a `@Step`: one durable step per input. Reserves the whole position block in list
  // order first, like the child fan, then hands the fan to the engine, which sends it and joins it.
  const allSteps = async (
    ref: StepRef,
    inputs: unknown[],
    opts: AllStepsOptions | undefined,
    settle: boolean,
  ) => {
    const unsupported = opts as StepDispatchOpts | undefined;
    if (unsupported?.queue !== undefined) {
      throw new Error('ctx.all: a flow-control queue is not supported on a step fan');
    }
    const name = stepNameOf(ref) as string;
    const def: StepDef<unknown, unknown> = {
      name,
      ...resolveStepPolicy(stepConfigOf(ref), opts),
    };
    const positions = inputs.map(() => pos.next());
    return host.callRemoteAll(runId, positions, def, inputs, {
      mode: settle ? 'waitAll' : (opts?.mode ?? 'waitAll'),
      settle,
      concurrency: opts?.concurrency,
      transport: opts?.transport,
      admission: { priority: opts?.priority, fairnessKey: opts?.fairnessKey },
    });
  };

  // A fan's checkpoints: from the replay snapshot, plus ONE prefix query for any the snapshot does
  // not hold (on the first dispatch, all of them) instead of a lookup per child. A folded checkpoint
  // is expanded back into one completed checkpoint per child it stands for; `folded` marks those.
  const readFan = async (
    positions: number[],
    prefixes: string[],
  ): Promise<{ checkpoints: (StepCheckpoint | null)[]; folded: boolean[] }> => {
    const checkpoints = positions.map((seq) => replay?.get(seq) ?? null);
    const folded = positions.map(() => false);
    const expand = () => {
      for (let i = 0; i < checkpoints.length; i += 1) {
        const cp = checkpoints[i];
        if (!cp?.name.startsWith(FOLDED_PREFIX) || folded[i]) continue;
        const fold = cp.output as Partial<FoldedChildren> | null | undefined;
        // A malformed fold must stop the replay: treating it as absent would re-dispatch every child
        // it stands for.
        if (!fold || typeof fold.from !== 'number' || !Array.isArray(fold.values)) {
          throw new Error(`ctx.all: folded checkpoint "${cp.name}" at seq ${cp.seq} is malformed`);
        }
        const { from, values } = fold as FoldedChildren;
        values.forEach((value, j) => {
          checkpoints[from + j] = {
            ...cp,
            seq: positions[from + j] as number,
            output: { ok: true, value },
          };
          folded[from + j] = true;
        });
      }
    };
    expand();
    const missing = positions.filter((_, i) => !checkpoints[i]);
    if (missing.length === 0) return { checkpoints, folded };
    if (missing.length > 1 && store.listCheckpointsByNamePrefix) {
      const bySeq = new Map<number, StepCheckpoint>();
      for (const cp of await store.listCheckpointsByNamePrefix(runId, prefixes)) {
        bySeq.set(cp.seq, cp);
      }
      positions.forEach((seq, i) => {
        checkpoints[i] ??= bySeq.get(seq) ?? null;
      });
    } else {
      await Promise.all(
        positions.map(async (seq, i) => {
          checkpoints[i] ??= await readCheckpoint(seq);
        }),
      );
    }
    expand();
    return { checkpoints, folded };
  };

  const registerChildWaits = async (entries: ChildWait[]): Promise<void> => {
    if (store.registerChildWaits) {
      await store.registerChildWaits(entries);
    } else {
      await Promise.all(
        entries.map(async (e) => {
          await store.putSignalWaiter(e.waiter);
          await store.saveCheckpoint(e.checkpoint);
        }),
      );
    }
    for (const e of entries) replay?.set(e.checkpoint.seq, e.checkpoint);
  };

  // Child workflow (fire-and-forget): dispatch it once and return its id WITHOUT suspending. The
  // start is checkpointed at this position so replay returns the same id without re-dispatching, and
  // is idempotent by id, so `child(..., sameId)` later joins the same run rather than starting a new
  // one (start + join scatter-gather).
  const startChild = async (
    workflow: WorkflowRef,
    input: unknown,
    options?: string | ChildCallOptions,
  ): Promise<string> => {
    const { childId, priority } = normalizeChildOptions(options);
    const current = pos.next();
    const id = childId ?? `${runId}.child.${current}`;
    const existing = await readCheckpoint(current);
    if (existing && existing.status === 'completed') return existing.output as string;
    if (!(await store.getRun(id))) host.startChild(workflowName(workflow), input, id, priority);
    await writeCheckpoint(
      instantCheckpoint({ runId, seq: current, name: `spawn:${id}`, kind: 'local', output: id }),
    );
    return id;
  };

  // Durably send an entity op from this run: buffer it (awaited, tagged with this call's stable
  // `<runId>:<seq>` so the entity skips a copy re-sent by a replay), and only then let the caller
  // checkpoint. Returns false on a host without the durable path (legacy deferred dispatch).
  const sendEntityOp = async (
    name: string,
    key: string,
    op: string,
    arg: unknown,
    seq: number,
    reply?: string,
  ): Promise<boolean> =>
    (await host.enqueueEntityOp?.(name, key, op, arg, `${runId}:${seq}`, reply)) ?? false;

  // Call a durable entity op and await its result. Exactly once across replay, in three writes:
  //   1. a `pending` intent checkpoint at this position (`sent: false`) — nothing can reply yet;
  //   2. the op, durably buffered on the entity's token, tagged with this call's `<runId>:<seq>`;
  //   3. the intent flipped to `sent: true` — conditionally (`saveCheckpointIfPending`), so a reply
  //      that already resolved this position is never overwritten.
  // A replay that finds `sent: true` never re-sends (it only re-wakes the entity, a no-op when it is
  // busy). One that finds `sent: false` (the turn died between 1 and 3, or the store can't do the
  // conditional write) re-sends the same id, which the entity skips if the first copy got through.
  const callEntity = async <R>(
    name: string,
    key: string,
    op: string,
    arg?: unknown,
  ): Promise<R> => {
    const current = pos.next();
    let existing = await readCheckpoint(current);
    if (existing && existing.status === 'completed') return existing.output as R;
    const reply = `entityreply:${runId}:${current}`;
    const intentName = `signal:${reply}`;
    if (existing && existing.name !== intentName) {
      throw new NonDeterminismError(runId, current, intentName, existing.name);
    }
    // The snapshot predates anything that landed during this execution: re-read a pending intent so
    // a reply that already resolved it is returned, not waited for.
    if (existing && replay?.has(current)) {
      existing = (await store.getCheckpoint(runId, current)) ?? existing;
      if (existing.status === 'completed') return existing.output as R;
    }
    const markSent = (): Promise<boolean> =>
      store.saveCheckpointIfPending?.(
        instantCheckpoint({
          runId,
          seq: current,
          name: intentName,
          kind: 'signal',
          status: 'pending',
          output: { sent: true },
        }),
      ) ?? Promise.resolve(false);
    if (existing) {
      const buffered = await consumeBuffered<R>(reply, current);
      if (buffered) {
        await store.removeSignalWaiter({ token: reply, runId, seq: current });
        return buffered.value;
      }
      if ((existing.output as { sent?: boolean } | undefined)?.sent !== true) {
        if (await sendEntityOp(name, key, op, arg, current, reply)) await markSent();
      }
      host.kickEntity?.(name, key);
      throw new WorkflowSuspended(undefined, [current]);
    }
    await store.putSignalWaiter({ token: reply, runId, seq: current });
    if (!host.enqueueEntityOp) {
      // A host without the durable path: the legacy deferred dispatch (at-least-once on replay).
      host.signalEntity?.(name, key, op, arg, reply);
      throw new WorkflowSuspended(undefined, [current]);
    }
    await writeCheckpoint(
      instantCheckpoint({
        runId,
        seq: current,
        name: intentName,
        kind: 'signal',
        status: 'pending',
        output: { sent: false },
      }),
    );
    if (await sendEntityOp(name, key, op, arg, current, reply)) await markSent();
    host.kickEntity?.(name, key);
    throw new WorkflowSuspended(undefined, [current]);
  };

  // Send a durable entity op without awaiting a result. Exactly once across replay: buffered durably
  // first, then checkpointed; a replay before the checkpoint re-sends the same id, which the entity
  // skips.
  const signalEntity = async (
    name: string,
    key: string,
    op: string,
    arg?: unknown,
  ): Promise<void> => {
    const current = pos.next();
    const existing = await readCheckpoint(current);
    if (existing && existing.status === 'completed') return;
    const durable = await sendEntityOp(name, key, op, arg, current);
    if (!durable) host.signalEntity?.(name, key, op, arg);
    await writeCheckpoint(
      instantCheckpoint({ runId, seq: current, name: `entitysig:${name}:${key}`, kind: 'local' }),
    );
    if (durable) host.kickEntity?.(name, key);
  };

  // A breakpoint = a visible `pending` checkpoint + a signal waiter the dashboard resumes via
  // `engine.continue`. Reuses the signal machinery, so resume overwrites the pending checkpoint
  // with a completed one and the run replays past it.
  const breakpoint = async (label?: string): Promise<void> => {
    const current = pos.next();
    const existing = await readCheckpoint(current);
    if (existing && existing.status === 'completed') return;
    if (!existing) {
      await writeCheckpoint(
        instantCheckpoint({
          runId,
          seq: current,
          name: label ? `breakpoint:${label}` : 'breakpoint',
          kind: 'signal',
          status: 'pending',
        }),
      );
      await store.putSignalWaiter({ token: breakpointToken(runId, current), runId, seq: current });
    }
    throw new WorkflowSuspended(undefined, [current]);
  };

  // Guard an in-place change: a fresh run records a `patch:<id>` marker here and takes the new
  // branch; a run recorded under the OLD code finds a real step at this position instead, so we
  // rewind the logical position (the marker is transparent to it) and return false — its replay
  // reads that old step next and follows the old branch. No position shift → no corruption.
  const patched = async (id: string): Promise<boolean> => {
    const marker = `patch:${id}`;
    const current = pos.next();
    const existing = await readCheckpoint(current);
    if (existing) {
      if (existing.name === marker) return true;
      if (existing.name.startsWith('patch:')) {
        throw new NonDeterminismError(runId, current, marker, existing.name);
      }
      pos.rewind(); // not a marker: an old run's step lives here — give the position back to it
      return false;
    }
    await writeCheckpoint(
      instantCheckpoint({ runId, seq: current, name: marker, kind: 'local', output: true }),
    );
    return true;
  };

  // An update point: suspend on a run-scoped `update:<runId>:<name>` token that engine.update
  // delivers to (after its validator passes). Reuses the signal machinery; run-scoped like task/child.
  const onUpdate = <T>(name: string, opts?: { timeoutMs?: number }): Promise<T> =>
    waitForSignal<T>(`update:${runId}:${name}`, opts);

  // A queryable named value: a checkpoint whose `name` is `event:<key>`, so the latest value for a
  // key is just the highest-seq such checkpoint (read by engine.getEvent). Replay-idempotent.
  const setEvent = async (key: string, value: unknown): Promise<void> => {
    const current = pos.next();
    const name = `event:${key}`;
    const existing = await readCheckpoint(current);
    if (existing && existing.name !== name) {
      throw new NonDeterminismError(runId, current, name, existing.name);
    }
    if (existing && existing.status === 'completed') return; // replay: already published
    await writeCheckpoint(
      instantCheckpoint({ runId, seq: current, name, kind: 'local', output: value }),
    );
  };

  // A durable webhook reserves a logical position NOW to mint a stable token, so the url can be
  // handed to a third party before `wait()` suspends. `wait()` then parks on that same position
  // until the callback lands as engine.signal(token, body) — single position, replay-safe. The
  // deadline (when `wait({ timeoutMs })` is used) is a SEPARATE, later position — reserved lazily by
  // `wait()` itself, not at mint time, since the mint site has no `opts` to know a timeout was
  // requested. That's fine: `wait()` runs in the same deterministic order on every replay, so the
  // deadline seq it claims is stable too.
  const webhook = <T>(): DurableWebhook<T> => {
    const current = pos.next();
    const token = `wh:${runId}:${current}`;
    const wait = async (opts?: { timeoutMs?: number }): Promise<T> => {
      // A bounded wait claims its deadline position UNCONDITIONALLY, before the completed-replay
      // early return: the same `wait({ timeoutMs })` call re-runs on every replay, so the position
      // walk must be identical whether the callback has landed yet or not. (Claiming it lazily after
      // the early return would shift every later primitive by one on the post-callback replay and
      // trip the NonDeterminism guard on the stamped `timeout:*` checkpoint.)
      const timeoutMs = opts?.timeoutMs;
      const deadlineSeq = timeoutMs == null ? -1 : pos.next();
      const existing = await readCheckpoint(current);
      if (existing && existing.status === 'completed') return existing.output as T;
      // A callback can land BEFORE this wait: the url was handed out, then the run kept going (a
      // step, a sleep) and the provider called back while nothing was waiting yet, so engine.signal
      // buffered it. Consume that buffer first, then register and re-check — the same
      // check → register → re-check sandwich as waitForSignal, pairing with engine.signal's
      // take → buffer → re-take so a delivery in either window is never lost.
      const buffered = await consumeBuffered<T>(token, current);
      if (buffered) return buffered.value;
      const deadline =
        timeoutMs == null ? undefined : await stampDeadline(deadlineSeq, token, timeoutMs);
      if (deadline !== undefined && host.clock() >= deadline) {
        // Exact removal of our own row (if a prior replay registered it), never another run's.
        await store.removeSignalWaiter({ token, runId, seq: current }).catch(() => undefined);
        throw new SignalTimeoutError(token, timeoutMs as number);
      }
      await store.putSignalWaiter({ token, runId, seq: current });
      const lateBuffered = await consumeBuffered<T>(token, current);
      if (lateBuffered) {
        await store.removeSignalWaiter({ token, runId, seq: current });
        return lateBuffered.value;
      }
      throw new WorkflowSuspended(deadline, [current]);
    };
    return { token, url: host.webhookUrl?.(token), wait };
  };

  // Deterministic capture: run `fn` once, checkpoint its output, and replay the SAME value verbatim
  // afterwards (fn is NOT re-run on replay). The general primitive for any non-deterministic value the
  // author controls the generator for — `ctx.sideEffect(() => uuidv7())`, `() => Math.random()`, a
  // config/env read. A raw `Date.now()`/`Math.random()` in a workflow body differs across replays and
  // corrupts the run; this captures it deterministically. Replaces the removed `ctx.random`/`ctx.uuid`.
  const sideEffect = <T>(fn: () => T | Promise<T>): Promise<T> =>
    localStep('sideEffect', async () => fn());
  // `now` is the one ubiquitous convenience (a single obvious implementation, epoch ms like
  // `Date.now()`); everything else uses `sideEffect` so the author picks the generator.
  const now = () => localStep('now', async () => host.clock());

  // Merge into this run's searchAttributes exactly once: a checkpoint at this position marks it done,
  // so a replay SKIPS the write (mirrors `transaction` / the instant primitives) instead of re-merging
  // on every turn. Nondeterminism-guarded by the recorded marker name.
  const upsertSearchAttributes = async (attrs: SearchAttributes): Promise<void> => {
    const current = pos.next();
    const existing = await readCheckpoint(current);
    if (existing) {
      if (existing.name !== 'searchAttributes') {
        throw new NonDeterminismError(runId, current, 'searchAttributes', existing.name);
      }
      return;
    }
    await host.upsertSearchAttributes(runId, attrs);
    await writeCheckpoint(
      instantCheckpoint({
        runId,
        seq: current,
        name: 'searchAttributes',
        kind: 'local',
        output: attrs,
      }),
    );
  };

  // Resolve a `ctx.step(..., { compensate })` ref/string into the undo's own dispatchable StepDef —
  // same routing-name resolution as the step it's attached to, but its dispatch policy comes ONLY from
  // its own `@Step`-stamped config (stepConfigOf), never the compensated call's per-call `opts`: the
  // undo is a separately-declared handler with its own retry/backoff, not an extension of the step it
  // undoes. The string form (cross-runtime) has no stamped config, so it dispatches with engine
  // defaults. Takes `unknown` (like `stepNameOf`/`stepConfigOf`) — the caller's TInput/TOutput are
  // call-site type params with no runtime shape to check here; the compile-time contract is already
  // enforced by `WorkflowCtx.step`'s overload signature.
  function resolveCompensateDef(compensate: unknown): StepDef<StepUndo<unknown, unknown>, unknown> {
    const undoName = typeof compensate === 'string' ? compensate : stepNameOf(compensate);
    if (undoName === undefined) {
      throw new Error(
        'ctx.step: compensate handler is not a @Step reference (no stamped step name) — pass a @Step/defineStep handler or a step name string',
      );
    }
    const config = typeof compensate === 'string' ? undefined : stepConfigOf(compensate);
    return { name: undoName, ...resolveStepPolicy(config, undefined) };
  }

  // ONE durable step primitive: always dispatched, always engine-scheduled — no local/remote
  // placement choice for the workflow author (see `WorkflowCtx.step`). Resolve the routing name off a
  // `@Step`-stamped handler reference, or take it literally for the cross-runtime string form; the
  // reference itself is NEVER invoked here — only its stamped name (and dispatch policy) is read. The
  // effective durable-retry/liveness policy is `{ ...stepConfigOf(handlerOrName), ...opts }`, a per-
  // call `opts` field winning wherever set; the string form has no stamped config, so it uses `opts`
  // only. Carrying this onto the `StepDef` re-enables `callRemote`'s durable retry/backoff and
  // liveness-timeout branches (see `engine.ts`).
  function step<TInput, TOutput>(
    handlerOrName: StepRef<TInput, TOutput> | string,
    input: TInput,
    opts?: StepDispatchOpts & { compensate?: StepRef<StepUndo<TInput, TOutput>, unknown> | string },
  ): Promise<TOutput> {
    const name = typeof handlerOrName === 'string' ? handlerOrName : stepNameOf(handlerOrName);
    if (name === undefined) {
      throw new Error(
        'ctx.step: handler is not a @Step reference (no stamped step name) — pass a @Step/defineStep handler or a step name string',
      );
    }
    const config = typeof handlerOrName === 'string' ? undefined : stepConfigOf(handlerOrName);
    const def: StepDef<TInput, TOutput> = { name, ...resolveStepPolicy(config, opts) };
    return host
      .callRemote(runId, pos.next(), def, input, opts?.queue, opts?.transport, {
        priority: opts?.priority,
        fairnessKey: opts?.fairnessKey,
      })
      .then((output) => {
        // `callRemote` resolves ONLY once this step is durably complete (the replay-completed branch,
        // or the in-memory `timeoutMs` liveness path once the live result lands). Register the
        // dispatched compensation HERE, after resolution, so a saga only undoes steps that actually
        // finished — `input`/`output` come straight from this call (the checkpointed ones on replay).
        if (opts?.compensate) {
          compensations.push({
            name,
            dispatch: {
              def: resolveCompensateDef(opts.compensate),
              args: { input, output },
            },
          });
        }
        return output;
      });
  }

  // Fail fast when a primitive is called from INSIDE one of this ctx's step bodies (directly, or via
  // a `BaseWorkflow.start()`/`.dispatch()` static resolving the ambient ctx). The step replays from
  // its checkpoint without re-running its body, so the nested call's journal position would never be
  // claimed again and every later position would shift — a NonDeterminismError on the next replay,
  // far from the cause. See {@link NestedWorkflowCallError}.
  //
  // Versioning: a run journaled BEFORE this guard existed may legitimately re-run such a body (its
  // step never completed) with the nested call already recorded at the position it would claim. That
  // position being occupied means the history predates the guard — let the call through so the
  // existing journal keeps replaying exactly as it was written. Only a call that would write NEW
  // history is refused. Outside a step body the guard is a sync pass-through (timing unchanged).
  const nestedStep = (): string | undefined => {
    const scope = currentStepScope();
    return scope !== undefined && scope.owner === scopeOwner ? scope.step : undefined;
  };
  const unguarded = <F extends (...args: never[]) => Promise<unknown>>(
    primitive: string,
    fn: F,
  ): F =>
    ((...args: Parameters<F>) => {
      const stepName = nestedStep();
      if (stepName === undefined) return fn(...args);
      return (async () => {
        if (await readCheckpoint(pos.peek())) return fn(...args);
        throw new NestedWorkflowCallError(runId, primitive, stepName);
      })();
    }) as F;
  // In a sticky continuation, every primitive is counted while in flight, so the turn can tell when
  // the body is quiescent; one called while the body is detached is refused before it runs.
  const sticky = host.sticky;
  const guard = <F extends (...args: never[]) => Promise<unknown>>(primitive: string, fn: F): F => {
    const inner = unguarded(primitive, fn);
    if (!sticky) return inner;
    return ((...args: Parameters<F>) => {
      if (!sticky.enter()) return Promise.reject(new WorkflowSuspended());
      let started: Promise<unknown>;
      try {
        started = inner(...args);
      } catch (err) {
        sticky.exit(err);
        throw err;
      }
      return started.then(
        (value) => {
          sticky.exit();
          return value;
        },
        (err) => {
          sticky.exit(err);
          throw err;
        },
      );
    }) as F;
  };
  // `webhook` is synchronous (it returns a handle): same rule, checked against the replay snapshot.
  const guardedWebhook = <T>(): DurableWebhook<T> => {
    const stepName = nestedStep();
    if (stepName !== undefined && !replay?.get(pos.peek())) {
      throw new NestedWorkflowCallError(runId, 'webhook', stepName);
    }
    return webhook<T>();
  };

  return {
    runId,
    step: guard('step', step as (...args: never[]) => Promise<unknown>) as typeof step,
    localStep: guard('localStep', localStep),
    upsertSearchAttributes: guard('upsertSearchAttributes', upsertSearchAttributes),
    transaction: guard('transaction', transaction),
    callEntity: guard('callEntity', callEntity),
    signalEntity: guard('signalEntity', signalEntity),
    sleep: guard('sleep', sleep),
    sleepUntil: guard('sleepUntil', sleepUntil),
    continueAsNew,
    waitForSignal: guard('waitForSignal', waitForSignal),
    waitForEvent: guard('waitForEvent', waitForEvent),
    waitForRun: guard('waitForRun', waitForRun) as WorkflowCtx['waitForRun'],
    task: guard('task', task),
    child: guard('child', child),
    all: guard('all', all),
    allSettled: guard('allSettled', allSettled),
    startChild: guard('startChild', startChild),
    breakpoint: guard('breakpoint', breakpoint),
    webhook: guardedWebhook,
    setEvent: guard('setEvent', setEvent),
    onUpdate: guard('onUpdate', onUpdate),
    patched: guard('patched', patched),
    now: guard('now', now),
    sideEffect: guard('sideEffect', sideEffect),
  };
}
