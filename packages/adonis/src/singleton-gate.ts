import type { SingletonConfig, SingletonLimit, SingletonQueueSnapshot } from './engine.js';
import { SingletonQueueFullError } from './errors.js';
import type { StateStore, WorkflowRun } from './interfaces.js';
import {
  SINGLETON_ACTIVE_STATUSES,
  SINGLETON_ADMITTED_TAG,
  SINGLETON_TRACKED_TAG,
} from './singleton-admission.js';

const SINGLETON_RETRY_MS = 1000;
/** What a singleton run's key tag starts with: `singleton:<key>`. */
const SINGLETON_TAG_PREFIX = 'singleton:';
/**
 * Max jitter (ms, each direction) added to {@link SINGLETON_RETRY_MS} so a queue of N gated runs
 * doesn't wake in lockstep and stampede the admission scan. Each retry picks an independent offset
 * in `[-SINGLETON_RETRY_JITTER_MS, +SINGLETON_RETRY_JITTER_MS]`.
 */
const SINGLETON_RETRY_JITTER_MS = 250;

/** Resolve a static or dynamic singleton number, checking it is a non-negative integer. */
async function resolveSingletonNumber(
  value: number | SingletonLimit,
  field: 'limit' | 'maxQueueDepth',
  key: string,
  input: unknown,
): Promise<number> {
  const resolved = typeof value === 'number' ? value : await value(key, input);
  if (!Number.isInteger(resolved) || resolved < 0) {
    throw new Error(
      `singleton ${field} must be a non-negative integer; for key "${key}" it answered ${String(resolved)}`,
    );
  }
  return resolved;
}

/**
 * The limit a singleton admits against now: the number it states, 1 when it states none, or what its
 * dynamic limit answers for this key and input. Anything but a non-negative integer throws. `0`
 * admits no new run until it grows; holders keep their slots.
 */
export async function resolveSingletonLimit(
  cfg: SingletonConfig,
  key: string,
  input: unknown,
): Promise<number> {
  if (cfg.limit === undefined) return 1;
  return resolveSingletonNumber(cfg.limit, 'limit', key, input);
}

/** The `maxQueueDepth` a start is checked against now, `undefined` when the queue is unbounded. */
export async function resolveSingletonQueueDepth(
  cfg: SingletonConfig,
  key: string,
  input: unknown,
): Promise<number | undefined> {
  if (cfg.maxQueueDepth == null) return undefined;
  return resolveSingletonNumber(cfg.maxQueueDepth, 'maxQueueDepth', key, input);
}

export interface SingletonGateDeps {
  store: Pick<
    StateStore,
    'listRuns' | 'countRuns' | 'updateRun' | 'updateRunIf' | 'tryAdmitSingleton'
  >;
  clock: () => number;
  /** Hand a gated run to the run dispatcher (fire-and-forget, like the engine's other dispatches). */
  dispatch: (runId: string) => void;
  /** Resolve a settled run's singleton config from the engine's workflow registry. */
  configFor: (run: WorkflowRun) => SingletonConfig | undefined;
  /** A run just took a slot (not a holder confirming its own): `waitedMs` since it was created. */
  onAdmitted?: ((run: WorkflowRun, key: string, waitedMs: number) => void) | undefined;
}

/**
 * Per-key serialization for singleton workflows — start-time back-pressure, durable atomic FIFO
 * admission (claimed by the store's {@link StateStore.tryAdmitSingleton}), and notify-on-release wakeups. Extracted from {@link WorkflowEngine} so the whole
 * singleton feature lives in one place instead of being smeared across `start`, `execute`, both run
 * loops, and `cancel`.
 */
export class SingletonGate {
  /** The non-atomic-store warning is printed once per engine, not once per admission. */
  private warnedNonAtomic = false;

  constructor(private readonly deps: SingletonGateDeps) {}

  /** The tag a singleton run carries, so the gate can find others sharing its key. */
  tag(cfg: SingletonConfig, input: unknown): string {
    return `${SINGLETON_TAG_PREFIX}${cfg.key(input)}`;
  }

  /** Next wake time for a gated run: the base retry delay jittered to avoid a wakeup stampede. */
  retryWakeAt(): number {
    return (
      this.deps.clock() +
      SINGLETON_RETRY_MS +
      Math.floor((Math.random() * 2 - 1) * SINGLETON_RETRY_JITTER_MS)
    );
  }

  /**
   * Reject a start that would grow the same-key backlog past `limit + maxQueueDepth` (counting
   * `pending`/`running`/`suspended`/`blocked` runs sharing the key in one scan). No-op when no
   * `maxQueueDepth` is configured.
   */
  async assertCapacity(workflow: string, cfg: SingletonConfig, input: unknown): Promise<void> {
    if (cfg.maxQueueDepth == null) return;
    const key = cfg.key(input);
    const depth = (await resolveSingletonQueueDepth(cfg, key, input)) as number;
    const cap = (await resolveSingletonLimit(cfg, key, input)) + depth;
    const query = { tag: this.tag(cfg, input), workflow, statuses: SINGLETON_ACTIVE_STATUSES };
    const store = this.deps.store;
    // A COUNT where the store has one, instead of loading every queued run (payloads included).
    const queued = store.countRuns
      ? await store.countRuns(query)
      : (await store.listRuns(query)).length;
    if (queued >= cap) {
      throw new SingletonQueueFullError(workflow, key, depth);
    }
  }

  /**
   * Claim (or confirm) a slot for `run` under its key, atomically in the store: runs already holding
   * a slot keep it, and free slots go to the oldest waiters by `(createdAt, id)`. A denied run is
   * parked `suspended` on a jittered retry timer by the store, in the same critical section — never
   * over a run a concurrent cancel already settled. Holding a slot is durable (a reserved tag), so a
   * holder that sleeps, waits, is recovered on another instance or loses its lease keeps it until it
   * settles terminally.
   */
  async admit(run: WorkflowRun, cfg: SingletonConfig): Promise<boolean> {
    const store = this.deps.store;
    const key = cfg.key(run.input);
    const limit = await resolveSingletonLimit(cfg, key, run.input);
    const wasHolder = run.tags?.includes(SINGLETON_ADMITTED_TAG) === true;
    const admitted = store.tryAdmitSingleton
      ? await this.claim(run, key, limit)
      : await this.admitByScan(run, cfg, limit);
    // The scan fallback marks no holder, so it reports no admission: it cannot tell a new one apart.
    if (admitted && !wasHolder && run.tags?.includes(SINGLETON_ADMITTED_TAG)) {
      // `createdAt` is wall-clock time (not the engine's injectable clock), so the wait is measured on it.
      this.deps.onAdmitted?.(run, key, Math.max(0, Date.now() - run.createdAt.getTime()));
    }
    return admitted;
  }

  /** The atomic claim through the store's {@link StateStore.tryAdmitSingleton}. */
  private async claim(run: WorkflowRun, key: string, limit: number): Promise<boolean> {
    const admit = this.deps.store.tryAdmitSingleton as NonNullable<StateStore['tryAdmitSingleton']>;
    const admitted = await admit.call(
      this.deps.store,
      run.id,
      `${SINGLETON_TAG_PREFIX}${key}`,
      run.workflow,
      limit,
      this.retryWakeAt(),
    );
    if (admitted && !run.tags?.includes(SINGLETON_ADMITTED_TAG)) {
      run.tags = [
        ...(run.tags ?? []).filter((t) => t !== SINGLETON_TRACKED_TAG),
        SINGLETON_ADMITTED_TAG,
      ];
    }
    return admitted;
  }

  /**
   * The pre-atomic admission, kept for a custom store without {@link StateStore.tryAdmitSingleton}
   * so an upgrade doesn't break it: `run` is admitted while it is among the `limit` oldest
   * `running`/`suspended`/`cancelling` runs sharing its key by `(createdAt, id)`. It is a read followed by a
   * decision, not a claim, so replicas can briefly over-admit and a same-millisecond start can
   * displace a holder — hence the one-time warning. A denied run is parked on the retry timer here,
   * conditionally, so a concurrent cancel is not overwritten.
   */
  private async admitByScan(
    run: WorkflowRun,
    cfg: SingletonConfig,
    limit: number,
  ): Promise<boolean> {
    this.warnNonAtomic();
    const inflight = (
      await this.deps.store.listRuns({
        tag: this.tag(cfg, run.input),
        workflow: run.workflow,
        // A `cancelling` holder keeps its slot until its undo has run.
        statuses: ['running', 'suspended', 'cancelling'],
      })
    ).sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime() || a.id.localeCompare(b.id));
    const idx = inflight.findIndex((r) => r.id === run.id);
    if (idx >= 0 && idx < limit) return true;
    await this.deps.store.updateRunIf(run.id, SINGLETON_ACTIVE_STATUSES, {
      status: 'suspended',
      wakeAt: this.retryWakeAt(),
      updatedAt: new Date(),
    });
    return false;
  }

  private warnNonAtomic(): void {
    if (this.warnedNonAtomic) return;
    this.warnedNonAtomic = true;
    console.warn(
      '[adonis-durable] singleton admission is NOT atomic on this state store: it does not implement ' +
        'StateStore.tryAdmitSingleton, so the engine falls back to a scan of running/suspended/cancelling runs. ' +
        'Replicas can briefly admit more than `limit` runs per key, and a same-millisecond start can ' +
        'displace a holder. Implement tryAdmitSingleton (see the exported singletonAdmissionTags / ' +
        'singletonAdmissionDenialPatch helpers and the "Store support" section of the singleton docs) ' +
        'to make admission atomic.',
    );
  }

  /**
   * The queue of `key` now: holders, waiters, the oldest waiter and the limit. One read of the key's
   * active runs. A run created with `startAt` counts as a waiter from its creation.
   */
  async snapshot(
    workflow: string,
    cfg: SingletonConfig,
    key: string,
  ): Promise<SingletonQueueSnapshot> {
    const active = (
      await this.deps.store.listRuns({
        tag: `${SINGLETON_TAG_PREFIX}${key}`,
        workflow,
        statuses: SINGLETON_ACTIVE_STATUSES,
      })
    ).sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime() || a.id.localeCompare(b.id));
    const waiters = active.filter((r) => !r.tags?.includes(SINGLETON_ADMITTED_TAG));
    const oldest = waiters[0];
    const first = active[0];
    let limit: number | undefined;
    if (typeof cfg.limit !== 'function') limit = cfg.limit ?? 1;
    else if (first)
      limit = await resolveSingletonLimit(cfg, key, first.input).catch(() => undefined);
    return {
      workflow,
      key,
      limit,
      holders: active.length - waiters.length,
      waiting: waiters.length,
      oldestWaiting: oldest
        ? {
            runId: oldest.id,
            since: oldest.createdAt,
            waitedMs: Math.max(0, Date.now() - oldest.createdAt.getTime()),
          }
        : undefined,
    };
  }

  /**
   * How many waiters a release wakes: the limit, resolved for the settled run's key from its input. A
   * dynamic limit that throws here wakes one; each woken run re-checks admission itself, and the rest
   * still wake on their retry timers.
   */
  private async wakeCount(
    cfg: SingletonConfig,
    tag: string,
    settled: WorkflowRun,
  ): Promise<number> {
    try {
      return await resolveSingletonLimit(
        cfg,
        tag.slice(SINGLETON_TAG_PREFIX.length),
        settled.input,
      );
    } catch {
      return 1;
    }
  }

  /**
   * Notify-on-release: a singleton run settled (freeing a slot), so dispatch the oldest gated
   * (`suspended` + same tag) waiters now instead of waiting for their ~1s retry timer. Each re-checks
   * admission in the executor and runs only if it actually wins a slot, so FIFO/race-free guarantees
   * hold; the durable timer remains the cross-instance/crash fallback.
   */
  async wakeNext(settled: WorkflowRun): Promise<void> {
    const cfg = this.deps.configFor(settled);
    if (!cfg) return;
    const tag = settled.tags?.find((t) => t.startsWith(SINGLETON_TAG_PREFIX));
    if (!tag) return;
    const gated = (
      await this.deps.store.listRuns({ tag, workflow: settled.workflow, statuses: ['suspended'] })
    )
      // A suspended HOLDER (sleeping, waiting on a signal) is not waiting for a slot — leave it be.
      .filter((r) => !r.tags?.includes(SINGLETON_ADMITTED_TAG))
      .sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime() || a.id.localeCompare(b.id));
    for (const next of gated.slice(0, await this.wakeCount(cfg, tag, settled))) {
      // Make the run due NOW rather than clearing its retry timer. The dispatch below goes through
      // the configured runDispatcher, which may legitimately be a NO-OP (a poll-only deployment
      // where `durable:work` owns every pickup) — clearing `wakeAt` before a no-op dispatch left
      // the gated run `suspended` with NO wake time, unreachable by every poll path, forever
      // (observed in production). A due `wakeAt` keeps the timer poller as the guaranteed pickup;
      // a dispatch+timer double-drive is safe — the run lease admits one executor and the loser's
      // pickup is a cheap no-op.
      await this.deps.store
        .updateRun(next.id, { wakeAt: this.deps.clock(), updatedAt: new Date() })
        .catch(() => undefined);
      this.deps.dispatch(next.id);
    }
  }
}
