import { afterEach, beforeEach, describe, expect, it, type MockInstance, vi } from 'vitest';
import { attachLiveness, filterStale } from '../../src/commands/runs.js';
import { dispatchKeyOf } from '../../src/dispatch-key.js';
import { DEFAULT_LOST_STEP_RECOVERY_MS, WorkflowEngine } from '../../src/engine.js';
import type {
  DispatchPresence,
  DispatchProbe,
  GroupHealth,
  Heartbeat,
  RemoteTask,
  StateStore,
  StepResult,
  Transport,
} from '../../src/interfaces.js';
import { runSchedules, type ScheduledWorkflow } from '../../src/scheduler.js';
import { LucidStateStore } from '../../src/stores/lucid.js';
import { startRun } from '../../src/test-helpers.js';
import { InMemoryStateStore } from '../../src/testing/in-memory-state-store.js';
import { dbBackends } from '../support/backends.js';

/**
 * The evidence-gated lost-step recovery (`lostStepRecoveryMs`, on by default). The production
 * incident it answers: Redis hit `maxmemory` and lost the in-flight BullMQ jobs of three scheduled
 * runs; each stayed `suspended` on a `pending` step for 12 days, and `overlap: 'skip'` skipped every
 * later fire, because nothing re-dispatched a step whose job was gone.
 *
 * A broker fake stands in for the transport: it records each dispatch as a job keyed like BullMQ's
 * (the dispatch key), answers `inspectDispatch` from those jobs, and reports a registry of live
 * workers through `groupHealth`. The test plays the worker: pickup and liveness beats, results.
 */

const STEP = 'jobs.publish';
const MIN = 60_000;

/** A worker in the fake registry: does it send automatic liveness beats? */
interface FakeWorker {
  stepLiveness: boolean;
}

class FakeBroker implements Transport {
  readonly dispatched: RemoteTask[] = [];
  /** Jobs by dispatch key. `gone` = evicted / removed: the broker no longer has it. */
  readonly jobs = new Map<string, { task: RemoteTask; state: 'waiting' | 'active' | 'gone' }>();
  /** The live worker registry (heartbeat keys). */
  readonly workers = new Map<string, FakeWorker>();
  inspections = 0;
  private resultHandlers: Array<(r: StepResult) => Promise<void>> = [];
  private heartbeatHandlers: Array<(b: Heartbeat) => Promise<void>> = [];

  async dispatch(task: RemoteTask): Promise<void> {
    this.dispatched.push(task);
    const key = dispatchKeyOf(task);
    if (key) this.jobs.set(key, { task, state: 'waiting' });
  }
  onResult(handler: (r: StepResult) => Promise<void>): void {
    this.resultHandlers.push(handler);
  }
  onHeartbeat(handler: (b: Heartbeat) => Promise<void>): void {
    this.heartbeatHandlers.push(handler);
  }
  async groupHealth(group: string): Promise<GroupHealth> {
    return {
      group,
      depth: 0,
      liveWorkers: [...this.workers].map(([instanceId, w]) => ({
        group,
        instanceId,
        lastBeatAt: Date.now(),
        status: {
          concurrency: { mode: 'fixed' as const, limit: 1 },
          inFlight: 0,
          ...(w.stepLiveness ? { stepLiveness: true } : {}),
        },
      })),
    };
  }
  async inspectDispatch(probe: DispatchProbe): Promise<DispatchPresence> {
    this.inspections += 1;
    const job = this.jobs.get(probe.key);
    if (!job || job.state === 'gone') {
      return { state: 'gone', detail: `job of ${probe.stepId} is no longer in the broker` };
    }
    return { state: 'held', detail: `job of ${probe.stepId} is ${job.state}` };
  }

  // --- the worker's side, played by the test ---
  /** The worker claims the job and sends its pickup beat. */
  async pickup(task: RemoteTask, at: number): Promise<void> {
    const key = dispatchKeyOf(task);
    const job = key ? this.jobs.get(key) : undefined;
    if (job) job.state = 'active';
    await this.beat(task, at, false);
  }
  async beat(task: RemoteTask, at: number, liveness = true, progress?: unknown): Promise<void> {
    const beat: Heartbeat = {
      runId: task.runId,
      seq: task.seq,
      stepId: task.stepId,
      group: task.group,
      at,
      ...(liveness ? { liveness: true } : {}),
      ...(progress !== undefined ? { progress } : {}),
    };
    for (const h of this.heartbeatHandlers) await h(beat);
  }
  /** The broker loses the job (an eviction, a flush). */
  lose(task: RemoteTask): void {
    const key = dispatchKeyOf(task);
    const job = key ? this.jobs.get(key) : undefined;
    if (job) job.state = 'gone';
  }
  async complete(task: RemoteTask, output: unknown): Promise<void> {
    const key = dispatchKeyOf(task);
    if (key) this.jobs.delete(key);
    const result: StepResult = {
      runId: task.runId,
      seq: task.seq,
      stepId: task.stepId,
      status: 'completed',
      output,
    };
    // A result reaches ONE engine (a point-to-point results queue).
    await this.resultHandlers[0]?.(result);
  }
}

async function waitFor(check: () => Promise<boolean>, timeoutMs = 5_000): Promise<void> {
  // `performance.now()`: the scenario fakes `Date`.
  const until = performance.now() + timeoutMs;
  while (performance.now() < until) {
    if (await check()) return;
    await new Promise((r) => setTimeout(r, 5));
  }
  throw new Error('timed out waiting for the condition');
}

const parked = async (store: StateStore, runId: string) => {
  const run = await store.getRun(runId);
  return run?.status === 'suspended' && run.lockedBy == null;
};

type StoreFactory = () => Promise<{ store: StateStore; close: () => Promise<void> }>;

const stores: Array<{ name: string; makeStore: StoreFactory }> = [
  {
    name: 'InMemoryStateStore',
    makeStore: async () => ({ store: new InMemoryStateStore(), close: async () => {} }),
  },
  ...dbBackends().map(({ name, makeStoreDb }) => ({
    name: `LucidStateStore on ${name}`,
    makeStore: async () => {
      const db = await makeStoreDb();
      return { store: new LucidStateStore(db), close: () => db.manager.closeAll() };
    },
  })),
];

/** A scenario: a fake clock, a broker, a store, and engines built on them (drained at the end). */
async function scenario<T>(
  makeStore: StoreFactory,
  body: (h: {
    store: StateStore;
    broker: FakeBroker;
    clock: { now: number };
    engine: (opts?: Partial<ConstructorParameters<typeof WorkflowEngine>[0]>) => WorkflowEngine;
  }) => Promise<T>,
): Promise<T> {
  const { store, close } = await makeStore();
  const broker = new FakeBroker();
  // The wall clock, faked: step stamps (`enqueuedAt`, a beat's `at`) are wall-clock dates, and the
  // engine's clock is the default `Date.now`, so the whole scenario moves on one time line.
  vi.useFakeTimers({ toFake: ['Date'] });
  vi.setSystemTime(1_000_000);
  const clock = {
    get now() {
      return Date.now();
    },
    set now(at: number) {
      vi.setSystemTime(at);
    },
  };
  const engines: WorkflowEngine[] = [];
  try {
    return await body({
      store,
      broker,
      clock,
      engine: (opts = {}) => {
        const e = new WorkflowEngine({
          store,
          transports: [{ id: 't', transport: broker }],
          reconcileMs: MIN,
          heartbeatPersistThrottleMs: 0,
          stalledAfterMs: 15 * MIN,
          ...opts,
        });
        e.register('publish', '1', async (ctx) => ctx.step(STEP, { batch: 1 }));
        engines.push(e);
        return e;
      },
    });
  } finally {
    await Promise.all(engines.map((e) => e.drain()));
    await close();
    vi.useRealTimers();
  }
}

/** Advance the fake clock to `at` and run the timer pass the worker loop runs every tick. */
async function tickAt(
  engines: WorkflowEngine[],
  clock: { now: number },
  at: number,
  store: StateStore,
  runId: string,
): Promise<void> {
  clock.now = at;
  await Promise.all(engines.map((e) => e.resumeDueTimers(at)));
  await waitFor(async () => {
    const run = await store.getRun(runId);
    return run?.status === 'completed' || (await parked(store, runId));
  });
}

let warn: MockInstance<typeof console.warn>;
beforeEach(() => {
  warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
});
afterEach(() => {
  warn.mockRestore();
});

const warnings = () => warn.mock.calls.map((c) => String(c[0]));

describe('lost-step recovery (evidence-gated, on by default)', () => {
  it('defaults to a 10-minute window and asks workers for liveness beats', async () => {
    await scenario(stores[0]!.makeStore, async ({ store, broker, engine }) => {
      const e = engine();
      expect(e.lostStepRecovery).toEqual({
        mode: 'evidence',
        windowMs: DEFAULT_LOST_STEP_RECOVERY_MS,
        max: 10,
      });
      await startRun(e, 'publish', {}, 'run1');
      await waitFor(async () => broker.dispatched.length === 1 && (await parked(store, 'run1')));
      expect(broker.dispatched[0]?.livenessBeatMs).toBe(15_000);
    });
  });

  it('`lostStepRecoveryMs: 0` turns it off: no liveness beats asked, nothing re-dispatched', async () => {
    await scenario(stores[0]!.makeStore, async ({ store, broker, clock, engine }) => {
      const e = engine({ lostStepRecoveryMs: 0 });
      expect(e.lostStepRecovery.mode).toBe('off');
      await startRun(e, 'publish', {}, 'run1');
      await waitFor(async () => broker.dispatched.length === 1 && (await parked(store, 'run1')));
      const task = broker.dispatched[0]!;
      expect(task.livenessBeatMs).toBeUndefined();
      broker.lose(task);
      for (let t = 1; t <= 30; t += 5) await tickAt([e], clock, 1_000_000 + t * MIN, store, 'run1');
      expect(broker.dispatched).toHaveLength(1);
      expect(broker.inspections).toBe(0);
    });
  });

  for (const { name, makeStore } of stores) {
    describe(name, () => {
      it('a worker killed mid-step: its registry entry expires, the step is re-dispatched once after the window, and the run completes', async () => {
        await scenario(makeStore, async ({ store, broker, clock, engine }) => {
          const e = engine();
          broker.workers.set('w1', { stepLiveness: true });
          await startRun(e, 'publish', {}, 'run1');
          await waitFor(
            async () => broker.dispatched.length === 1 && (await parked(store, 'run1')),
          );
          const first = broker.dispatched[0]!;
          await broker.pickup(first, clock.now + 1000);
          await broker.beat(first, clock.now + 15_000);
          // The worker dies: its registry entry expires, and its job goes with it.
          broker.workers.delete('w1');
          broker.lose(first);
          const t0 = clock.now;
          // Inside the window: silence alone is not enough.
          await tickAt([e], clock, t0 + 5 * MIN, store, 'run1');
          expect(broker.dispatched).toHaveLength(1);
          // A fresh worker comes up; past the window the step is re-dispatched, once.
          broker.workers.set('w2', { stepLiveness: true });
          await tickAt([e], clock, t0 + 11 * MIN, store, 'run1');
          expect(broker.dispatched).toHaveLength(2);
          const second = broker.dispatched[1]!;
          expect(second).toMatchObject({ stepId: first.stepId, seq: first.seq, attempt: 2 });
          expect(dispatchKeyOf(second)).not.toBe(dispatchKeyOf(first));
          await tickAt([e], clock, t0 + 13 * MIN, store, 'run1');
          expect(broker.dispatched).toHaveLength(2);
          const cp = await store.getCheckpoint('run1', first.seq);
          expect(cp).toMatchObject({ status: 'pending', attempts: 2 });
          expect(cp?.events?.at(-1)?.message).toMatch(/re-dispatched after a lost dispatch/);
          await broker.complete(second, { published: 3 });
          await waitFor(async () => (await store.getRun('run1'))?.status === 'completed');
          expect((await store.getRun('run1'))?.output).toEqual({ published: 3 });
          const log = warnings().find((w) => w.includes('recovered lost step'));
          expect(log).toContain('run1');
          expect(log).toContain(STEP);
          expect(log).toMatch(/no heartbeat for 1\dm/);
          expect(log).toContain('broker: job of run1:0 is no longer in the broker');
        });
      });

      it('a step whose worker keeps sending liveness beats is never re-dispatched, however long it runs — even with its job lost', async () => {
        await scenario(makeStore, async ({ store, broker, clock, engine }) => {
          const e = engine();
          broker.workers.set('w1', { stepLiveness: true });
          await startRun(e, 'publish', {}, 'run1');
          await waitFor(
            async () => broker.dispatched.length === 1 && (await parked(store, 'run1')),
          );
          const task = broker.dispatched[0]!;
          const t0 = clock.now;
          await broker.pickup(task, t0 + 1000);
          await broker.beat(task, t0 + 2000, false, { done: 1, total: 9 });
          // The alive worker's job is evicted: it still runs the step and still beats.
          broker.lose(task);
          for (let m = 1; m <= 45; m += 1) {
            clock.now = t0 + m * MIN;
            await broker.beat(task, clock.now);
            if (m % 5 === 0) await tickAt([e], clock, clock.now, store, 'run1');
          }
          expect(broker.dispatched).toHaveLength(1);
          // A pure liveness beat never erases the handler's last progress.
          const cp = await store.getCheckpoint('run1', task.seq);
          expect(cp?.heartbeatProgress).toEqual({ done: 1, total: 9 });
          expect(cp?.lastHeartbeatAt?.getTime()).toBeGreaterThan(t0 + 40 * MIN);
          // Its result lands as usual and completes the run.
          await broker.complete(task, 'done');
          await waitFor(async () => (await store.getRun('run1'))?.status === 'completed');
          expect(broker.dispatched).toHaveLength(1);
        });
      });

      it('a silent step whose job the broker still holds is not re-dispatched (queued behind a backlog, or a stalled job BullMQ itself recovers)', async () => {
        await scenario(makeStore, async ({ store, broker, clock, engine }) => {
          const e = engine();
          broker.workers.set('w1', { stepLiveness: true });
          await startRun(e, 'publish', {}, 'run1');
          await waitFor(
            async () => broker.dispatched.length === 1 && (await parked(store, 'run1')),
          );
          const t0 = clock.now;
          for (let m = 10; m <= 60; m += 10) {
            await tickAt([e], clock, t0 + m * MIN, store, 'run1');
          }
          expect(broker.dispatched).toHaveLength(1);
          expect(broker.inspections).toBeGreaterThan(0);
          expect(warnings().filter((w) => w.includes('is silent'))).toEqual([]);
        });
      });

      it('an older worker that sends no liveness beats: not re-dispatched, but reported stale', async () => {
        await scenario(makeStore, async ({ store, broker, clock, engine }) => {
          const e = engine();
          broker.workers.set('old-1', { stepLiveness: false });
          broker.workers.set('new-1', { stepLiveness: true });
          await startRun(e, 'publish', {}, 'run1');
          await waitFor(
            async () => broker.dispatched.length === 1 && (await parked(store, 'run1')),
          );
          const task = broker.dispatched[0]!;
          const t0 = clock.now;
          await broker.pickup(task, t0 + 1000);
          broker.lose(task);
          for (let m = 10; m <= 40; m += 10) {
            await tickAt([e], clock, t0 + m * MIN, store, 'run1');
          }
          expect(broker.dispatched).toHaveLength(1);
          // Nothing proves nobody runs it: the older worker may be, silently. Logged once, with why.
          const skips = warnings().filter((w) => w.includes('is not re-dispatched'));
          expect(skips).toHaveLength(1);
          expect(skips[0]).toContain('old-1');
          expect(skips[0]).toContain('durable:runs --stale');
          // …and surfaced by `durable:runs --stale`, as before.
          const run = await store.getRun('run1');
          const stale = filterStale(await attachLiveness(store, [run!], t0 + 40 * MIN));
          expect(stale.map((s) => [s.run.id, s.stalePending?.seq])).toEqual([['run1', task.seq]]);
        });
      });

      it('two engine replicas: one re-dispatch', async () => {
        await scenario(makeStore, async ({ store, broker, clock, engine }) => {
          const a = engine();
          const b = engine();
          broker.workers.set('w1', { stepLiveness: true });
          await startRun(a, 'publish', {}, 'run1');
          await waitFor(
            async () => broker.dispatched.length === 1 && (await parked(store, 'run1')),
          );
          // Seconds after the send, in real time this clock skips: the send is known to have happened, so
          // whichever replica looks first finds a lost step, not one that was never sent.
          await (a as unknown as { confirmSends(ms: number): Promise<void> }).confirmSends(0);
          const first = broker.dispatched[0]!;
          broker.lose(first);
          const t0 = clock.now;
          for (let m = 11; m <= 31; m += 5) {
            await tickAt([a, b], clock, t0 + m * MIN, store, 'run1');
          }
          expect(broker.dispatched).toHaveLength(2);
          expect(broker.dispatched[1]?.attempt).toBe(2);
          expect(warnings().filter((w) => w.includes('recovered lost step'))).toHaveLength(1);
        });
      });

      it('a late result from the lost attempt is dropped', async () => {
        await scenario(makeStore, async ({ store, broker, clock, engine }) => {
          const e = engine();
          broker.workers.set('w1', { stepLiveness: true });
          await startRun(e, 'publish', {}, 'run1');
          await waitFor(
            async () => broker.dispatched.length === 1 && (await parked(store, 'run1')),
          );
          const first = broker.dispatched[0]!;
          broker.lose(first);
          await tickAt([e], clock, clock.now + 11 * MIN, store, 'run1');
          expect(broker.dispatched).toHaveLength(2);
          const second = broker.dispatched[1]!;
          await broker.complete(second, 'from attempt 2');
          await waitFor(async () => (await store.getRun('run1'))?.status === 'completed');
          // The "lost" attempt was alive after all, and its result shows up late.
          await broker.complete(first, 'from attempt 1');
          await new Promise((r) => setTimeout(r, 50));
          expect((await store.getRun('run1'))?.output).toBe('from attempt 2');
          expect((await store.getCheckpoint('run1', first.seq))?.output).toBe('from attempt 2');
          expect(broker.dispatched).toHaveLength(2);
        });
      });

      it("an `overlap: 'skip'` schedule fires again once the recovered run completes", async () => {
        await scenario(makeStore, async ({ store, broker, clock, engine }) => {
          const e = engine();
          broker.workers.set('w1', { stepLiveness: true });
          const sched: ScheduledWorkflow[] = [
            { key: 'pub', workflow: 'publish', everyMs: 5 * MIN, overlap: 'skip' },
          ];
          const t0 = 1_200_000;
          clock.now = t0;
          const [firstRun] = await runSchedules(e, sched, t0);
          expect(firstRun).toBeDefined();
          await waitFor(
            async () => broker.dispatched.length === 1 && (await parked(store, firstRun!)),
          );
          broker.lose(broker.dispatched[0]!);
          // The incident: every later fire is skipped while the run sits on its lost step.
          clock.now = t0 + 5 * MIN;
          expect(await runSchedules(e, sched, clock.now)).toEqual([]);
          // The recovery re-dispatches it; the worker runs it and the run completes.
          await tickAt([e], clock, t0 + 11 * MIN, store, firstRun!);
          expect(broker.dispatched).toHaveLength(2);
          await broker.complete(broker.dispatched[1]!, 'ok');
          await waitFor(async () => (await store.getRun(firstRun!))?.status === 'completed');
          // The next fire runs.
          clock.now = t0 + 15 * MIN;
          const next = await runSchedules(e, sched, clock.now);
          expect(next).toHaveLength(1);
          await waitFor(async () => broker.dispatched.length === 3);
        });
      });
    });
  }

  it('waits out a boot grace before acting, so a result still queued from an outage is consumed first', async () => {
    await scenario(stores[0]!.makeStore, async ({ store, broker, clock, engine }) => {
      const first = engine();
      broker.workers.set('w1', { stepLiveness: true });
      await startRun(first, 'publish', {}, 'run1');
      await waitFor(async () => broker.dispatched.length === 1 && (await parked(store, 'run1')));
      broker.lose(broker.dispatched[0]!);
      await first.drain();
      // Every engine was down for 30 minutes; a new one boots.
      clock.now += 30 * MIN;
      const booted = engine();
      await tickAt([booted], clock, clock.now + 1000, store, 'run1');
      expect(broker.dispatched).toHaveLength(1);
      await tickAt([booted], clock, clock.now + 2 * MIN, store, 'run1');
      expect(broker.dispatched).toHaveLength(2);
    });
  });

  it('a transport that cannot inspect its jobs gives no evidence: the step is only reported', async () => {
    await scenario(stores[0]!.makeStore, async ({ store, broker, clock, engine }) => {
      (broker as { inspectDispatch?: unknown }).inspectDispatch = undefined;
      const e = engine();
      broker.workers.set('w1', { stepLiveness: true });
      await startRun(e, 'publish', {}, 'run1');
      await waitFor(async () => broker.dispatched.length === 1 && (await parked(store, 'run1')));
      await tickAt([e], clock, clock.now + 20 * MIN, store, 'run1');
      expect(broker.dispatched).toHaveLength(1);
      expect(warnings().find((w) => w.includes('is not re-dispatched'))).toContain(
        'cannot inspect its jobs',
      );
    });
  });

  it('gives up after `remoteRedispatchMax` re-dispatches: the step fails `remote_step_lost`', async () => {
    await scenario(stores[0]!.makeStore, async ({ store, broker, clock, engine }) => {
      const e = engine({ remoteRedispatchMax: 2 });
      broker.workers.set('w1', { stepLiveness: true });
      await startRun(e, 'publish', {}, 'run1');
      await waitFor(async () => broker.dispatched.length === 1 && (await parked(store, 'run1')));
      broker.lose(broker.dispatched[0]!);
      await tickAt([e], clock, clock.now + 11 * MIN, store, 'run1');
      expect(broker.dispatched).toHaveLength(2);
      broker.lose(broker.dispatched[1]!);
      clock.now += 11 * MIN;
      await e.resumeDueTimers(clock.now);
      await waitFor(async () => (await store.getRun('run1'))?.status === 'failed');
      expect((await store.getRun('run1'))?.error?.message).toMatch(/lost/);
      expect(broker.dispatched).toHaveLength(2);
    });
  });

  it('`remoteRedispatchMs` replaces it: silence alone re-dispatches, and liveness beats renew that lease', async () => {
    await scenario(stores[0]!.makeStore, async ({ store, broker, clock, engine }) => {
      const e = engine({ remoteRedispatchMs: 5 * MIN });
      expect(e.lostStepRecovery).toEqual({ mode: 'lease', windowMs: 5 * MIN, max: 10 });
      await startRun(e, 'publish', {}, 'run1');
      await waitFor(async () => broker.dispatched.length === 1 && (await parked(store, 'run1')));
      const task = broker.dispatched[0]!;
      expect(task.livenessBeatMs).toBe(7_500);
      const t0 = clock.now;
      // Beating: the lease is renewed and nothing is re-dispatched past it.
      for (let m = 1; m <= 12; m += 1) {
        clock.now = t0 + m * MIN;
        await broker.beat(task, clock.now);
        await tickAt([e], clock, clock.now, store, 'run1');
      }
      expect(broker.dispatched).toHaveLength(1);
      expect(broker.inspections).toBe(0);
    });
  });
});
