import type { Database } from '@adonisjs/lucid/database';
import { afterEach, describe, expect, it } from 'vitest';
import { WorkflowEngine } from '../../src/engine.js';
import type {
  RemoteTask,
  RunStatus,
  SettleTurnOptions,
  StepResult,
  Transport,
  TurnSettle,
  WorkflowRun,
} from '../../src/interfaces.js';
import { LucidStateStore } from '../../src/stores/lucid.js';
import { startRun } from '../../src/test-helpers.js';
import { dbBackends } from '../support/backends.js';

/**
 * A turn's suspend on Postgres lets go of the lease and re-checks the positions it waits on in the
 * same statement (`settleTurn`). What the separate re-check guaranteed still holds: a
 * step that settled while the turn held its lease, whose own resume was lost, re-drives the run.
 */

const STEP = 'ext.ping';

class CapturingTransport implements Transport {
  readonly dispatched: RemoteTask[] = [];
  result: ((r: StepResult) => Promise<void>) | undefined;
  async dispatch(task: RemoteTask): Promise<void> {
    this.dispatched.push(task);
  }
  onResult(handler: (r: StepResult) => Promise<void>): void {
    this.result = handler;
  }
  onHeartbeat(): void {}
}

/** Runs `before` ahead of the turn's combined suspend write, and counts the calls. */
class HookedStore extends LucidStateStore {
  // With the step's row in the suspend itself, the step is only sent after it: nothing can settle before.
  override readonly foldsTurnWrites = false;
  before: (() => Promise<void>) | undefined;
  combined = 0;
  override async settleTurn(
    runId: string,
    owner: string,
    expected: RunStatus[],
    patch: Partial<WorkflowRun>,
    opts: SettleTurnOptions,
  ): Promise<TurnSettle> {
    if (opts.release !== 'unlessWakeRequested')
      return super.settleTurn(runId, owner, expected, patch, opts);
    const hook = this.before;
    this.before = undefined;
    await hook?.();
    const done = await super.settleTurn(runId, owner, expected, patch, opts);
    this.combined += 1;
    return done;
  }
}

const opened: Database[] = [];
afterEach(async () => {
  while (opened.length) await opened.pop()?.manager.closeAll();
});

const until = async (pred: () => Promise<boolean>) => {
  for (let i = 0; i < 500 && !(await pred()); i += 1) await new Promise((r) => setTimeout(r, 5));
};

const postgres = dbBackends().filter((b) => b.name === 'postgres');

describe.skipIf(postgres.length === 0).each(postgres)('a suspend on $name', (b) => {
  async function setup() {
    const db = await b.makeStoreDb();
    opened.push(db);
    const store = new HookedStore(db);
    const transport = new CapturingTransport();
    const engine = new WorkflowEngine({
      store,
      transports: [{ id: 't', transport }],
      // No fallback timer: only the re-check can wake a run whose result's resume was lost.
      reconcileMs: 0,
      stickyRuns: 0,
    });
    engine.register('wf', '1', async (ctx) => ctx.step<{ pong: boolean }>(STEP, {}));
    return { store, transport, engine };
  }

  it('releases the lease in the suspend write', async () => {
    const { store, transport, engine } = await setup();
    const result = await startRun(engine, 'wf', {}, 'r1');
    expect(result.status).toBe('suspended');
    expect(transport.dispatched).toHaveLength(1);
    expect(store.combined).toBe(1);
    const run = await store.getRun('r1');
    expect(run?.status).toBe('suspended');
    expect(run?.lockedBy).toBeUndefined();
    await engine.drain(1000);
  });

  it('re-drives a run whose awaited step settled while the turn held the lease', async () => {
    const { store, transport, engine } = await setup();
    // Right before the suspend write, the step settles behind the engine's back: its result is in
    // the store, but nothing resumes the run for it (a resume that was refused, then lost).
    store.before = async () => {
      const task = transport.dispatched[0] as RemoteTask;
      await store.settleCheckpointsIfPending([
        {
          runId: task.runId,
          seq: task.seq,
          status: 'completed',
          output: JSON.parse(JSON.stringify({ pong: true })),
          startedAt: new Date(),
          finishedAt: new Date(),
        },
      ]);
    };
    await startRun(engine, 'wf', {}, 'r1');
    expect(store.combined).toBe(1);
    await until(async () => (await store.getRun('r1'))?.status === 'completed');
    const run = await store.getRun('r1');
    expect(run?.status).toBe('completed');
    expect(run?.output).toEqual({ pong: true });
    await engine.drain(1000);
  });

  it('keeps the lease for a wake asked for during the turn, and runs the turn it asked for', async () => {
    const { store, transport, engine } = await setup();
    store.before = async () => {
      const task = transport.dispatched[0] as RemoteTask;
      await store.settleCheckpointsIfPending([
        {
          runId: task.runId,
          seq: task.seq,
          status: 'completed',
          output: { pong: true },
          startedAt: new Date(),
          finishedAt: new Date(),
        },
      ]);
      // A refused wake on another instance stamped the run.
      await store.updateRun('r1', { wakeRequestedAt: Date.now() });
    };
    await startRun(engine, 'wf', {}, 'r1');
    await until(async () => (await store.getRun('r1'))?.status === 'completed');
    expect((await store.getRun('r1'))?.status).toBe('completed');
    await engine.drain(1000);
  });
});
