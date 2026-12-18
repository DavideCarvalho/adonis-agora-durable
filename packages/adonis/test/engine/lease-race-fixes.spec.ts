import { describe, expect, it } from 'vitest';
import { WorkflowEngine } from '../../src/engine.js';
import type { WorkflowRun } from '../../src/interfaces.js';
import { startRun } from '../../src/test-helpers.js';
import { InMemoryStateStore } from '../../src/testing/in-memory-state-store.js';

/**
 * Lease races around a turn's start (fixes carried back from 2.0):
 * - a refused wake is stamped durably even while the refusing engine drains, and drain waits for it;
 * - a turn's take past a lifecycle publish retries when the publish let go between the refused take
 *   and its read;
 * - an explicit retry runs a run that failed after the retry's first read; an implicit wake does not
 *   run a run another turn finished since it was read (the turn re-reads it under its lease);
 * - an in-process pickup refused by a lifecycle publish waits for it instead of dropping the run.
 */

const LIFECYCLE_OWNER = 'other#lifecycle#1';
const at = new Date('2026-12-01T00:00:00.000Z');
const run = (over: Partial<WorkflowRun> = {}): WorkflowRun => ({
  id: 'r1',
  workflow: 'wf',
  workflowVersion: '1',
  status: 'pending',
  input: {},
  createdAt: at,
  updatedAt: at,
  ...over,
});
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe('lease races around a turn start', () => {
  it('stamps a refused wake durably while draining, and drain waits for the stamp', async () => {
    const store = new InMemoryStateStore();
    const engine = new WorkflowEngine({ store, instanceId: 'me' });
    engine.register('wf', '1', async (ctx) => ctx.waitForSignal<string>('go'));
    await startRun(engine, 'wf', {}, 'r1');
    expect((await store.getRun('r1'))?.status).toBe('suspended');
    // Another instance holds the lease when the signal's wake lands here, while this one drains.
    expect(await store.tryLockRun('r1', 'other', Date.now() + 60_000, Date.now())).toBe(true);
    engine.beginDrain();
    await engine.signal('go', 'payload').catch(() => undefined);
    await engine.drain(2000);
    expect((await store.getRun('r1'))?.wakeRequestedAt).toBeDefined();
  });

  it('takes the lease when the lifecycle publish let go between its refused take and its read', async () => {
    class LetGoStore extends InMemoryStateStore {
      refuseOnce = true;
      override async tryLockRun(
        runId: string,
        owner: string,
        until: number,
        now: number,
      ): Promise<boolean> {
        if (this.refuseOnce && owner === 'me') {
          // Refused by a lifecycle publish that lets go right after.
          this.refuseOnce = false;
          return false;
        }
        return super.tryLockRun(runId, owner, until, now);
      }
    }
    const store = new LetGoStore();
    const engine = new WorkflowEngine({ store, instanceId: 'me' });
    let fail = true;
    engine.register('wf', '1', async (ctx) =>
      ctx.localStep('s', async () => {
        if (fail) throw new Error('boom');
        return 'ok';
      }),
    );
    store.refuseOnce = false;
    await startRun(engine, 'wf', {}, 'r1');
    expect((await store.getRun('r1'))?.status).toBe('failed');
    await engine.drain(1000);
    fail = false;
    store.refuseOnce = true;
    const retried = await engine.resume('r1');
    expect(retried.status).toBe('completed');
  });

  it('runs a failed run on an explicit retry whose first read predates the failure', async () => {
    // The default store (no fused turn steps): the stale read is the turn's own first read.
    class StaleReadStore extends InMemoryStateStore {
      constructor() {
        super({ roundTripMethods: false });
      }
      stale: WorkflowRun | undefined;
      override async getRun(runId: string): Promise<WorkflowRun | null> {
        const s = this.stale;
        if (s && runId === s.id) {
          this.stale = undefined;
          return { ...s };
        }
        return super.getRun(runId);
      }
    }
    const store = new StaleReadStore();
    const engine = new WorkflowEngine({ store, instanceId: 'me' });
    engine.register('wf', '1', async (ctx) => ctx.localStep('s', async () => 'ok'));
    await store.createRun(run({ status: 'failed', error: { message: 'boom' } }));
    // The retry's first read is from before the failure.
    store.stale = run({ status: 'suspended' });
    const retried = await engine.resume('r1');
    expect(retried.status).toBe('completed');
  });

  it('reports, not runs, a run another turn finished since an implicit wake read it', async () => {
    // The default store (no fused turn steps): the stale read is the turn's own first read.
    class StaleReadStore extends InMemoryStateStore {
      constructor() {
        super({ roundTripMethods: false });
      }
      stale: WorkflowRun | undefined;
      override async getRun(runId: string): Promise<WorkflowRun | null> {
        const s = this.stale;
        if (s && runId === s.id) {
          this.stale = undefined;
          return { ...s };
        }
        return super.getRun(runId);
      }
    }
    const store = new StaleReadStore();
    const engine = new WorkflowEngine({ store, instanceId: 'me' });
    let ran = 0;
    engine.register('wf', '1', async (ctx) => {
      ran += 1;
      return ctx.waitForSignal('go');
    });
    await store.createRun(run({ status: 'completed', output: 'done' }));
    store.stale = run({ status: 'suspended' });
    // Driven through the implicit path a timer or a delivered signal uses.
    const result = await (
      engine as unknown as { resumeImplicit(id: string): Promise<{ status: string }> }
    ).resumeImplicit('r1');
    expect(result.status).toBe('completed');
    expect(ran).toBe(0);
    expect((await store.getRun('r1'))?.lockedBy).toBeUndefined();
  });

  it('an in-process pickup refused by a lifecycle publish waits for it instead of dropping the run', async () => {
    const store = new InMemoryStateStore();
    const engine = new WorkflowEngine({ store, instanceId: 'me' });
    engine.register('wf', '1', async (ctx) => ctx.localStep('s', async () => 'ok'));
    await store.createRun(run());
    expect(await store.tryLockRun('r1', LIFECYCLE_OWNER, Date.now() + 60_000, Date.now())).toBe(
      true,
    );
    setTimeout(() => {
      void store.releaseRunLock('r1', LIFECYCLE_OWNER);
    }, 60);
    const result = await engine.runOne('r1');
    expect(result?.status).toBe('completed');
    await sleep(0);
    await engine.drain(1000);
  });
});
