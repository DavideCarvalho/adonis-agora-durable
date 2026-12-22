import type { Database } from '@adonisjs/lucid/database';
import { afterEach, describe, expect, it } from 'vitest';
import { WorkflowEngine } from '../../src/engine.js';
import type { EngineEvent, StepCheckpoint, WorkflowRun } from '../../src/interfaces.js';
import { LucidStateStore } from '../../src/stores/lucid.js';
import { startRun } from '../../src/test-helpers.js';
import { dbBackends } from '../support/backends.js';

/**
 * The engine on a store with the optional turn steps (`beginTurn` / `settleTurn`, the bundled Lucid
 * store on every dialect): the run's start is announced once whoever flipped it, a fresh primitive
 * past the history frontier reads nothing, and a namespaced engine never starts another
 * namespace's run on its way to the namespace guard.
 */

class CountingStore extends LucidStateStore {
  checkpointReads = 0;
  override async getCheckpoint(runId: string, seq: number): Promise<StepCheckpoint | null> {
    this.checkpointReads += 1;
    return super.getCheckpoint(runId, seq);
  }
}

const opened: Database[] = [];
afterEach(async () => {
  while (opened.length) await opened.pop()?.manager.closeAll();
});

const until = async (pred: () => Promise<boolean>) => {
  for (let i = 0; i < 500 && !(await pred()); i += 1) await new Promise((r) => setTimeout(r, 5));
};

describe.each(dbBackends({ mysql: true }))('turn steps on $name', ({ makeStoreDb }) => {
  async function setup(namespace?: string) {
    const db = await makeStoreDb();
    opened.push(db);
    const store = new CountingStore(db);
    const engine = new WorkflowEngine({
      store,
      instanceId: 'me',
      reconcileMs: 60_000,
      ...(namespace ? { namespace } : {}),
    });
    const events: EngineEvent[] = [];
    engine.subscribe((e) => events.push(e));
    return { store, engine, events };
  }

  it('announces the start once, and runs the body from the history read with the lease', async () => {
    const { store, engine, events } = await setup();
    engine.register('wf', '1', async (ctx) => {
      const a = await ctx.localStep('a', async () => 1);
      const b = await ctx.waitForSignal<number>('go');
      return a + b;
    });
    expect((await startRun(engine, 'wf', {}, 'r1')).status).toBe('suspended');
    // A fresh signal wait sits past the frontier: no checkpoint read by seq.
    expect(store.checkpointReads).toBe(0);
    await engine.signal('go', 2);
    await until(async () => (await store.getRun('r1'))?.status === 'completed');
    expect((await store.getRun('r1'))?.output).toBe(3);
    expect(events.filter((e) => e.type === 'run.started' && e.runId === 'r1')).toHaveLength(1);
    expect(events.filter((e) => e.type === 'run.completed' && e.runId === 'r1')).toHaveLength(1);
    // The turn's lease is let go of (a lifecycle publish may hold its own, under another owner).
    expect((await store.getRun('r1'))?.lockedBy).not.toBe('me');
    await engine.drain(1000);
  });

  it("a namespaced engine leaves another namespace's pending run pending", async () => {
    const { store, engine } = await setup('x');
    engine.register('wf', '1', async () => 'ran');
    const now = new Date();
    const run: WorkflowRun = {
      id: 'far',
      workflow: 'wf',
      workflowVersion: '1',
      status: 'pending',
      input: {},
      namespace: 'y',
      createdAt: now,
      updatedAt: now,
    };
    await store.createRun(run);
    await engine.resume('far').catch(() => undefined);
    const after = await store.getRun('far');
    expect(after?.status).toBe('pending');
    expect(after?.lockedBy).toBeUndefined();
    await engine.drain(1000);
  });
});
