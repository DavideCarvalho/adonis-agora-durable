import { WorkflowEngine } from '../../src/engine.js';
import type { StepCheckpoint } from '../../src/interfaces.js';
import { InMemoryStateStore } from '../../src/testing/in-memory-state-store.js';

/**
 * In-flight visibility for local steps: the body's start is announced (`step.started`) and — unless
 * `trackStepStart` is off — checkpointed as `running`, so a long step shows up in the dashboard the
 * moment it begins rather than only on completion.
 */
describe('WorkflowEngine — local step start visibility', () => {
  it('persists a `running` checkpoint and emits `step.started` while the body is in flight', async () => {
    const store = new InMemoryStateStore();
    const engine = new WorkflowEngine({ store, trackStepStart: true });

    let release = () => {};
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const started: string[] = [];
    engine.subscribe((event) => {
      if (event.type === 'step.started') started.push(event.name ?? '');
    });

    engine.register('wf', '1', async (ctx) => {
      await ctx.localStep('slow', async () => {
        await gate;
        return 1;
      });
      return 'ok';
    });

    await engine.start('wf', {}, 'run1');

    // Body is parked on the gate — the step is mid-flight, not finished.
    await vi.waitFor(async () => {
      expect((await store.getCheckpoint('run1', 0))?.status).toBe('running');
    });
    expect(started).toEqual(['slow']);

    release();
    await engine.waitForRun('run1');

    // The terminal write overwrites the `running` placeholder.
    expect((await store.getCheckpoint('run1', 0))?.status).toBe('completed');
  });

  it('still emits `step.started` but writes no checkpoint when `trackStepStart` is off', async () => {
    const store = new InMemoryStateStore();
    const engine = new WorkflowEngine({ store, trackStepStart: false });

    let release = () => {};
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const started: string[] = [];
    engine.subscribe((event) => {
      if (event.type === 'step.started') started.push(event.name ?? '');
    });

    engine.register('wf', '1', async (ctx) => {
      await ctx.localStep('slow', async () => {
        await gate;
        return 1;
      });
      return 'ok';
    });

    await engine.start('wf', {}, 'run1');

    // The live event fires (the SSE view still sees the start)...
    await vi.waitFor(() => {
      expect(started).toEqual(['slow']);
    });
    // ...but with persistence off there's no in-flight checkpoint to find.
    expect(await store.getCheckpoint('run1', 0)).toBeNull();

    release();
    await engine.waitForRun('run1');

    expect((await store.getCheckpoint('run1', 0))?.status).toBe('completed');
  });

  it('with `{ afterMs }` writes the `running` marker only for a step still running after `afterMs`', async () => {
    const store = new InMemoryStateStore();
    const engine = new WorkflowEngine({ store, trackStepStart: { afterMs: 30 } });
    const writes: string[] = [];
    const save = store.saveCheckpoint.bind(store);
    store.saveCheckpoint = async (cp) => {
      writes.push(`${cp.seq}:${cp.status}`);
      return save(cp);
    };
    const insert = store.insertCheckpointIfAbsent?.bind(store);
    if (insert) {
      Object.defineProperty(store, 'insertCheckpointIfAbsent', {
        value: async (cp: StepCheckpoint) => {
          writes.push(`${cp.seq}:${cp.status}`);
          return insert(cp);
        },
      });
    }
    let release = () => {};
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    engine.register('wf', '1', async (ctx) => {
      await ctx.localStep('fast', async () => 1);
      await ctx.localStep('slow', async () => {
        await gate;
        return 2;
      });
      return 'ok';
    });
    await engine.start('wf', {}, 'run1');
    // The slow step shows up as `running` once it has run for `afterMs`.
    await vi.waitFor(async () => {
      expect((await store.getCheckpoint('run1', 1))?.status).toBe('running');
    });
    release();
    await engine.waitForRun('run1');
    expect((await store.getCheckpoint('run1', 1))?.status).toBe('completed');
    // The fast step wrote one checkpoint, the slow one its marker and then its outcome.
    expect(writes).toEqual(['0:completed', '1:running', '1:completed']);
  });

  it('a marker whose timer fires late never overwrites the settled checkpoint', async () => {
    const store = new InMemoryStateStore();
    const engine = new WorkflowEngine({ store, trackStepStart: { afterMs: 5 } });
    engine.register('wf', '1', async (ctx) => {
      await ctx.localStep('s', async () => {
        await new Promise((r) => setTimeout(r, 15));
        return 1;
      });
      return 'ok';
    });
    await engine.start('wf', {}, 'run1');
    await engine.waitForRun('run1');
    await new Promise((r) => setTimeout(r, 20));
    expect((await store.getCheckpoint('run1', 0))?.status).toBe('completed');
  });

  it('keeps the marker before every step by default (trackStepStart omitted)', async () => {
    const store = new InMemoryStateStore();
    const engine = new WorkflowEngine({ store });
    const writes: string[] = [];
    const save = store.saveCheckpoint.bind(store);
    store.saveCheckpoint = async (cp) => {
      writes.push(`${cp.seq}:${cp.status}`);
      return save(cp);
    };
    engine.register('wf', '1', async (ctx) => ctx.localStep('fast', async () => 1));
    await engine.start('wf', {}, 'run1');
    await engine.waitForRun('run1');
    expect(writes).toEqual(['0:running', '0:completed']);
  });

  it('rejects a negative afterMs', () => {
    expect(
      () =>
        new WorkflowEngine({ store: new InMemoryStateStore(), trackStepStart: { afterMs: -1 } }),
    ).toThrow(/afterMs/);
  });
});
