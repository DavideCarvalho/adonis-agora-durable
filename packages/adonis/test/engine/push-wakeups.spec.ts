import { describe, expect, it } from 'vitest';
import { runWorkerLoop } from '../../src/commands/worker.js';
import { WorkflowEngine } from '../../src/engine.js';
import type { WakeBus } from '../../src/interfaces.js';
import { InMemoryStateStore } from '../../src/testing/in-memory-state-store.js';

const quiet = { info: () => {}, error: () => {} };

async function until(cond: () => boolean | Promise<boolean>, ms = 3_000): Promise<number> {
  const t0 = Date.now();
  while (!(await cond())) {
    if (Date.now() - t0 > ms) throw new Error('condition not met');
    await new Promise((r) => setTimeout(r, 2));
  }
  return Date.now() - t0;
}

/** An in-process {@link WakeBus} whose delivery a test can drop or duplicate. */
class TestBus implements WakeBus {
  readonly listeners = new Set<(runId: string | undefined) => void>();
  copies = 1;
  published: string[] = [];
  async publish(runId: string): Promise<void> {
    this.published.push(runId);
    for (let i = 0; i < this.copies; i += 1) for (const fn of this.listeners) fn(runId);
  }
  subscribe(listener: (runId: string | undefined) => void): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }
  async close(): Promise<void> {
    this.listeners.clear();
  }
}

describe('in-process timer wakes', () => {
  it('resumes a sleep when it is due, without a timer poll, and runs each step once', async () => {
    const store = new InMemoryStateStore();
    const engine = new WorkflowEngine({ store, reconcileMs: 60_000 });
    let ran = 0;
    engine.register('napper', '1', async (ctx) => {
      await ctx.localStep('before', async () => {
        ran += 1;
      });
      await ctx.sleep(30);
      return 'woke';
    });
    await engine.start('napper', {}, 'n1');
    // No worker loop and no resumeDueTimers: only the armed wake can resume it.
    const waited = await until(async () => (await store.getRun('n1'))?.status === 'completed');
    expect(waited).toBeLessThan(1_000);
    // A duplicate wake (the poll firing too) finds it finished: nothing runs again.
    await engine.resumeDueTimers(Date.now() + 60_000);
    expect(ran).toBe(1);
    expect((await store.getRun('n1'))?.output).toBe('woke');
    await engine.drain();
  });

  it('a wake racing the timer poll resumes the run once', async () => {
    const store = new InMemoryStateStore();
    const engine = new WorkflowEngine({ store, reconcileMs: 60_000 });
    let after = 0;
    engine.register('napper', '1', async (ctx) => {
      await ctx.sleep(20);
      await ctx.localStep('after', async () => {
        after += 1;
      });
      return 'ok';
    });
    await engine.start('napper', {}, 'n2');
    await until(async () => (await store.getRun('n2'))?.status === 'suspended');
    await new Promise((r) => setTimeout(r, 20));
    // The poll and the armed wake land together.
    await Promise.all([engine.resumeDueTimers(), engine.resumeDueTimers()]);
    await until(async () => (await store.getRun('n2'))?.status === 'completed');
    await new Promise((r) => setTimeout(r, 30));
    expect(after).toBe(1);
    await engine.drain();
  });

  it('timerWakeHorizonMs: 0 leaves timers to the poll', async () => {
    const store = new InMemoryStateStore();
    const engine = new WorkflowEngine({ store, reconcileMs: 60_000, timerWakeHorizonMs: 0 });
    engine.register('napper', '1', async (ctx) => {
      await ctx.sleep(10);
      return 'ok';
    });
    await engine.start('napper', {}, 'n3');
    await until(async () => (await store.getRun('n3'))?.status === 'suspended');
    await new Promise((r) => setTimeout(r, 60));
    expect((await store.getRun('n3'))?.status).toBe('suspended');
    await engine.resumeDueTimers();
    await until(async () => (await store.getRun('n3'))?.status === 'completed');
    await engine.drain();
  });

  it('a run that finishes early disarms its wake', async () => {
    const store = new InMemoryStateStore();
    const engine = new WorkflowEngine({ store, reconcileMs: 60_000 });
    engine.register('waiter', '1', async (ctx) => {
      // A bounded wait arms a wake for its deadline; the signal ends the run first.
      return ctx.waitForSignal<string>('go:w1', { timeoutMs: 80 });
    });
    await engine.start('waiter', {}, 'w1');
    await until(async () => (await store.getRun('w1'))?.status === 'suspended');
    await engine.signal('go:w1', 'now');
    await until(async () => (await store.getRun('w1'))?.status === 'completed');
    let turns = 0;
    const begin = store.beginTurn.bind(store);
    store.beginTurn = async (...args) => {
      turns += 1;
      return begin(...args);
    };
    await new Promise((r) => setTimeout(r, 150));
    expect(turns).toBe(0);
    expect((await store.getRun('w1'))?.output).toBe('now');
    await engine.drain();
  });
});

describe('wake bus', () => {
  /** A producer that only enqueues, and a worker whose idle loop waits far longer than a tick. */
  async function cluster(bus: TestBus) {
    const store = new InMemoryStateStore();
    const producer = new WorkflowEngine({
      store,
      wakeBus: bus,
      runDispatcher: { dispatch: () => undefined },
    });
    const worker = new WorkflowEngine({ store, wakeBus: bus });
    let runs = 0;
    for (const e of [producer, worker]) {
      e.register('job', '1', async (ctx) => {
        await ctx.localStep('work', async () => {
          runs += 1;
        });
        return 'done';
      });
    }
    let stop!: () => void;
    const stopSignal = new Promise<void>((r) => {
      stop = r;
    });
    const loop = runWorkerLoop(worker, {
      intervalMs: 50,
      maxIdleIntervalMs: 2_000,
      stopSignal,
      logger: quiet,
    });
    // Let the loop go idle (its wait backs off past the tick).
    await new Promise((r) => setTimeout(r, 400));
    return {
      store,
      producer,
      runs: () => runs,
      stop: async () => {
        stop();
        await loop;
      },
    };
  }

  it('wakes an idle worker loop as soon as another instance enqueues a run', async () => {
    const bus = new TestBus();
    const c = await cluster(bus);
    await c.producer.start('job', {}, 'j1');
    expect(bus.published).toEqual(['j1']);
    const waited = await until(async () => (await c.store.getRun('j1'))?.status === 'completed');
    expect(waited).toBeLessThan(500);
    await c.stop();
  });

  it('a lost hint costs latency, never the run: the poll still picks it up', async () => {
    const bus = new TestBus();
    const c = await cluster(bus);
    bus.copies = 0;
    await c.producer.start('job', {}, 'j2');
    await until(async () => (await c.store.getRun('j2'))?.status === 'completed', 5_000);
    expect(c.runs()).toBe(1);
    await c.stop();
  });

  it('duplicated hints run the run once', async () => {
    const bus = new TestBus();
    const c = await cluster(bus);
    bus.copies = 5;
    await c.producer.start('job', {}, 'j3');
    await until(async () => (await c.store.getRun('j3'))?.status === 'completed');
    await new Promise((r) => setTimeout(r, 200));
    expect(c.runs()).toBe(1);
    await c.stop();
  });
});
