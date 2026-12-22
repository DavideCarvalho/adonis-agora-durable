import { describe, expect, it } from 'vitest';
import { DEFAULT_MAX_IDLE_INTERVAL_MS, runWorkerLoop } from '../../src/commands/worker.js';
import { WorkflowEngine } from '../../src/engine.js';
import type { WakeBus } from '../../src/interfaces.js';
import { InMemoryStateStore } from '../../src/testing/in-memory-state-store.js';

/**
 * The opt-in wake bus (`wakeups: 'push'`): a start an instance does not run itself is published, and
 * a hint wakes another instance's idle worker loop at once. Hints only: a lost one costs latency, a
 * duplicate one costs nothing (the lease arbitrates).
 */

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

  it('without a wake bus (the default) an idle worker loop keeps its 1.x ceiling and nothing is published', async () => {
    const store = new InMemoryStateStore();
    const producer = new WorkflowEngine({ store, runDispatcher: { dispatch: () => undefined } });
    expect(producer.pushWakeups).toBe(false);
    expect(DEFAULT_MAX_IDLE_INTERVAL_MS).toBe(5_000);
    producer.register('job', '1', async () => 'done');
    await producer.start('job', {}, 'j4');
    expect((await store.getRun('j4'))?.status).toBe('pending');
  });
});
