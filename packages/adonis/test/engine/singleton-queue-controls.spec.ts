import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { WorkflowEngine } from '../../src/engine.js';
import { SingletonQueueFullError } from '../../src/errors.js';
import type { EngineEvent } from '../../src/interfaces.js';
import { collectMetrics } from '../../src/metrics.js';
import { attachDurableMetrics } from '../../src/otel/durable-metrics.js';
import { startRun } from '../../src/test-helpers.js';
import { InMemoryStateStore } from '../../src/testing/in-memory-state-store.js';

/** Poll until `pred()` is true (notify-on-release dispatches the next waiter asynchronously). */
async function until(pred: () => boolean | Promise<boolean>, tries = 200): Promise<void> {
  for (let i = 0; i < tries; i++) {
    if (await pred()) return;
    await new Promise((r) => setTimeout(r, 2));
  }
}

/** A pool-gated singleton: `slots()` is its limit, each run holds its slot until signalled. */
function poolEngine(opts: {
  slots: () => number;
  maxQueueDepth?: number | ((key: string, input: unknown) => number);
}) {
  const store = new InMemoryStateStore();
  let now = 1000;
  const engine = new WorkflowEngine({ store, clock: () => now });
  const ran: string[] = [];
  const events: EngineEvent[] = [];
  engine.subscribe((e) => {
    if (e.type === 'singleton.admitted') events.push(e);
  });
  engine.register(
    'job',
    '1',
    async (ctx, input) => {
      const { id } = input as { id: string };
      await ctx.localStep('enter', async () => void ran.push(id));
      await ctx.waitForSignal(`go:${id}`);
      return 'done';
    },
    {
      singleton: {
        key: (input) => (input as { pool: string }).pool,
        limit: () => opts.slots(),
        ...(opts.maxQueueDepth !== undefined ? { maxQueueDepth: opts.maxQueueDepth } : {}),
      },
    },
  );
  return {
    store,
    engine,
    ran,
    events,
    tick: (ms: number) => {
      now += ms;
      // `createdAt` and the measured waits are wall-clock time.
      vi.setSystemTime(Date.now() + ms);
    },
  };
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['Date'] });
  vi.setSystemTime(1_000_000);
});
afterEach(() => vi.useRealTimers());

describe('singleton limit of zero', () => {
  it('admits no run while the limit is 0, then the oldest once it grows', async () => {
    let slots = 0;
    const { engine, ran, tick } = poolEngine({ slots: () => slots });
    for (const id of ['a', 'b']) {
      tick(1);
      await startRun(engine, 'job', { id, pool: 'p' }, id);
    }
    expect(ran).toEqual([]);

    // A host came up with one VM.
    slots = 1;
    tick(2_000);
    await engine.resumeDueTimers();
    await until(() => ran.length === 1);
    expect(ran).toEqual(['a']);
  });

  it('keeps the holders running when the limit drops to 0', async () => {
    let slots = 1;
    const { engine, ran, store, tick } = poolEngine({ slots: () => slots });
    await startRun(engine, 'job', { id: 'a', pool: 'p' }, 'a');
    tick(1);
    await startRun(engine, 'job', { id: 'b', pool: 'p' }, 'b');
    slots = 0;
    await engine.signal('go:a', undefined);
    await until(async () => (await store.getRun('a'))?.status === 'completed');
    tick(2_000);
    await engine.resumeDueTimers();
    await new Promise((r) => setTimeout(r, 20));
    expect(ran).toEqual(['a']);
    expect((await store.getRun('b'))?.status).toBe('suspended');
  });
});

describe('dynamic maxQueueDepth', () => {
  it('caps the backlog at the depth the function answers for the key', async () => {
    const { engine } = poolEngine({
      slots: () => 1,
      maxQueueDepth: (key) => (key === 'big' ? 2 : 0),
    });
    await startRun(engine, 'job', { id: 's1', pool: 'small' }, 's1');
    await expect(startRun(engine, 'job', { id: 's2', pool: 'small' }, 's2')).rejects.toMatchObject({
      key: 'small',
      maxQueueDepth: 0,
    });
    for (const id of ['b1', 'b2', 'b3']) await startRun(engine, 'job', { id, pool: 'big' }, id);
    await expect(startRun(engine, 'job', { id: 'b4', pool: 'big' }, 'b4')).rejects.toBeInstanceOf(
      SingletonQueueFullError,
    );
  });

  it('rejects the start when the depth function answers a bad value', async () => {
    const { engine } = poolEngine({ slots: () => 1, maxQueueDepth: () => -1 });
    await expect(startRun(engine, 'job', { id: 'a', pool: 'p' }, 'a')).rejects.toThrow(
      /maxQueueDepth must be a non-negative integer/,
    );
  });
});

describe('singleton queue visibility', () => {
  it('emits singleton.admitted once per run, with how long it waited', async () => {
    const { engine, events, tick } = poolEngine({ slots: () => 1 });
    await startRun(engine, 'job', { id: 'a', pool: 'p' }, 'a');
    await startRun(engine, 'job', { id: 'b', pool: 'p' }, 'b');
    tick(5_000);
    await engine.signal('go:a', undefined);
    await until(() => events.length === 2);
    expect(events.map((e) => [e.runId, e.name, e.queueMs])).toEqual([
      ['a', 'p', 0],
      ['b', 'p', 5_000],
    ]);
    // `b` resuming after its signal is a holder confirming its own slot: no second event.
    await engine.signal('go:b', undefined);
    await new Promise((r) => setTimeout(r, 20));
    expect(events).toHaveLength(2);
  });

  it('reports holders, waiters, the oldest waiter and the limit of a key', async () => {
    const { engine, tick } = poolEngine({ slots: () => 2 });
    for (const id of ['a', 'b', 'c', 'd']) {
      tick(1_000);
      await startRun(engine, 'job', { id, pool: 'p' }, id);
    }
    tick(500);
    expect(await engine.singletonQueue('job', 'p')).toEqual({
      workflow: 'job',
      key: 'p',
      limit: 2,
      holders: 2,
      waiting: 2,
      oldestWaiting: { runId: 'c', since: expect.any(Date), waitedMs: 1_500 },
    });
    expect(await engine.singletonQueue('job', 'empty')).toEqual({
      workflow: 'job',
      key: 'empty',
      limit: undefined,
      holders: 0,
      waiting: 0,
      oldestWaiting: undefined,
    });
  });

  it('throws for a workflow that is not a singleton', async () => {
    const engine = new WorkflowEngine({ store: new InMemoryStateStore() });
    engine.register('plain', '1', async () => 'ok');
    await expect(engine.singletonQueue('plain', 'k')).rejects.toThrow(/not a registered singleton/);
  });

  it('counts admissions and wait time in both metrics collectors', async () => {
    const { engine, tick } = poolEngine({ slots: () => 1 });
    const prom = collectMetrics(engine);
    const otel = attachDurableMetrics(engine);
    await startRun(engine, 'job', { id: 'a', pool: 'p' }, 'a');
    await startRun(engine, 'job', { id: 'b', pool: 'p' }, 'b');
    tick(3_000);
    await engine.signal('go:a', undefined);
    await until(() => prom.snapshot().singletonWait.job?.admitted === 2);
    expect(prom.snapshot().singletonWait.job).toEqual({ admitted: 2, sumMs: 3_000 });
    expect(prom.prometheus()).toContain('durable_singleton_wait_ms_sum{workflow="job"} 3000');
    expect(otel.snapshot().singletonWaitMs).toMatchObject({ count: 2, max: 3_000 });
    prom.stop();
    otel.unsubscribe();
  });
});
