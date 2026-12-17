import { describe, expect, it } from 'vitest';
import { WorkflowEngine } from '../../src/engine.js';
import { SingletonQueueFullError } from '../../src/errors.js';
import { resolveSingletonLimit } from '../../src/singleton-gate.js';
import { startRun } from '../../src/test-helpers.js';
import { InMemoryStateStore } from '../../src/testing/in-memory-state-store.js';

/** Poll until `pred()` is true (notify-on-release dispatches the next waiter asynchronously). */
async function until(pred: () => boolean | Promise<boolean>, tries = 200): Promise<void> {
  for (let i = 0; i < tries; i++) {
    if (await pred()) return;
    await new Promise((r) => setTimeout(r, 2));
  }
}

/** A singleton whose limit a test changes while runs wait: one slot per free sandbox, say. */
function gatedEngine(limitOf: (key: string, input: unknown) => number | Promise<number>) {
  const store = new InMemoryStateStore();
  let now = 1000;
  const engine = new WorkflowEngine({ store, clock: () => now });
  const ran: string[] = [];
  const asked: { key: string; input: unknown }[] = [];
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
        limit: (key, input) => {
          asked.push({ key, input });
          return limitOf(key, input);
        },
      },
    },
  );
  return {
    store,
    engine,
    ran,
    asked,
    tick: (ms: number) => {
      now += ms;
    },
  };
}

describe('singleton dynamic limit', () => {
  it('admits as many runs as the limit answers for the key and input', async () => {
    const { engine, ran, asked } = gatedEngine(async () => 2);
    for (const id of ['a', 'b', 'c']) await startRun(engine, 'job', { id, pool: 'p1' }, id);
    expect(ran).toEqual(['a', 'b']);
    expect(asked.every((a) => a.key === 'p1')).toBe(true);
    expect(asked.some((a) => (a.input as { id: string }).id === 'c')).toBe(true);
  });

  it('lets waiting runs in once the limit grows, with no slot freed', async () => {
    let slots = 1;
    const { engine, ran, tick } = gatedEngine(() => slots);
    for (const id of ['a', 'b', 'c']) {
      tick(1);
      await startRun(engine, 'job', { id, pool: 'p1' }, id);
    }
    expect(ran).toEqual(['a']);

    // A host came up: two more slots. The gated runs' retry timers re-ask the limit.
    slots = 3;
    tick(2_000);
    await engine.resumeDueTimers();
    await until(() => ran.length === 3);
    // Both fit at once, so they run side by side: which enters its first step first is not ordered.
    expect([...ran].sort()).toEqual(['a', 'b', 'c']);
  });

  it('admits nothing new while the limit shrinks below the runs holding a slot', async () => {
    let slots = 2;
    const { engine, ran, tick } = gatedEngine(() => slots);
    for (const id of ['a', 'b', 'c']) {
      tick(1);
      await startRun(engine, 'job', { id, pool: 'p1' }, id);
    }
    expect(ran).toEqual(['a', 'b']);

    // Down to one slot: a release frees one of two holders, which still fills the one slot.
    slots = 1;
    await engine.signal('go:a', undefined);
    tick(2_000);
    await engine.resumeDueTimers();
    await new Promise((r) => setTimeout(r, 20));
    expect(ran).toEqual(['a', 'b']);

    // The other holder ends: the oldest waiter takes the slot.
    await engine.signal('go:b', undefined);
    await until(() => ran.includes('c'));
    expect(ran).toEqual(['a', 'b', 'c']);
  });

  it('keeps each key on its own limit', async () => {
    const { engine, ran } = gatedEngine((key) => (key === 'big' ? 2 : 1));
    await startRun(engine, 'job', { id: 's1', pool: 'small' }, 's1');
    await startRun(engine, 'job', { id: 's2', pool: 'small' }, 's2');
    await startRun(engine, 'job', { id: 'b1', pool: 'big' }, 'b1');
    await startRun(engine, 'job', { id: 'b2', pool: 'big' }, 'b2');
    expect(ran.sort()).toEqual(['b1', 'b2', 's1']);
  });

  it('wakes as many waiters on a release as the limit answers', async () => {
    let slots = 1;
    const { engine, ran, tick } = gatedEngine(() => slots);
    for (const id of ['a', 'b', 'c', 'd']) {
      tick(1);
      await startRun(engine, 'job', { id, pool: 'p1' }, id);
    }
    expect(ran).toEqual(['a']);
    slots = 3;
    // No timer advance: the release alone wakes the next three, which fill the three slots.
    await engine.signal('go:a', undefined);
    await until(() => ran.length === 4);
    expect([...ran].sort()).toEqual(['a', 'b', 'c', 'd']);
  });

  it('applies back-pressure against the limit it resolves at the start', async () => {
    const store = new InMemoryStateStore();
    const engine = new WorkflowEngine({ store, clock: () => 1000 });
    engine.register(
      'job',
      '1',
      async (ctx, input) => {
        await ctx.waitForSignal(`go:${(input as { id: string }).id}`);
      },
      { singleton: { key: () => 'k', limit: async () => 2, maxQueueDepth: 1 } },
    );
    await startRun(engine, 'job', { id: 'a' }, 'a');
    await startRun(engine, 'job', { id: 'b' }, 'b');
    await startRun(engine, 'job', { id: 'c' }, 'c');
    await expect(startRun(engine, 'job', { id: 'd' }, 'd')).rejects.toBeInstanceOf(
      SingletonQueueFullError,
    );
  });

  it('rejects a dynamic limit that answers anything but a non-negative integer', async () => {
    await expect(
      resolveSingletonLimit({ key: () => 'k', limit: () => -1 }, 'k', {}),
    ).rejects.toThrow(/non-negative integer/);
    await expect(
      resolveSingletonLimit({ key: () => 'k', limit: () => 1.5 }, 'k', {}),
    ).rejects.toThrow(/non-negative integer/);
    expect(await resolveSingletonLimit({ key: () => 'k', limit: () => 0 }, 'k', {})).toBe(0);
    expect(await resolveSingletonLimit({ key: () => 'k' }, 'k', {})).toBe(1);
    expect(await resolveSingletonLimit({ key: () => 'k', limit: 4 }, 'k', {})).toBe(4);
  });

  it('passes the resolved limit to the store claim', async () => {
    const { store, engine } = gatedEngine((key) => (key === 'p1' ? 3 : 1));
    const limits: number[] = [];
    const admit = store.tryAdmitSingleton.bind(store);
    store.tryAdmitSingleton = async (runId, tag, workflow, limit, retryWakeAt) => {
      limits.push(limit);
      return admit(runId, tag, workflow, limit, retryWakeAt);
    };
    await startRun(engine, 'job', { id: 'a', pool: 'p1' }, 'a');
    expect(limits).toEqual([3]);
  });

  it('honors the dynamic limit on a store without an atomic claim', async () => {
    const warn = console.warn;
    console.warn = () => {};
    try {
      const { store, engine, ran } = gatedEngine(() => 2);
      (store as { tryAdmitSingleton?: unknown }).tryAdmitSingleton = undefined;
      for (const id of ['a', 'b', 'c']) await startRun(engine, 'job', { id, pool: 'p1' }, id);
      expect(ran).toEqual(['a', 'b']);
    } finally {
      console.warn = warn;
    }
  });
});
