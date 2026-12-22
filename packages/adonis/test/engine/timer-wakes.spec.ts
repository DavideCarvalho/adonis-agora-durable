import { describe, expect, it } from 'vitest';
import { WorkflowEngine } from '../../src/engine.js';
import { InMemoryStateStore } from '../../src/testing/in-memory-state-store.js';

/**
 * In-process timer wakes (`timerWakeHorizonMs`): a turn that suspends on a timer due soon arms a
 * wake on its instance, so the run resumes when due instead of on the next timer poll. A hint: the
 * lease arbitrates a wake racing the poll, and the run's steps run once.
 */

async function until(cond: () => boolean | Promise<boolean>, ms = 3_000): Promise<number> {
  const t0 = Date.now();
  while (!(await cond())) {
    if (Date.now() - t0 > ms) throw new Error('condition not met');
    await new Promise((r) => setTimeout(r, 2));
  }
  return Date.now() - t0;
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
    const lock = store.tryLockRun.bind(store);
    store.tryLockRun = async (...args) => {
      turns += 1;
      return lock(...args);
    };
    await new Promise((r) => setTimeout(r, 150));
    expect(turns).toBe(0);
    expect((await store.getRun('w1'))?.output).toBe('now');
    await engine.drain();
  });

  it("is not armed under a custom clock: its timers stay the poll's", async () => {
    const store = new InMemoryStateStore();
    let now = Date.now();
    const engine = new WorkflowEngine({ store, reconcileMs: 60_000, clock: () => now });
    engine.register('napper', '1', async (ctx) => {
      await ctx.sleep(10);
      return 'ok';
    });
    await engine.start('napper', {}, 'n4');
    await until(async () => (await store.getRun('n4'))?.status === 'suspended');
    await new Promise((r) => setTimeout(r, 60));
    expect((await store.getRun('n4'))?.status).toBe('suspended');
    now += 20;
    await engine.resumeDueTimers();
    await until(async () => (await store.getRun('n4'))?.status === 'completed');
    await engine.drain();
  });

  it('drain disarms the armed wakes', async () => {
    const store = new InMemoryStateStore();
    const engine = new WorkflowEngine({ store, reconcileMs: 60_000 });
    engine.register('napper', '1', async (ctx) => {
      await ctx.sleep(40);
      return 'ok';
    });
    await engine.start('napper', {}, 'n5');
    await until(async () => (await store.getRun('n5'))?.status === 'suspended');
    await engine.drain();
    await new Promise((r) => setTimeout(r, 100));
    expect((await store.getRun('n5'))?.status).toBe('suspended');
  });
});
