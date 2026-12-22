import { afterEach, describe, expect, it } from 'vitest';
import { WorkflowEngine } from '../../src/engine.js';
import type { RemoteTask, StepResult, Transport } from '../../src/interfaces.js';
import { LucidStateStore } from '../../src/stores/lucid.js';
import { dbBackends } from '../support/backends.js';

/**
 * A dispatched step's writes folded into its turns' boundaries (`StateStore.foldsTurnWrites`), on the
 * real store: its `pending` row goes in with the suspend, and its result settles with the next lease.
 */

class HeldTransport implements Transport {
  readonly dispatched: RemoteTask[] = [];
  onDispatch: ((task: RemoteTask) => Promise<void>) | undefined;
  handler: ((r: StepResult) => Promise<void>) | undefined;
  async dispatch(task: RemoteTask): Promise<void> {
    await this.onDispatch?.(task);
    this.dispatched.push(task);
  }
  onResult(handler: (r: StepResult) => Promise<void>): void {
    this.handler = handler;
  }
  onHeartbeat(): void {}
  async finish(output: unknown): Promise<void> {
    const task = this.dispatched.shift();
    if (!task) throw new Error('nothing dispatched');
    await this.handler?.({
      runId: task.runId,
      seq: task.seq,
      stepId: task.stepId,
      status: 'completed',
      output,
    });
  }
}

async function until(check: () => boolean | Promise<boolean>): Promise<void> {
  for (let i = 0; i < 2_000; i += 1) {
    if (await check()) return;
    await new Promise((resolve) => setTimeout(resolve, 2));
  }
  throw new Error('condition not met');
}

const closers: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  while (closers.length) await closers.pop()?.();
});

describe.each(dbBackends({ mysql: true }))('folded writes on $name', ({ name, makeStoreDb }) => {
  async function setup() {
    const db = await makeStoreDb();
    closers.push(() => db.manager.closeAll());
    const store = new LucidStateStore(db);
    const transport = new HeldTransport();
    const engine = new WorkflowEngine({ store, transport, instanceId: 'e1' });
    closers.push(() => engine.drain(500));
    const statements: string[] = [];
    db.connection()
      .getWriteClient()
      .on('query', (q: { sql?: string }) => statements.push(String(q.sql)));
    const status = async (id: string) => (await store.getRun(id))?.status;
    return { store, transport, engine, statements, status };
  }

  it('commits twice per sequential step', async () => {
    const { store, transport, engine, statements, status } = await setup();
    engine.register('seq', '1', async (ctx) => {
      let n = 0;
      for (let i = 0; i < 6; i += 1) n = await ctx.step<number>('add', n);
      return n;
    });
    await engine.start('seq', {}, 'r1');
    for (let i = 1; i <= 2; i += 1) {
      await until(() => transport.dispatched.length === 1);
      await transport.finish(i);
    }
    await until(() => transport.dispatched.length === 1 && engineIdle(engine));
    statements.length = 0;
    await transport.finish(3);
    await until(() => transport.dispatched.length === 1 && engineIdle(engine));
    const commits = statements.filter((sql) => /^\s*(commit|update|insert|with)/i.test(sql));
    const inTransaction = statements.some((sql) => /^\s*(begin|start transaction)/i.test(sql));
    if (inTransaction) {
      // One transaction per boundary; MySQL settles in one bare UPDATE.
      expect(statements.filter((sql) => /^\s*commit/i.test(sql))).toHaveLength(
        name === 'mysql' ? 1 : 2,
      );
    } else expect(commits).toHaveLength(2);
    for (let i = 4; i <= 6; i += 1) {
      await until(() => transport.dispatched.length === 1);
      await transport.finish(i);
    }
    await until(async () => (await status('r1')) === 'completed');
    expect((await store.getRun('r1'))?.output).toBe(6);
    expect((await store.listCheckpoints('r1')).map((c) => [c.status, c.attempts])).toEqual(
      Array.from({ length: 6 }, () => ['completed', 1]),
    );
  });

  it('sends a step only once its row is durable, and the run parked', async () => {
    const { store, transport, engine, status } = await setup();
    const seen: unknown[] = [];
    transport.onDispatch = async (task) => {
      const row = await store.getCheckpoint(task.runId, task.seq);
      seen.push([row?.status, await status(task.runId)]);
    };
    engine.register('one', '1', async (ctx) => ctx.step('pay', { amount: 3 }));
    await engine.start('one', {}, 'r1');
    await until(() => transport.dispatched.length === 1);
    expect(seen).toEqual([['pending', 'suspended']]);
    await transport.finish('paid');
    await until(async () => (await status('r1')) === 'completed');
  });

  it('does not hold a step back while the turn runs something beside it', async () => {
    const { transport, engine, status } = await setup();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    engine.register('beside', '1', async (ctx) =>
      Promise.all([ctx.step('remote', 1), ctx.localStep('slow', () => gate.then(() => 'local'))]),
    );
    await engine.start('beside', {}, 'r1');
    // The local step still runs, and the remote one is already out.
    await until(() => transport.dispatched.length === 1);
    release();
    await transport.finish('remote');
    await until(async () => (await status('r1')) === 'completed');
  });

  it('records and sends a step the body does not wait for', async () => {
    const { store, transport, engine, status } = await setup();
    engine.register('race', '1', async (ctx) => {
      void ctx.step('forgotten', 1).catch(() => undefined);
      await ctx.localStep('quick', async () => 1);
      return 'done';
    });
    await engine.start('race', {}, 'r1');
    await until(async () => (await status('r1')) === 'completed');
    await until(() => transport.dispatched.length === 1);
    expect((await store.getCheckpoint('r1', 0))?.status).toBe('pending');
  });

  it('settles a step whose dispatch fails after the run parked, so its retry runs', async () => {
    const { store, transport, engine, status } = await setup();
    let fail = 1;
    const failures: unknown[] = [];
    engine.subscribe((e) => {
      if (e.type === 'step.failed') failures.push(e.error?.message);
    });
    transport.onDispatch = async () => {
      if (fail-- > 0) throw new Error('broker down');
    };
    engine.register('retry', '1', async (ctx) =>
      ctx.step('pay', 1, { retries: 2, backoff: 'fixed', backoffMs: 1 }),
    );
    await engine.start('retry', {}, 'r1');
    await until(() => transport.dispatched.length === 1);
    expect(failures).toEqual(['could not dispatch step "pay": broker down']);
    expect((await store.getCheckpoint('r1', 0))?.attempts).toBe(2);
    await transport.finish('ok');
    await until(async () => (await status('r1')) === 'completed');
  });

  it('two results of one run landing together continue it once', async () => {
    const { store, transport, engine, status } = await setup();
    engine.register('pair', '1', async (ctx) => {
      const [a, b] = await Promise.all([ctx.step<number>('a', 1), ctx.step<number>('b', 2)]);
      return a + b + (await ctx.step<number>('c', 3));
    });
    await engine.start('pair', {}, 'r1');
    await until(() => transport.dispatched.length === 2 && engineIdle(engine));
    await Promise.all([transport.finish(10), transport.finish(20)]);
    await until(() => transport.dispatched.length === 1);
    await transport.finish(5);
    await until(async () => (await status('r1')) === 'completed');
    expect((await store.getRun('r1'))?.output).toBe(35);
    expect(await store.listCheckpoints('r1')).toHaveLength(3);
  });
});

/** No turn is in flight. */
function engineIdle(engine: WorkflowEngine): boolean {
  return (engine as unknown as { inflight: Map<unknown, unknown> }).inflight.size === 0;
}
