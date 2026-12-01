import type { Database } from '@adonisjs/lucid/database';
import { afterEach, describe, expect, it } from 'vitest';
import type { DispatchProbe, RemoteTask } from '../../../src/interfaces.js';
import { DbTransport } from '../../../src/transports/db.js';
import { dbBackends } from '../../support/backends.js';

// The db transport's evidence for the lost-step recovery: a task row is `held` while it waits or is
// claimed (a lapsed claim is taken over by the next worker), and `gone` once no row is left with the
// step still pending. Its workers also advertise that they send liveness beats.

const NAME = 'ext.work';
const task: RemoteTask = {
  runId: 'r1',
  seq: 0,
  stepId: 'r1:0',
  name: NAME,
  group: NAME,
  input: {},
  attempt: 1,
};
const probe: DispatchProbe = {
  runId: 'r1',
  seq: 0,
  stepId: 'r1:0',
  name: NAME,
  group: NAME,
  attempt: 1,
  key: 'r1:0|1|0',
};

async function until(cond: () => boolean | Promise<boolean>, budgetMs = 20_000): Promise<void> {
  const start = Date.now();
  while (!(await cond())) {
    if (Date.now() - start > budgetMs) throw new Error('timed out waiting for condition');
    await new Promise((r) => setTimeout(r, 2));
  }
}

describe.each(dbBackends())('on $name', ({ makeTransportDb }) => {
  const cleanups: Array<() => Promise<void>> = [];
  let db: Database;

  afterEach(async () => {
    await Promise.all(cleanups.splice(0).map((c) => c()));
    if (db) await db.manager.closeAll();
  });

  function make(opts: Partial<ConstructorParameters<typeof DbTransport>[0]> = {}) {
    const t = new DbTransport({ db, pollIntervalMs: 5, workerKeysCacheMs: 0, ...opts });
    cleanups.push(() => t.close());
    return t;
  }

  it('is gone before a dispatch, held while queued and while claimed, gone once handled', async () => {
    db = await makeTransportDb();
    const engine = make();
    engine.onResult(async () => {});
    expect((await engine.inspectDispatch(probe)).state).toBe('gone');
    await engine.dispatch(task);
    expect(await engine.inspectDispatch(probe)).toMatchObject({
      state: 'held',
      detail: expect.stringContaining('waiting'),
    });

    let release: () => void = () => {};
    const gate = new Promise<void>((r) => {
      release = r;
    });
    let running = false;
    const worker = make({ instanceId: 'w1', workerHeartbeatIntervalMs: 10 });
    worker.handle(NAME, async () => {
      running = true;
      await gate;
      return 'ok';
    });
    await until(() => running);
    expect(await engine.inspectDispatch(probe)).toMatchObject({
      state: 'held',
      detail: expect.stringContaining('claimed by w1'),
    });
    const health = await engine.groupHealth(NAME);
    expect(health.liveWorkers.map((w) => [w.instanceId, w.status?.stepLiveness])).toEqual([
      ['w1', true],
    ]);
    release();
    await until(async () => (await engine.inspectDispatch(probe)).state === 'gone');
  });
});
