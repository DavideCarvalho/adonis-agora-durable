import type { Database } from '@adonisjs/lucid/database';
import { afterEach, describe, expect, it } from 'vitest';
import type { RemoteTask } from '../../../src/interfaces.js';
import { sanitizeQueueToken } from '../../../src/tenant-group.js';
import { DbTransport } from '../../../src/transports/db.js';
import { TRANSPORT_TABLES } from '../../../src/transports/db-schema.js';
import { dbBackends } from '../../support/backends.js';

/**
 * A db-transport worker settles a task (deletes its row, writes its result) only while its claim
 * still holds: one statement on Postgres, a transaction elsewhere. A claim taken over while the
 * handler ran writes no result; a held one leaves the result and no task row. A claim fresher than
 * half the lease is run without re-stamping it first.
 */

const NAME = 'ext.settle';
const TOKEN = sanitizeQueueToken(NAME);
const task = (seq: number): RemoteTask => ({
  runId: 'r1',
  seq,
  stepId: `r1:${seq}`,
  name: NAME,
  group: TOKEN,
  input: { seq },
  attempt: 1,
});

async function until(cond: () => boolean | Promise<boolean>, budgetMs = 20_000): Promise<void> {
  const start = Date.now();
  while (!(await cond())) {
    if (Date.now() - start > budgetMs) throw new Error('timed out');
    await new Promise((r) => setTimeout(r, 2));
  }
}

describe.each(dbBackends({ mysql: true }))('on $name', ({ makeTransportDb }) => {
  const cleanups: Array<() => Promise<void>> = [];
  let db: Database;
  afterEach(async () => {
    await Promise.all(cleanups.splice(0).map((c) => c()));
    if (db) await db.manager.closeAll();
  });

  function make() {
    const errors: unknown[] = [];
    const t = new DbTransport({ db, pollIntervalMs: 5, onError: (e) => errors.push(e) });
    cleanups.push(() => t.close());
    return { t, errors };
  }

  it('writes the result and deletes the task while the claim holds', async () => {
    db = await makeTransportDb();
    const { t: engine } = make();
    const { t: worker } = make();
    const results: unknown[] = [];
    engine.onResult(async (r) => void results.push(r));
    worker.handle(NAME, async (input) => ({ ok: (input as { seq: number }).seq }));
    await engine.dispatch(task(1));
    await until(() => results.length === 1);
    expect(results[0]).toMatchObject({ stepId: 'r1:1', status: 'completed', output: { ok: 1 } });
    expect(await db.from(TRANSPORT_TABLES.tasks).where('step_id', 'r1:1')).toHaveLength(0);
  });

  it('writes no result when the claim was taken over while the handler ran', async () => {
    db = await makeTransportDb();
    const { t: engine } = make();
    const { t: worker, errors } = make();
    let release!: () => void;
    const started = new Promise<void>((resolve) => {
      worker.handle(NAME, async () => {
        resolve();
        await new Promise<void>((r) => {
          release = r;
        });
        return 'late';
      });
    });
    await engine.dispatch(task(2));
    await started;
    // Another instance took the row over.
    await db
      .from(TRANSPORT_TABLES.tasks)
      .where('step_id', 'r1:2')
      .update({ claimed_by: 'someone-else', claimed_at: Date.now() });
    release();
    await until(() => errors.length > 0);
    expect(String(errors[0])).toMatch(/lost the claim on task r1:2 while running it/);
    expect(await db.from(TRANSPORT_TABLES.results).where('step_id', 'r1:2')).toHaveLength(0);
    // The new holder's row is left alone.
    const [row] = await db.from(TRANSPORT_TABLES.tasks).where('step_id', 'r1:2');
    expect(row?.claimed_by).toBe('someone-else');
  });
});
