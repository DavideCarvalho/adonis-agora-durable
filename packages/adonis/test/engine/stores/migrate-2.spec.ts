import { describe, expect, it } from 'vitest';
import type { WorkflowRun } from '../../../src/interfaces.js';
import { LucidStateStore } from '../../../src/stores/lucid.js';
import { DURABLE_TABLES } from '../../../src/stores/lucid-schema.js';
import { migrateDurableTo2 } from '../../../src/stores/migrate-2.js';
import { dbBackends } from '../../support/backends.js';

const at = new Date('2026-12-01T00:00:00.000Z');
const run = (id: string, over: Partial<WorkflowRun> = {}): WorkflowRun => ({
  id,
  workflow: 'job',
  workflowVersion: '1',
  status: 'suspended',
  input: { n: 1 },
  createdAt: at,
  updatedAt: at,
  ...over,
});

describe.each(dbBackends({ mysql: true }))('migrateDurableTo2 on $name', ({ makeStoreDb }) => {
  it('backfills namespaces, drops orphan attribute rows, and leaves run history alone', async () => {
    const db = await makeStoreDb();
    try {
      const store = new LucidStateStore(db);
      await store.createRun(run('kept', { searchAttributes: { region: 'eu' } }));
      await store.createRun(run('legacy-empty'));
      await store.saveCheckpoint({
        runId: 'kept',
        seq: 0,
        name: 'charge',
        kind: 'local',
        stepId: 'kept:0',
        status: 'completed',
        output: { ok: true },
        attempts: 1,
        enqueuedAt: at,
        startedAt: at,
        finishedAt: at,
      });
      const conn = db.connection();
      // What 1.x data can hold: a run without a namespace ('' from an older build; the column is NOT
      // NULL with a 'default' default), and the attribute rows of a run deleted by hand.
      await conn.from(DURABLE_TABLES.runs).where('id', 'legacy-empty').update({ namespace: '' });
      await conn
        .table(DURABLE_TABLES.attributes)
        .insert({ run_id: 'gone', key: 'region', str_value: 'us', num_value: null });

      const dry = await migrateDurableTo2(db, undefined, { dryRun: true });
      expect(dry).toEqual({
        namespacesBackfilled: 1,
        orphanAttributesDeleted: 1,
        schemaRepaired: false,
      });

      const first = await migrateDurableTo2(db, undefined, { batchSize: 1 });
      expect(first).toEqual({
        namespacesBackfilled: 1,
        orphanAttributesDeleted: 1,
        schemaRepaired: true,
      });
      for (const id of ['legacy-empty']) {
        const row = (await conn.from(DURABLE_TABLES.runs).where('id', id).first()) as {
          namespace: string;
        };
        expect(row.namespace).toBe('default');
      }
      const left = (await conn.from(DURABLE_TABLES.attributes).select('run_id')) as Array<{
        run_id: string;
      }>;
      expect(left.map((r) => r.run_id)).toEqual(['kept']);
      // The run history is untouched.
      expect((await store.getCheckpoint('kept', 0))?.output).toEqual({ ok: true });
      expect((await store.getRun('kept'))?.status).toBe('suspended');

      // Idempotent: nothing left to do.
      const again = await migrateDurableTo2(db);
      expect(again).toEqual({
        namespacesBackfilled: 0,
        orphanAttributesDeleted: 0,
        schemaRepaired: true,
      });
    } finally {
      await db.manager.closeAll();
    }
  });
});
