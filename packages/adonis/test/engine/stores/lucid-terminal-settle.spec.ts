import type { Database } from '@adonisjs/lucid/database';
import { afterEach, describe, expect, it } from 'vitest';
import { SINGLETON_ADMITTED_TAG, SINGLETON_TRACKED_TAG } from '../../../src/singleton-admission.js';
import { LucidStateStore } from '../../../src/stores/lucid.js';
import { dbBackends } from '../../support/backends.js';
import { capture } from '../../support/checkpoint-bytes.js';

/**
 * A terminal settle on the Lucid store: on Postgres, a run holding no singleton slot settles in one
 * UPDATE; one holding a slot still has the markers stripped from its tags.
 */

const opened: Database[] = [];
afterEach(async () => {
  while (opened.length) await opened.pop()?.manager.closeAll();
});

describe.each(dbBackends({ mysql: true }))(
  'a terminal settle on $name',
  ({ name, makeStoreDb }) => {
    async function lucid() {
      const db = await makeStoreDb();
      opened.push(db);
      return { store: new LucidStateStore(db), sql: capture(db) };
    }
    const now = new Date();
    const run = (id: string, tags?: string[]) => ({
      id,
      workflow: 'wf',
      workflowVersion: '1',
      status: 'running' as const,
      input: {},
      ...(tags ? { tags } : {}),
      createdAt: now,
      updatedAt: now,
    });

    it('writes the outcome, keeps the tags, and honours the status guard', async () => {
      const { store, sql } = await lucid();
      await store.createRun(run('r1', ['user-tag']));
      sql.reset();
      expect(
        await store.updateRunIf('r1', ['running'], {
          status: 'completed',
          output: { ok: true },
          updatedAt: new Date(),
        }),
      ).toBe(true);
      const got = await store.getRun('r1');
      expect(got?.status).toBe('completed');
      expect(got?.output).toEqual({ ok: true });
      expect(got?.tags).toEqual(['user-tag']);
      // Settled already: the guard refuses a second terminal write.
      expect(await store.updateRunIf('r1', ['running'], { status: 'failed' })).toBe(false);
      expect((await store.getRun('r1'))?.status).toBe('completed');
      sql.stop();
    });

    it('releases a singleton slot: the markers leave the tags', async () => {
      const { store } = await lucid();
      await store.createRun(run('r1', ['user-tag', SINGLETON_TRACKED_TAG, SINGLETON_ADMITTED_TAG]));
      expect(await store.updateRunIf('r1', ['running'], { status: 'completed' })).toBe(true);
      expect((await store.getRun('r1'))?.tags).toEqual(['user-tag']);
      await store.createRun(run('r2', [SINGLETON_ADMITTED_TAG]));
      await store.updateRun('r2', { status: 'cancelled' });
      const r2 = await store.getRun('r2');
      expect(r2?.status).toBe('cancelled');
      expect(r2?.tags ?? []).toEqual([]);
    });

    it.runIf(name === 'postgres')('is one statement for a run holding no slot', async () => {
      const { store } = await lucid();
      await store.createRun(run('r1', ['user-tag']));
      const db = opened.at(-1) as Database;
      const sent: string[] = [];
      const client = db.connection().getWriteClient();
      const onQuery = (q: { sql: string }) => sent.push(q.sql);
      client.on('query', onQuery);
      try {
        await store.updateRunIf('r1', ['running'], { status: 'completed', output: 1 });
        expect(sent).toHaveLength(1);
        await store.createRun(run('r2'));
        sent.length = 0;
        await store.updateRun('r2', { status: 'failed', error: { message: 'x' } });
        expect(sent).toHaveLength(1);
        expect(sent[0]).toMatch(/^update /);
      } finally {
        client.off('query', onQuery);
      }
    });
  },
);
