import { describe, expect, it } from 'vitest';
import { createPgWakeBus, wakeChannel } from '../../../src/stores/lucid-wake-bus.js';
import { makeIsolatedPostgresDb } from '../../../src/transports/db-helpers.js';
import { backendUrl } from '../../support/backends.js';

const url = backendUrl('DURABLE_PG_URL');

async function until(cond: () => boolean, ms = 5_000): Promise<void> {
  const t0 = Date.now();
  while (!cond()) {
    if (Date.now() - t0 > ms) throw new Error('condition not met');
    await new Promise((r) => setTimeout(r, 5));
  }
}

describe.skipIf(!url)('Postgres wake bus (LISTEN/NOTIFY)', () => {
  it('delivers a publish, tells a reconnect, and keeps delivering after the connection drops', async () => {
    const db = await makeIsolatedPostgresDb(url as string);
    const schema = `wake_${process.pid}`;
    const events: string[] = [];
    const bus = createPgWakeBus(db, {
      schema,
      reconnectMinMs: 20,
      reconnectMaxMs: 100,
      onError: () => events.push('error'),
      onConnect: () => events.push('connect'),
    });
    try {
      expect(bus).toBeDefined();
      const seen: Array<string | undefined> = [];
      bus?.subscribe((runId) => seen.push(runId));
      // The first connect tells subscribers to look once (anything before it was missed).
      await until(() => seen.includes(undefined));
      await bus?.publish('r1');
      await until(() => seen.includes('r1'));
      // Kill the listening backend: the bus reconnects, says so, and listens again.
      seen.length = 0;
      await db
        .connection()
        .rawQuery(
          'select pg_terminate_backend(pid) from pg_stat_activity where query = ? and pid <> pg_backend_pid()',
          [`LISTEN "${wakeChannel(schema)}"`],
        );
      await until(() => seen.includes(undefined));
      await bus?.publish('r2');
      await until(() => seen.includes('r2'));
      // The drop is reported, then the reconnect.
      expect(events[0]).toBe('connect');
      expect(events.indexOf('error')).toBeGreaterThan(0);
      expect(events.lastIndexOf('connect')).toBeGreaterThan(events.indexOf('error'));
    } finally {
      await bus?.close();
      await db.manager.closeAll();
    }
  });

  it('listens from startListening() on, in a process that only published', async () => {
    const db = await makeIsolatedPostgresDb(url as string);
    const bus = createPgWakeBus(db, { schema: `wake_late_${process.pid}`, listen: false });
    try {
      const seen: Array<string | undefined> = [];
      bus?.subscribe((runId) => seen.push(runId));
      expect(bus?.listening).toBe(false);
      await bus?.publish('missed');
      await new Promise((r) => setTimeout(r, 100));
      expect(seen).toEqual([]);
      bus?.startListening?.();
      bus?.startListening?.();
      expect(bus?.listening).toBe(true);
      await until(() => seen.includes(undefined));
      await bus?.publish('r1');
      await until(() => seen.includes('r1'));
    } finally {
      await bus?.close();
      await db.manager.closeAll();
    }
  });

  it('is not built on another dialect', async () => {
    const { makeMemoryDb } = await import('../../../src/transports/db-helpers.js');
    const db = makeMemoryDb();
    try {
      expect(createPgWakeBus(db)).toBeUndefined();
    } finally {
      await db.manager.closeAll();
    }
  });
});
