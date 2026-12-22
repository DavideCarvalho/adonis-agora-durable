import { describe, expect, it } from 'vitest';
import { CodecStateStore } from '../../../src/codec-state-store.js';
import type { StepCheckpoint, WorkflowRun } from '../../../src/interfaces.js';
import { GroupCommit } from '../../../src/stores/group-commit.js';
import { LucidStateStore } from '../../../src/stores/lucid.js';
import { dbBackends } from '../../support/backends.js';

type Item = { id: string; kind?: string };
const make = (commit: (items: Item[]) => Promise<string[]>, lanes = 1, max = 100) =>
  new GroupCommit<Item, string>(
    commit,
    (item) => item.kind ?? '',
    (item) => item.id,
    lanes,
    max,
  );

describe('GroupCommit', () => {
  it('sends the first write alone at once, and what queued meanwhile together', async () => {
    const batches: string[][] = [];
    const releases: Array<() => void> = [];
    const group = make(async (items) => {
      batches.push(items.map((i) => i.id));
      await new Promise<void>((resolve) => releases.push(resolve));
      return items.map((i) => `did ${i.id}`);
    });
    const all = ['a', 'b', 'c', 'd'].map((id) => group.run({ id }));
    expect(batches).toEqual([['a']]);
    releases.shift()?.();
    expect(await all[0]).toBe('did a');
    await new Promise((resolve) => setImmediate(resolve));
    expect(batches).toEqual([['a'], ['b', 'c', 'd']]);
    releases.shift()?.();
    expect(await Promise.all(all)).toEqual(['did a', 'did b', 'did c', 'did d']);
  });

  it('keeps kinds apart, one item per id, in order, within the size limit', async () => {
    const batches: string[][] = [];
    const group = make(
      async (items) => {
        batches.push(items.map((i) => `${i.kind ?? ''}${i.id}`));
        await new Promise((resolve) => setImmediate(resolve));
        return items.map((i) => i.id);
      },
      1,
      3,
    );
    const items: Item[] = [
      { id: '0' },
      { id: '1' },
      { id: '1' },
      { id: '2', kind: 'x' },
      { id: '2' },
      { id: '3' },
      { id: '4' },
      { id: '5' },
    ];
    await Promise.all(items.map((item) => group.run(item)));
    // `2` waits behind `x2`: two writes of one id never swap places.
    expect(batches).toEqual([['0'], ['1', '3', '4'], ['1', '5'], ['x2'], ['2']]);
  });

  it('never has two items of one id in flight, whatever lanes are free', async () => {
    const batches: string[][] = [];
    const releases: Array<() => void> = [];
    const group = make(async (items) => {
      batches.push(items.map((i) => i.id));
      await new Promise<void>((resolve) => releases.push(resolve));
      return items.map((i) => i.id);
    }, 2);
    const all = ['a', 'a', 'b'].map((id) => group.run({ id }));
    // The second lane takes `b`, past the `a` that waits for the first.
    expect(batches).toEqual([['a'], ['b']]);
    releases.shift()?.();
    await all[0];
    await new Promise((resolve) => setImmediate(resolve));
    expect(batches).toEqual([['a'], ['b'], ['a']]);
    for (const release of releases) release();
    await Promise.all(all);
  });

  it('fails only the write at fault', async () => {
    const group = make(async (items) => {
      await new Promise((resolve) => setImmediate(resolve));
      if (items.some((i) => i.id === 'bad')) throw new Error('constraint');
      return items.map((i) => i.id);
    });
    const settled = await Promise.allSettled(
      ['first', 'ok1', 'bad', 'ok2'].map((id) => group.run({ id })),
    );
    expect(settled.map((s) => s.status)).toEqual([
      'fulfilled',
      'fulfilled',
      'rejected',
      'fulfilled',
    ]);
  });
});

describe.each(dbBackends({ mysql: true }))(
  'grouped step writes on $name',
  ({ name, makeStoreDb }) => {
    it('gives each run its own outcome when many are written at once', async () => {
      const db = await makeStoreDb();
      try {
        const store = new LucidStateStore(db);
        const N = 40;
        const ids = Array.from({ length: N }, (_, i) => `r${String(i).padStart(2, '0')}`);
        const at = new Date(1_000);
        for (const [i, id] of ids.entries()) {
          await store.createRun({
            id,
            workflow: 'w',
            workflowVersion: '1',
            // Every fifth run was cancelled meanwhile.
            status: i % 5 === 4 ? 'cancelled' : 'running',
            input: { i },
            createdAt: at,
            updatedAt: at,
          } as WorkflowRun);
          await store.tryLockRun(id, i % 2 ? 'e1' : 'e2', 50_000, 1_000);
          // Every seventh has a wake asked for: its suspend keeps the lease.
          if (i % 7 === 3) await store.updateRun(id, { wakeRequestedAt: 1_500 });
        }
        const step = (runId: string, seq: number, i: number): StepCheckpoint => ({
          runId,
          seq,
          name: 'pay',
          kind: 'remote',
          stepId: `${runId}:${seq}`,
          status: 'pending',
          input: { i, text: `{"a",'b'} \\ ${i}` },
          attempts: 1,
          workerGroup: 'pay',
          ...(i % 3 === 0 ? { transport: 'eu' } : {}),
          enqueuedAt: at,
          startedAt: at,
          finishedAt: at,
        });
        const parked = await Promise.all(
          ids.map((id, i) =>
            store.settleTurn(
              id,
              i % 2 ? 'e1' : 'e2',
              ['running', 'suspended'],
              {
                status: 'suspended',
                wakeAt: i % 4 === 0 ? undefined : 9_000 + i,
                updatedAt: new Date(2_000 + i),
              },
              { release: 'unlessWakeRequested', waitSeqs: [0], insert: [step(id, 0, i)] },
            ),
          ),
        );
        for (const [i, id] of ids.entries()) {
          const run = await store.getRun(id);
          const cp = await store.getCheckpoint(id, 0);
          if (i % 5 === 4) {
            expect(parked[i]?.applied).toBe(false);
            expect(run?.status).toBe('cancelled');
            expect(cp).toBeNull();
            continue;
          }
          const kept = i % 7 === 3;
          expect(parked[i]).toMatchObject({
            applied: true,
            released: !kept,
            settledSeqs: [],
            inserted: [0],
          });
          expect(run?.status).toBe('suspended');
          expect(run?.updatedAt.getTime()).toBe(2_000 + i);
          expect(run?.wakeAt).toBe(i % 4 === 0 ? undefined : 9_000 + i);
          expect(run?.lockedBy).toBe(kept ? (i % 2 ? 'e1' : 'e2') : undefined);
          expect(cp).toMatchObject(step(id, 0, i));
        }
        const settled = await Promise.all(
          ids.map((id, i) =>
            store.settleResultsIfPending(
              [
                {
                  runId: id,
                  seq: 0,
                  status: i % 6 === 5 ? 'failed' : 'completed',
                  ...(i % 6 === 5 ? { error: { message: `no ${i}` } } : { output: { out: i } }),
                  finishedAt: new Date(3_000 + i),
                },
              ],
              { lease: { owner: i % 2 ? 'e1' : 'e2', leaseUntilMs: 60_000, nowMs: 3_000 } },
            ),
          ),
        );
        for (const [i, id] of ids.entries()) {
          const got = settled[i]?.[0];
          if (i % 5 === 4) {
            expect(got).toBeNull();
            continue;
          }
          expect(got?.checkpoint).toMatchObject(
            i % 6 === 5
              ? { runId: id, status: 'failed', error: { message: `no ${i}` } }
              : { runId: id, status: 'completed', output: { out: i } },
          );
          // Still held since its suspend: not leased again.
          if (i % 7 === 3) expect(got?.leased).toBeUndefined();
          else {
            expect(got?.leased).toEqual(await store.getRun(id));
            expect(got?.leased).toMatchObject({ id, input: { i }, lockedBy: i % 2 ? 'e1' : 'e2' });
          }
        }
      } finally {
        await db.manager.closeAll();
      }
    });

    it('writes each on its own on tables without the later columns, with the same outcome', async () => {
      const db = await makeStoreDb();
      try {
        // SQLite refuses to drop an indexed column.
        if (name === 'sqlite')
          await db.rawQuery('drop index durable_step_checkpoints_transport_idx');
        await db.rawQuery('alter table durable_step_checkpoints drop column transport');
        const store = new LucidStateStore(db);
        const at = new Date(1_000);
        await store.createRun({
          id: 'r1',
          workflow: 'w',
          workflowVersion: '1',
          status: 'running',
          input: {},
          createdAt: at,
          updatedAt: at,
        } as WorkflowRun);
        await store.tryLockRun('r1', 'e1', 50_000, 1_000);
        const parked = await store.settleTurn(
          'r1',
          'e1',
          ['running'],
          { status: 'suspended', wakeAt: 9_000, updatedAt: new Date(2_000) },
          {
            release: 'unlessWakeRequested',
            waitSeqs: [0],
            insert: [
              {
                runId: 'r1',
                seq: 0,
                name: 'pay',
                kind: 'remote',
                stepId: 'r1:0',
                status: 'pending',
                input: { a: 1 },
                attempts: 1,
                enqueuedAt: at,
                startedAt: at,
                finishedAt: at,
              },
            ],
          },
        );
        expect(parked).toMatchObject({ applied: true, released: true, inserted: [0] });
        const [settled] = await store.settleResultsIfPending(
          [{ runId: 'r1', seq: 0, status: 'completed', output: 7, finishedAt: at }],
          { lease: { owner: 'e1', leaseUntilMs: 60_000, nowMs: 3_000 } },
        );
        expect(settled?.checkpoint).toMatchObject({ status: 'completed', output: 7 });
        expect(settled?.leased).toBeUndefined();
        expect((await store.getRun('r1'))?.lockedBy).toBeUndefined();
      } finally {
        await db.manager.closeAll();
      }
    });

    it('hands a codec store rows that carry no plain payload', async () => {
      const db = await makeStoreDb();
      try {
        const inner = new LucidStateStore(db);
        const store = new CodecStateStore(inner, {
          encode: (value: unknown) => ({
            sealed: Buffer.from(JSON.stringify(value)).toString('hex'),
          }),
          decode: (value: unknown) =>
            JSON.parse(Buffer.from((value as { sealed: string }).sealed, 'hex').toString()),
        } as never);
        const at = new Date(1_000);
        await store.createRun({
          id: 'r1',
          workflow: 'w',
          workflowVersion: '1',
          status: 'running',
          input: { secret: 'run' },
          createdAt: at,
          updatedAt: at,
        } as WorkflowRun);
        await store.settleTurn?.(
          'r1',
          'e1',
          ['running'],
          { status: 'suspended', wakeAt: 9_000, updatedAt: new Date(2_000) },
          {
            release: 'unlessWakeRequested',
            insert: [
              {
                runId: 'r1',
                seq: 0,
                name: 'pay',
                kind: 'remote',
                stepId: 'r1:0',
                status: 'pending',
                input: { secret: 'step' },
                attempts: 1,
                enqueuedAt: at,
                startedAt: at,
                finishedAt: at,
              },
            ],
          },
        );
        expect(JSON.stringify((await inner.getCheckpoint('r1', 0))?.input)).not.toContain('step');
        expect((await store.getCheckpoint('r1', 0))?.input).toEqual({ secret: 'step' });
        const rows = (await store.settleResultsIfPending?.(
          [{ runId: 'r1', seq: 0, status: 'completed', output: { secret: 'out' }, finishedAt: at }],
          { lease: { owner: 'e1', leaseUntilMs: 60_000, nowMs: 3_000 } },
        )) as Array<{ checkpoint: StepCheckpoint; leased?: WorkflowRun }>;
        const settled = rows[0];
        expect(JSON.stringify((await inner.getCheckpoint('r1', 0))?.output)).not.toContain('out');
        expect(settled?.checkpoint.output).toEqual({ secret: 'out' });
        expect(settled?.leased?.input).toEqual({ secret: 'run' });
      } finally {
        await db.manager.closeAll();
      }
    });
  },
);
