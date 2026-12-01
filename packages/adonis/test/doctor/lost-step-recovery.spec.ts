import { describe, expect, it } from 'vitest';
import {
  checkLostStepRecovery,
  describeLostStepRecovery,
  durableDoctorChecks,
  lostStepRecoveryOf,
} from '../../src/doctor/checks.js';
import type { DispatchPresence, Transport } from '../../src/interfaces.js';
import { TransportPool } from '../../src/transport-pool.js';

describe('durable.lost-step-recovery', () => {
  it('is registered', () => {
    expect(durableDoctorChecks.map((c) => c.id)).toContain('durable.lost-step-recovery');
  });

  it('reads the default: evidence-gated after 10 minutes', () => {
    expect(lostStepRecoveryOf({})).toEqual({ mode: 'evidence', windowMs: 600_000, max: 10 });
    expect(lostStepRecoveryOf(undefined)).toEqual({ mode: 'evidence', windowMs: 600_000, max: 10 });
    const result = checkLostStepRecovery({});
    expect(result.status).toBe('ok');
    expect(result.message).toContain('after 10 min of silence, with evidence');
  });

  it('`remoteRedispatchMs` replaces it with the silence-only lease', () => {
    const setting = lostStepRecoveryOf({ remoteRedispatchMs: 300_000, remoteRedispatchMax: 3 });
    expect(setting).toEqual({ mode: 'lease', windowMs: 300_000, max: 3 });
    expect(describeLostStepRecovery(setting)).toContain('remoteRedispatchMs lease, 5 min');
  });

  it('warns when it is off with nothing in its place', () => {
    expect(lostStepRecoveryOf({ lostStepRecoveryMs: 0 }).mode).toBe('off');
    const result = checkLostStepRecovery({ lostStepRecoveryMs: 0 });
    expect(result.status).toBe('warn');
    expect(result.message).toContain('overlap: "skip"');
  });
});

function member(presence: DispatchPresence | undefined): Transport {
  return {
    dispatch: async () => {},
    onResult: () => {},
    onHeartbeat: () => {},
    ...(presence ? { inspectDispatch: async () => presence } : {}),
  };
}

const probe = {
  runId: 'r',
  seq: 0,
  stepId: 'r:0',
  name: 's',
  group: 's',
  attempt: 1,
  key: 'r:0|1|0',
};

describe('TransportPool.inspectDispatch', () => {
  const pool = (...members: Array<DispatchPresence | undefined>) =>
    new TransportPool(members.map((p, i) => ({ id: `t${i}`, transport: member(p) })));

  it('is gone only when every member looked and none holds it', async () => {
    const gone = { state: 'gone' as const, detail: 'missing' };
    expect((await pool(gone, gone).inspectDispatch(probe)).state).toBe('gone');
    expect(
      (await pool(gone, { state: 'held', detail: 'active' }).inspectDispatch(probe)).state,
    ).toBe('held');
    expect((await pool(gone, undefined).inspectDispatch(probe)).state).toBe('unknown');
    expect((await pool(undefined).inspectDispatch(probe)).detail).toContain(
      'cannot inspect its jobs',
    );
  });

  it('turns a throwing lookup into unknown', async () => {
    const throwing: Transport = {
      ...member(undefined),
      inspectDispatch: async () => {
        throw new Error('boom');
      },
    };
    const p = new TransportPool([{ id: 'x', transport: throwing }]);
    expect(await p.inspectDispatch(probe)).toMatchObject({ state: 'unknown' });
  });
});
