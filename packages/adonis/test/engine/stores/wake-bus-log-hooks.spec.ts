import { describe, expect, it } from 'vitest';
import { wakeBusLogHooks } from '../../../src/stores/lucid-wake-bus.js';

function recorder() {
  const lines: Array<[level: 'info' | 'error', message: string]> = [];
  return {
    lines,
    logger: {
      info: (message: string) => lines.push(['info', message]),
      error: (message: string) => lines.push(['error', message]),
    },
  };
}

describe('wakeBusLogHooks', () => {
  it('logs nothing when the first connect succeeds', () => {
    const { lines, logger } = recorder();
    wakeBusLogHooks(logger).onConnect();
    expect(lines).toEqual([]);
  });

  it('logs an outage once, not once per reconnect attempt, and its recovery once', () => {
    const { lines, logger } = recorder();
    const hooks = wakeBusLogHooks(logger);
    hooks.onConnect();
    hooks.onError(new Error('Connection terminated unexpectedly'));
    hooks.onError(new Error('connect ECONNREFUSED 127.0.0.1:5432'));
    hooks.onError(new Error('connect ECONNREFUSED 127.0.0.1:5432'));
    expect(lines).toHaveLength(1);
    expect(lines[0]?.[0]).toBe('error');
    expect(lines[0]?.[1]).toContain('Connection terminated unexpectedly');
    expect(lines[0]?.[1]).toContain('found by the poll');
    hooks.onConnect();
    expect(lines[1]).toEqual(['info', 'durable: the push wake listener is back']);
    // A second outage is reported again.
    hooks.onError('boom');
    expect(lines).toHaveLength(3);
    expect(lines[2]?.[1]).toContain('boom');
  });

  it('reports a listener that never connected', () => {
    const { lines, logger } = recorder();
    wakeBusLogHooks(logger).onError(new Error('password authentication failed'));
    expect(lines).toHaveLength(1);
    expect(lines[0]?.[1]).toContain('password authentication failed');
  });
});
