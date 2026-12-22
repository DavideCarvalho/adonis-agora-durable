import { type BullMQDeps, createBullMQDeps } from '../../src/transports/bullmq/deps.js';
import { createRedisBrokerDeps } from '../../src/transports/redis/broker.js';

/** The two brokers the Redis-backed transport runs on, for `describe.each`. */
export const redisBrokers: Array<{
  broker: 'bullmq' | 'redis';
  makeDeps: (connection: unknown, concurrency?: number) => Promise<BullMQDeps>;
}> = [
  {
    broker: 'bullmq',
    makeDeps: (connection, concurrency) => createBullMQDeps(connection, concurrency),
  },
  {
    broker: 'redis',
    makeDeps: (connection, concurrency) => createRedisBrokerDeps(connection, { concurrency }),
  },
];
