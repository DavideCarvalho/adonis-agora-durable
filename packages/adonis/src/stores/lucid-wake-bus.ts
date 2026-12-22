import type { Database } from '@adonisjs/lucid/database';
import type { WakeBus } from '../interfaces.js';

/** The `pg` client surface the bus uses (the driver Knex already loaded). */
interface PgClient {
  connect(): Promise<void>;
  query(text: string): Promise<unknown>;
  end(): Promise<void>;
  on(event: 'notification', fn: (msg: { channel: string; payload?: string }) => void): void;
  on(event: 'error' | 'end', fn: (err?: Error) => void): void;
  removeAllListeners(): void;
}

interface KnexPg {
  client: {
    driver?: { Client: new (config: unknown) => PgClient };
    config?: { connection?: unknown };
    connectionSettings?: unknown;
  };
}

export interface PgWakeBusOptions {
  /** Lucid connection name (default: the primary). */
  connectionName?: string | undefined;
  /** The durable tables' schema: one channel per schema, so two installs on one database stay apart. */
  schema?: string | undefined;
  /** Reconnect backoff bounds in ms. Default 250 → 30 000. */
  reconnectMinMs?: number;
  reconnectMaxMs?: number;
  /**
   * Open the listening connection (default `true`). `false` makes a publish-only bus: a one-off
   * process (an ace command) that enqueues must not hold a connection that keeps it from exiting.
   */
  listen?: boolean;
  /**
   * Told about a listener connection error, or the connection ending, after which it reconnects on
   * its own. Called again on every failed reconnect attempt.
   */
  onError?: (error: unknown) => void;
  /** Told each time the listener connection is up and `LISTEN`ing, the first time included. */
  onConnect?: () => void;
}

/** The logger {@link wakeBusLogHooks} reports through. */
export interface WakeBusLogger {
  info(message: string): void;
  error(message: string): void;
}

/**
 * `onError` / `onConnect` hooks that report a listener outage to a logger once, not once per
 * reconnect attempt: the first failure is logged as an error, the repeats are not, and the next
 * successful connect logs that the listener is back. A first connect that succeeds logs nothing.
 */
export function wakeBusLogHooks(
  logger: WakeBusLogger,
): Required<Pick<PgWakeBusOptions, 'onError' | 'onConnect'>> {
  let failing = false;
  return {
    onError(error) {
      if (failing) return;
      failing = true;
      const reason = error instanceof Error ? error.message : String(error);
      logger.error(
        `durable: the push wake listener (its Postgres LISTEN connection) is down and reconnecting; until it is back, work started on other instances is found by the poll: ${reason}`,
      );
    },
    onConnect() {
      if (!failing) return;
      failing = false;
      logger.info('durable: the push wake listener is back');
    },
  };
}

/** The `LISTEN` channel of a schema: `durable_wake` or `durable_wake_<schema>`, ≤ 63 chars. */
export function wakeChannel(schema: string | undefined): string {
  const suffix = schema ? `_${schema.toLowerCase().replace(/[^a-z0-9_]/g, '_')}` : '';
  return `durable_wake${suffix}`.slice(0, 63);
}

/**
 * {@link WakeBus} over Postgres `LISTEN/NOTIFY`: `publish` is one `pg_notify` on the store's pool,
 * delivered when it commits; each engine keeps one dedicated listening connection (outside the pool,
 * so a long `LISTEN` never holds a pool slot). The connection reconnects with exponential backoff on
 * any error or close, and every (re)connect tells subscribers to look for work once, since what was
 * published while it was down is gone (NOTIFY is not durable). Returns `undefined` on a dialect
 * other than Postgres.
 */
export function createPgWakeBus(db: Database, options: PgWakeBusOptions = {}): WakeBus | undefined {
  const connection = db.connection(options.connectionName);
  if (connection.dialect.name !== 'postgres') return undefined;
  const knex = connection.getWriteClient() as unknown as KnexPg;
  const Driver = knex.client.driver?.Client;
  const settings = knex.client.connectionSettings ?? knex.client.config?.connection;
  if (!Driver || settings === undefined) return undefined;
  const channel = wakeChannel(options.schema);
  const minMs = options.reconnectMinMs ?? 250;
  const maxMs = options.reconnectMaxMs ?? 30_000;
  const listeners = new Set<(runId: string | undefined) => void>();
  const tell = (runId: string | undefined) => {
    for (const fn of listeners) {
      try {
        fn(runId);
      } catch {
        /* a subscriber must not break the bus */
      }
    }
  };
  let closed = false;
  let listening = options.listen !== false;
  let client: PgClient | undefined;
  let retry: ReturnType<typeof setTimeout> | undefined;
  let delay = minMs;
  let connecting: Promise<void> | undefined;

  const scheduleReconnect = () => {
    if (closed || retry) return;
    retry = setTimeout(() => {
      retry = undefined;
      void connect();
    }, delay);
    (retry as { unref?: () => void }).unref?.();
    delay = Math.min(delay * 2, maxMs);
  };
  const drop = (c: PgClient, error?: unknown) => {
    if (client !== c) return;
    client = undefined;
    c.removeAllListeners();
    c.end().catch(() => undefined);
    options.onError?.(error ?? new Error('the LISTEN connection ended'));
    scheduleReconnect();
  };
  const connect = (): Promise<void> => {
    if (closed || client) return Promise.resolve();
    connecting ??= (async () => {
      const c = new Driver(settings);
      c.on('error', (err) => drop(c, err));
      c.on('end', () => drop(c));
      c.on('notification', (msg) => {
        if (msg.channel === channel) tell(msg.payload || undefined);
      });
      try {
        await c.connect();
        await c.query(`LISTEN "${channel}"`);
        if (closed) {
          await c.end().catch(() => undefined);
          return;
        }
        client = c;
        delay = minMs;
        options.onConnect?.();
        // Whatever was published while no connection listened is gone: look for work once.
        tell(undefined);
      } catch (error) {
        c.removeAllListeners();
        await c.end().catch(() => undefined);
        options.onError?.(error);
        scheduleReconnect();
      }
    })().finally(() => {
      connecting = undefined;
    });
    return connecting;
  };
  if (listening) void connect();

  return {
    get listening() {
      return listening;
    },
    startListening() {
      if (listening || closed) return;
      listening = true;
      void connect();
    },
    async publish(runId) {
      await connection.rawQuery('select pg_notify(?, ?)', [channel, runId]);
    },
    subscribe(listener) {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    async close() {
      closed = true;
      if (retry) clearTimeout(retry);
      retry = undefined;
      await connecting?.catch(() => undefined);
      const c = client;
      client = undefined;
      listeners.clear();
      if (c) {
        c.removeAllListeners();
        await c.end().catch(() => undefined);
      }
    },
  };
}
