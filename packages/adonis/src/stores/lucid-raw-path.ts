import type { QueryClientContract } from '@adonisjs/lucid/types/database';

/**
 * The Lucid store's constant-SQL path on every dialect (2.0): a statement whose text never changes
 * shape is sent straight to the driver connection Knex pooled, instead of being rebuilt by Knex's
 * query builder on every call. On Postgres this is `LucidPgHotPath`; this class covers SQLite
 * (`better-sqlite3`, whose prepared statements are cached per connection and run synchronously) and
 * MySQL (`mysql2`). Statements are written for the dialect by the caller (identifier quoting,
 * placeholders: `?` on both).
 *
 * Like the Postgres path it is skipped on a transaction (Knex owns that connection's ordering) and
 * with Lucid's `debug` on, and every statement is still announced as Knex's `query` event, so
 * listeners on the Knex client (statement counters, tracing) keep seeing it.
 */

/** A `better-sqlite3` statement, as far as this path uses one. */
interface SqliteStatement {
  readonly reader: boolean;
  all(...values: unknown[]): Record<string, unknown>[];
  run(...values: unknown[]): { changes: number };
}

/** A `better-sqlite3` database connection, as far as this path uses one. */
interface SqliteConnection {
  prepare(sql: string): SqliteStatement;
}

/** A `mysql2` (callback API) connection, as far as this path uses one. */
interface MysqlConnection {
  query(
    options: { sql: string; values: unknown[] },
    callback: (err: Error | null, result: unknown) => void,
  ): void;
}

interface KnexLike {
  client: {
    acquireConnection(): Promise<unknown>;
    releaseConnection(connection: unknown): Promise<unknown>;
  };
  emit?(event: string, payload: unknown): boolean;
}

/** One statement's answer. */
export interface RawResult {
  rows: Record<string, unknown>[];
  count: number;
  insertId?: number;
}

export type RawDialect = 'sqlite' | 'mysql';

/** Cached prepared statements per SQLite connection. */
const sqliteStatements = new WeakMap<object, Map<string, SqliteStatement>>();

export class LucidRawPath {
  private constructor(
    private readonly knex: KnexLike,
    readonly dialect: RawDialect,
  ) {}

  /** The raw path for `client`, or `undefined` on Postgres (see `LucidPgHotPath`), a transaction or debug. */
  static for(client: QueryClientContract): LucidRawPath | undefined {
    if (client.debug || client.isTransaction) return undefined;
    const name = client.dialect.name;
    // `sqlite3` (the async driver) and `libsql` have other connection APIs: they keep the builder.
    const dialect: RawDialect | undefined =
      name === 'mysql' ? 'mysql' : name === 'better-sqlite3' ? 'sqlite' : undefined;
    if (dialect === undefined) return undefined;
    const knex = client.getWriteClient() as unknown as KnexLike;
    if (typeof knex?.client?.acquireConnection !== 'function') return undefined;
    return new LucidRawPath(knex, dialect);
  }

  /** Run one statement; resolves its rows (a reader) and the affected-row count. */
  async run(sql: string, values: unknown[]): Promise<RawResult> {
    this.knex.emit?.('query', { method: 'raw', sql, bindings: values });
    const connection = await this.knex.client.acquireConnection();
    try {
      if (this.dialect === 'sqlite') {
        const conn = connection as SqliteConnection;
        let cache = sqliteStatements.get(conn as object);
        if (!cache) {
          cache = new Map();
          sqliteStatements.set(conn as object, cache);
        }
        let stmt = cache.get(sql);
        if (!stmt) {
          stmt = conn.prepare(sql);
          cache.set(sql, stmt);
        }
        const bound = values.map(toSqliteValue);
        if (stmt.reader) {
          const rows = stmt.all(...bound);
          return { rows, count: rows.length };
        }
        return { rows: [], count: stmt.run(...bound).changes };
      }
      const conn = connection as MysqlConnection;
      const result = await new Promise<unknown>((resolve, reject) => {
        conn.query({ sql, values }, (err, res) => (err ? reject(err) : resolve(res)));
      });
      return mysqlResult(result);
    } finally {
      await this.knex.client.releaseConnection(connection);
    }
  }

  async rows(sql: string, values: unknown[]): Promise<Record<string, unknown>[]> {
    return (await this.run(sql, values)).rows;
  }

  /**
   * MySQL only: run `fn` inside one transaction on one connection. A throw rolls back. The
   * connection goes back to the pool only once the transaction ended.
   */
  async mysqlTransaction<T>(
    fn: (exec: (sql: string, values: unknown[]) => Promise<RawResult>) => Promise<T>,
  ): Promise<T> {
    if (this.dialect !== 'mysql') throw new Error('mysqlTransaction is MySQL-only');
    const connection = (await this.knex.client.acquireConnection()) as MysqlConnection;
    const exec = async (sql: string, values: unknown[]): Promise<RawResult> => {
      this.knex.emit?.('query', { method: 'raw', sql, bindings: values });
      return mysqlResult(
        await new Promise<unknown>((resolve, reject) => {
          connection.query({ sql, values }, (err, res) => (err ? reject(err) : resolve(res)));
        }),
      );
    };
    try {
      await exec('start transaction', []);
      try {
        const out = await fn(exec);
        await exec('commit', []);
        return out;
      } catch (error) {
        await exec('rollback', []).catch(() => undefined);
        throw error;
      }
    } finally {
      await this.knex.client.releaseConnection(connection);
    }
  }

  /**
   * SQLite only: run `fn` inside one `BEGIN IMMEDIATE … COMMIT` on one connection, synchronously, so
   * its statements are one atomic step (one commit, one fsync) that no other statement of this
   * process can interleave with, and that another process's writer waits for. `exec` runs one
   * statement (announced like {@link run}). A throw rolls back.
   */
  async sqliteTransaction<T>(
    fn: (exec: (sql: string, values: unknown[]) => Record<string, unknown>[] | number) => T,
  ): Promise<T> {
    if (this.dialect !== 'sqlite') throw new Error('sqliteTransaction is SQLite-only');
    const connection = (await this.knex.client.acquireConnection()) as SqliteConnection;
    try {
      let cache = sqliteStatements.get(connection as object);
      if (!cache) {
        cache = new Map();
        sqliteStatements.set(connection as object, cache);
      }
      const statements = cache;
      const prepared = (sql: string): SqliteStatement => {
        let stmt = statements.get(sql);
        if (!stmt) {
          stmt = connection.prepare(sql);
          statements.set(sql, stmt);
        }
        return stmt;
      };
      const exec = (sql: string, values: unknown[]): Record<string, unknown>[] | number => {
        this.knex.emit?.('query', { method: 'raw', sql, bindings: values });
        const stmt = prepared(sql);
        const bound = values.map(toSqliteValue);
        return stmt.reader ? stmt.all(...bound) : stmt.run(...bound).changes;
      };
      exec('begin immediate', []);
      try {
        const out = fn(exec);
        exec('commit', []);
        return out;
      } catch (error) {
        exec('rollback', []);
        throw error;
      }
    } finally {
      await this.knex.client.releaseConnection(connection);
    }
  }
}

/** What a `mysql2` query answered, as rows or as an affected-row count. */
function mysqlResult(result: unknown): RawResult {
  if (Array.isArray(result)) {
    return { rows: result as Record<string, unknown>[], count: result.length };
  }
  const ok = result as { affectedRows?: number; insertId?: number };
  return { rows: [], count: Number(ok.affectedRows ?? 0), insertId: Number(ok.insertId ?? 0) };
}

/** better-sqlite3 binds numbers, strings, bigints, buffers and null: booleans become 0/1. */
function toSqliteValue(value: unknown): unknown {
  if (value === undefined) return null;
  if (typeof value === 'boolean') return value ? 1 : 0;
  return value;
}
