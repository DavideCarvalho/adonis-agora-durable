import type { QueryClientContract } from '@adonisjs/lucid/types/database';

/**
 * The Lucid store's hot path: the statements a workflow turn and a step result run on every step,
 * sent as constant SQL text straight to the driver's connection instead of being rebuilt by Knex's
 * query builder on every call. Building a statement costs more CPU than sending it (profiled at ~20%
 * of an engine's CPU with dispatched steps: Knex's compiler, Lucid's query runner, lodash), and these
 * statements never change shape.
 *
 * Postgres (`pg`), SQLite (`better-sqlite3`) and MySQL (`mysql2`) take it, with Lucid's `debug` off: a
 * connection being debugged keeps the builder, so Lucid's `db:query` events and the query reporter
 * see every statement as before. The rows come back from the same driver Knex uses, so the store's
 * row mappers read them unchanged. Each statement is still announced as Knex's `query` event, so a
 * listener on the Knex client (statement counters, tracing) keeps seeing it.
 *
 * The texts are written once, Postgres-style: `"quoted"` identifiers, `?` placeholders, `= any(?)`
 * with an array binding. On SQLite and MySQL an `= any(?)` becomes `in (?, …)` over the array's
 * items, and on MySQL the double-quoted identifiers become backquoted. SQLite keeps each connection's
 * prepared statements (Knex prepares every statement again on every call: profiled at ~17% of an
 * engine's CPU there). Which texts a dialect can run (RETURNING, ON CONFLICT, …) is the caller's
 * business: see {@link LucidPgHotPath.dialect}.
 */

interface PgQueryConfig {
  name?: string;
  text: string;
  values: unknown[];
}

/** The `pg` Client surface the hot path uses. */
interface PgConnection {
  query(
    config: PgQueryConfig,
  ): Promise<{ rows: Record<string, unknown>[]; rowCount: number | null }>;
}

/** A `better-sqlite3` prepared statement, as the hot path uses it. */
interface SqliteStatement {
  readonly reader: boolean;
  all(params: unknown[]): Record<string, unknown>[];
  run(params: unknown[]): { changes: number };
}

/** The `better-sqlite3` Database surface the hot path uses. */
interface SqliteConnection {
  prepare(sql: string): SqliteStatement;
}

/** The (callback) `mysql2` Connection surface the hot path uses. */
interface MysqlConnection {
  query(
    options: { sql: string },
    values: unknown[],
    callback: (err: unknown, rows: unknown) => void,
  ): unknown;
}

/** The Knex instance surface the hot path uses: its pool, and its event emitter. */
interface KnexLike {
  client: {
    acquireConnection(): Promise<unknown>;
    releaseConnection(connection: unknown): Promise<unknown>;
  };
  emit?(event: string, payload: unknown): boolean;
}

/** The dialects the hot path runs on. */
export type HotDialect = 'postgres' | 'sqlite' | 'mysql';

/** How many prepared statements one SQLite connection keeps (least recently used first out). */
const SQLITE_STATEMENT_CACHE = 256;
const sqliteStatements = new WeakMap<object, Map<string, SqliteStatement>>();

export interface PgHotPathOptions {
  /**
   * Send the hot statements as NAMED prepared statements (parsed once per connection). Saves Postgres
   * a parse per statement, but needs a direct connection or a pooler that supports protocol-level
   * prepared statements (PgBouncer in transaction mode before 1.21 does not). Default off.
   */
  preparedStatements?: boolean | undefined;
}

/** A short stable hash, for statement names. */
function hash(text: string): string {
  let h = 2166136261;
  for (let i = 0; i < text.length; i += 1) {
    h ^= text.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  return (h >>> 0).toString(36);
}

export class LucidPgHotPath {
  private constructor(
    private readonly knex: KnexLike,
    private readonly prepared: boolean,
    /** The dialect of the connection: which texts it can run is the caller's to decide. */
    readonly dialect: HotDialect,
  ) {}

  /**
   * The hot path for `client`, or `undefined` when its dialect has none (SQLite through another
   * driver than `better-sqlite3`, any other database), it is being debugged, or it is a transaction:
   * a transaction's one connection is knex's to order (its savepoints included), and a statement
   * sent to it directly would overlap knex's.
   */
  static for(
    client: QueryClientContract,
    options: PgHotPathOptions = {},
  ): LucidPgHotPath | undefined {
    if (client.debug || client.isTransaction) return undefined;
    const name = client.dialect.name as string;
    const dialect: HotDialect | undefined =
      name === 'postgres'
        ? 'postgres'
        : name === 'better-sqlite3'
          ? 'sqlite'
          : name === 'mysql'
            ? 'mysql'
            : undefined;
    if (!dialect) return undefined;
    const knex = client.getWriteClient() as unknown as KnexLike;
    if (typeof knex?.client?.acquireConnection !== 'function') return undefined;
    return new LucidPgHotPath(knex, options.preparedStatements === true, dialect);
  }

  /**
   * Run one statement, written with `?` placeholders (the store's texts carry no other `?`);
   * resolves its rows as the driver decoded them, and the affected-row count. The connection comes
   * from the Knex client's own pool.
   */
  async run(
    sql: string,
    values: unknown[],
  ): Promise<{ rows: Record<string, unknown>[]; count: number; insertId?: number }> {
    if (this.dialect === 'sqlite') return this.runSqlite(sql, values);
    if (this.dialect === 'mysql') return this.runMysql(sql, values);
    const text = numbered(sql);
    this.knex.emit?.('query', { method: 'raw', sql: text, bindings: values });
    const config: PgQueryConfig = { text, values };
    if (this.prepared) config.name = `durable_${hash(text)}`;
    const connection = (await this.knex.client.acquireConnection()) as PgConnection;
    try {
      const result = await connection.query(config);
      return { rows: result.rows, count: result.rowCount ?? result.rows.length };
    } finally {
      await this.knex.client.releaseConnection(connection);
    }
  }

  /**
   * SQLite only: run `fn`'s statements in one `BEGIN IMMEDIATE` transaction, synchronously on the one
   * connection (one commit). `exec` resolves a reader's rows, or a writer's changed-row count.
   */
  async sqliteTransaction<T>(
    fn: (exec: (sql: string, values: unknown[]) => Record<string, unknown>[] | number) => T,
  ): Promise<T> {
    if (this.dialect !== 'sqlite') throw new Error('sqliteTransaction is SQLite-only');
    const connection = (await this.knex.client.acquireConnection()) as SqliteConnection;
    try {
      const exec = (sql: string, values: unknown[]): Record<string, unknown>[] | number => {
        const expanded = expandArrays(sql, values);
        const params = expanded.values.map(sqliteValue);
        this.knex.emit?.('query', { method: 'raw', sql: expanded.sql, bindings: params });
        const statement = this.sqliteStatement(connection, expanded.sql);
        return statement.reader ? statement.all(params) : statement.run(params).changes;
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

  /** `sql` prepared on `connection`, from its cache (LRU) or freshly. */
  private sqliteStatement(connection: SqliteConnection, sql: string): SqliteStatement {
    let cache = sqliteStatements.get(connection);
    if (!cache) {
      cache = new Map();
      sqliteStatements.set(connection, cache);
    }
    let statement = cache.get(sql);
    if (statement) {
      cache.delete(sql);
    } else {
      statement = connection.prepare(sql);
      if (cache.size >= SQLITE_STATEMENT_CACHE) {
        const oldest = cache.keys().next().value as string;
        cache.delete(oldest);
      }
    }
    cache.set(sql, statement);
    return statement;
  }

  private async runSqlite(
    sql: string,
    values: unknown[],
  ): Promise<{ rows: Record<string, unknown>[]; count: number }> {
    const expanded = expandArrays(sql, values);
    // As Knex's better-sqlite3 client binds them: a Date as its time, a boolean as 0/1.
    const params = expanded.values.map(sqliteValue);
    this.knex.emit?.('query', { method: 'raw', sql: expanded.sql, bindings: params });
    const connection = (await this.knex.client.acquireConnection()) as SqliteConnection;
    try {
      const statement = this.sqliteStatement(connection, expanded.sql);
      if (statement.reader) {
        const rows = statement.all(params);
        return { rows, count: rows.length };
      }
      return { rows: [], count: statement.run(params).changes };
    } finally {
      await this.knex.client.releaseConnection(connection);
    }
  }

  private async runMysql(
    sql: string,
    values: unknown[],
  ): Promise<{ rows: Record<string, unknown>[]; count: number; insertId?: number }> {
    const expanded = expandArrays(sql, values);
    const text = backquoted(expanded.sql);
    this.knex.emit?.('query', { method: 'raw', sql: text, bindings: expanded.values });
    const connection = (await this.knex.client.acquireConnection()) as MysqlConnection;
    try {
      const result = await new Promise<unknown>((resolve, reject) => {
        connection.query({ sql: text }, expanded.values, (err, rows) =>
          err ? reject(err) : resolve(rows),
        );
      });
      if (Array.isArray(result)) {
        return { rows: result as Record<string, unknown>[], count: result.length };
      }
      const ok = result as { affectedRows?: number; insertId?: number };
      return { rows: [], count: Number(ok.affectedRows ?? 0), insertId: Number(ok.insertId ?? 0) };
    } finally {
      await this.knex.client.releaseConnection(connection);
    }
  }

  /** {@link run}'s rows. */
  async rows(text: string, values: unknown[]): Promise<Record<string, unknown>[]> {
    return (await this.run(text, values)).rows;
  }
}

/** How many rewritten texts each of the caches below keeps before starting over. */
const TEXT_CACHE_MAX = 2_000;

/** A binding as Knex's better-sqlite3 client binds it: a Date as its time, a boolean as 0/1. */
function sqliteValue(v: unknown): unknown {
  if (v instanceof Date) return v.valueOf();
  if (typeof v === 'boolean') return Number(v);
  return v === undefined ? null : v;
}

/** {@link expandArrays}'s rewritten texts, by text and array lengths. */
const expandedTexts = new Map<string, string>();

/**
 * `sql` with each `= any(?)` whose binding is an array turned into `in (?, …)` over its items (or
 * `in (null)`, which matches nothing, for an empty one), and the bindings flattened to match: what
 * SQLite and MySQL take for Postgres's array comparison.
 */
function expandArrays(sql: string, values: unknown[]): { sql: string; values: unknown[] } {
  if (!values.some(Array.isArray)) return { sql, values };
  const lengths = values.map((v) => (Array.isArray(v) ? v.length : -1)).join(',');
  const key = `${lengths}\u0000${sql}`;
  let text = expandedTexts.get(key);
  if (text === undefined) {
    const parts = sql.split('?');
    text = parts[0] as string;
    values.forEach((v, i) => {
      if (Array.isArray(v)) {
        const anyOpen = /=\s*any\($/i;
        const next = parts[i + 1] as string;
        if (!anyOpen.test(text as string) || !next.startsWith(')')) {
          throw new Error(`hot path: an array binding outside "= any(?)" in: ${sql}`);
        }
        text = `${(text as string).replace(anyOpen, 'in (')}${v.length ? v.map(() => '?').join(', ') : 'null'}`;
      } else {
        text += '?';
      }
      text += parts[i + 1] as string;
    });
    // Array lengths vary (wait positions, a batch's ids): the cache is reset rather than grown.
    if (expandedTexts.size >= TEXT_CACHE_MAX) expandedTexts.clear();
    expandedTexts.set(key, text);
  }
  return { sql: text, values: values.flatMap((v) => (Array.isArray(v) ? v : [v])) };
}

/** MySQL texts: the double-quoted identifiers backquoted (outside `'…'` literals), once per text. */
const backquotedTexts = new Map<string, string>();
function backquoted(sql: string): string {
  let text = backquotedTexts.get(sql);
  if (text === undefined) {
    let out = '';
    let literal = false;
    for (const ch of sql) {
      if (ch === "'") literal = !literal;
      out += !literal && ch === '"' ? '`' : ch;
    }
    text = out;
    if (backquotedTexts.size >= TEXT_CACHE_MAX) backquotedTexts.clear();
    backquotedTexts.set(sql, text);
  }
  return text;
}

/** Statement texts with `?` placeholders, numbered once (`$1`, `$2`, …). */
const numberedTexts = new Map<string, string>();
function numbered(sql: string): string {
  let text = numberedTexts.get(sql);
  if (text === undefined) {
    let n = 0;
    text = sql.replace(/\?/g, () => {
      n += 1;
      return `$${n}`;
    });
    numberedTexts.set(sql, text);
  }
  return text;
}

/** A quoted identifier. */
export const quote = (name: string): string => `"${name.replace(/"/g, '""')}"`;
