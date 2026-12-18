/**
 * The benches' database, on any dialect the Lucid store supports: `BENCH_DB=postgres` (default,
 * `DURABLE_PG_URL`), `mysql` (`DURABLE_MYSQL_URL`, `mysql://user:password@host:port`) or `sqlite`
 * (a `better-sqlite3` file under BENCH_SQLITE_DIR, default the OS temp dir; one connection per process).
 *
 * Statements are counted on the Knex client's `query` event, which every dialect emits for every
 * statement (the Postgres hot path announces its constant SQL there too), transaction BEGIN/COMMIT
 * included. Imported by the bench scripts; not part of the suite.
 */
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Emitter } from '@adonisjs/core/events';
import { Logger } from '@adonisjs/core/logger';
import { Database } from '@adonisjs/lucid/database';

export const DIALECT = process.env.BENCH_DB ?? 'postgres';
const PG_URL = process.env.DURABLE_PG_URL ?? 'postgres://postgres:pg@127.0.0.1:55871/durable';
const MYSQL_URL = process.env.DURABLE_MYSQL_URL ?? 'mysql://root:pg@127.0.0.1:3306';

/** Open the bench database `name` (a Postgres schema, a MySQL database, a SQLite file). */
export async function openDb(name, pool = 10) {
  let connection;
  if (DIALECT === 'postgres') {
    connection = {
      client: 'pg',
      connection: { connectionString: PG_URL },
      searchPath: [name],
      pool: { min: 0, max: pool },
    };
  } else if (DIALECT === 'mysql') {
    const u = new URL(MYSQL_URL);
    connection = {
      client: 'mysql2',
      connection: {
        host: u.hostname,
        port: u.port ? Number(u.port) : 3306,
        user: decodeURIComponent(u.username),
        password: decodeURIComponent(u.password),
        ...(name ? { database: name } : {}),
      },
      pool: { min: 0, max: pool },
    };
  } else if (DIALECT === 'sqlite') {
    connection = {
      client: 'better-sqlite3',
      connection: { filename: join(process.env.BENCH_SQLITE_DIR ?? tmpdir(), `${name}.sqlite3`) },
      useNullAsDefault: true,
      pool: { min: 1, max: 1 },
    };
  } else {
    throw new Error(`BENCH_DB=${DIALECT}: expected postgres, mysql or sqlite`);
  }
  const db = new Database(
    { connection: 'bench', connections: { bench: connection } },
    new Logger({ enabled: false }),
    new Emitter(undefined),
  );
  if (DIALECT === 'sqlite') {
    await db.rawQuery('pragma journal_mode = wal');
    await db.rawQuery('pragma busy_timeout = 10000');
  }
  return db;
}

/** Drop and recreate the bench database `name` (empty). */
export async function resetDb(name) {
  if (DIALECT === 'sqlite') {
    const { rm } = await import('node:fs/promises');
    for (const suffix of ['', '-wal', '-shm']) {
      await rm(join(process.env.BENCH_SQLITE_DIR ?? tmpdir(), `${name}.sqlite3${suffix}`), {
        force: true,
      });
    }
    return;
  }
  const admin = await openDb(DIALECT === 'postgres' ? 'public' : undefined, 1);
  if (DIALECT === 'postgres') {
    await admin.rawQuery(`DROP SCHEMA IF EXISTS ${name} CASCADE`);
    await admin.rawQuery(`CREATE SCHEMA ${name}`);
  } else {
    await admin.rawQuery(`DROP DATABASE IF EXISTS \`${name}\``);
    await admin.rawQuery(`CREATE DATABASE \`${name}\``);
  }
  await admin.manager.closeAll();
}

/**
 * Count `db`'s statements (and, with `log`, keep them by text). `count()` is the total so far,
 * `clear()` restarts it, `top(n)` lists the most frequent texts.
 */
export function countStatements(db, log = process.env.BENCH_SQL_LOG === '1') {
  let n = 0;
  const texts = log ? new Map() : undefined;
  const client = db.connection().getWriteClient();
  client.on('query', (q) => {
    n += 1;
    if (texts) {
      const text = String(q.sql ?? '?').slice(0, 200);
      texts.set(text, (texts.get(text) ?? 0) + 1);
    }
  });
  return {
    count: () => n,
    clear: () => {
      n = 0;
      texts?.clear();
    },
    top: (k = 40) => (texts ? [...texts].sort((a, b) => b[1] - a[1]).slice(0, k) : []),
  };
}
