import type { Database } from '@adonisjs/lucid/database';
import { assertSchemaSupported, qualify, validateSchemaName } from '../sql-schema.js';
import {
  type CreateDurableTablesOptions,
  createDurableTables,
  DURABLE_TABLES,
} from './lucid-schema.js';

/** What {@link migrateDurableTo2} changed (or, with `dryRun`, would change). */
export interface DurableMigrationReport {
  /** Runs with no namespace (`NULL` or `''`) set to `'default'`. */
  namespacesBackfilled: number;
  /** Search-attribute rows of runs that no longer exist, deleted. */
  orphanAttributesDeleted: number;
  /** Whether the additive schema repair ran (`createDurableTables`); `false` with `dryRun`. */
  schemaRepaired: boolean;
}

/**
 * Move a 1.x durable database to what 2.0 expects. Idempotent, additive and safe to run while 1.x
 * engines are still serving the same database (it changes nothing a 1.x engine reads differently):
 *
 * 1. The additive schema repair (`createDurableTables`): every later-wave column and index a 1.x
 *    install created with `autoSchema: false` or an old migration may lack. 2.0 reads every column
 *    of the 2.0 schema without probing for it first.
 * 2. Runs whose `namespace` is `NULL` or `''` (rows written before the column existed, or by a build
 *    that wrote `''`) get `'default'`: 1.x treated them as belonging to every namespace, 2.0 treats a
 *    run's namespace as authoritative.
 * 3. Search-attribute rows whose run is gone are deleted: 2.0's `createRun` no longer clears the
 *    attribute rows of a previous run with the same id on every insert.
 *
 * The run history (checkpoints, waiters, buffered signals/events, schedules) is unchanged between
 * 1.x and 2.0: in-flight runs continue on 2.0 as they are, nothing to drain or rewrite. Batches of
 * `batchSize` rows keep each statement short on a large table.
 */
export async function migrateDurableTo2(
  db: Database,
  connectionName?: string,
  options: CreateDurableTablesOptions & { dryRun?: boolean; batchSize?: number } = {},
): Promise<DurableMigrationReport> {
  const connection = db.connection(connectionName);
  const schema = validateSchemaName(options.schema, 'migrateDurableTo2');
  assertSchemaSupported(connection, schema, 'migrateDurableTo2');
  const runs = qualify(schema, DURABLE_TABLES.runs);
  const attributes = qualify(schema, DURABLE_TABLES.attributes);
  const batch = Math.max(1, options.batchSize ?? 5_000);
  const report: DurableMigrationReport = {
    namespacesBackfilled: 0,
    orphanAttributesDeleted: 0,
    schemaRepaired: false,
  };
  if (!options.dryRun) {
    const { dryRun: _dryRun, batchSize: _batchSize, ...schemaOptions } = options;
    await createDurableTables(db, connectionName, schemaOptions);
    report.schemaRepaired = true;
  }

  const unnamespaced = () =>
    connection.from(runs).where((q) => q.whereNull('namespace').orWhere('namespace', ''));
  if (options.dryRun) {
    const row = (await unnamespaced().count('* as n').first()) as { n: number | string } | null;
    report.namespacesBackfilled = Number(row?.n ?? 0);
  } else {
    for (;;) {
      const ids = (await unnamespaced().select('id').limit(batch)) as Array<{ id: string }>;
      if (ids.length === 0) break;
      await connection
        .from(runs)
        .whereIn(
          'id',
          ids.map((r) => r.id),
        )
        .update({ namespace: 'default' });
      report.namespacesBackfilled += ids.length;
      if (ids.length < batch) break;
    }
  }

  const orphans = () =>
    connection.from(attributes).whereNotExists((q) =>
      q
        .from(runs)
        .select(connection.raw('1'))
        .whereRaw('?? = ??', [`${runs}.id`, `${attributes}.run_id`]),
    );
  if (options.dryRun) {
    const row = (await orphans().countDistinct('run_id as n').first()) as {
      n: number | string;
    } | null;
    report.orphanAttributesDeleted = Number(row?.n ?? 0);
  } else {
    for (;;) {
      const ids = (await orphans().distinct('run_id').limit(batch)) as Array<{ run_id: string }>;
      if (ids.length === 0) break;
      const deleted = await connection
        .from(attributes)
        .whereIn(
          'run_id',
          ids.map((r) => r.run_id),
        )
        .delete();
      report.orphanAttributesDeleted += typeof deleted === 'number' ? deleted : ids.length;
      if (ids.length < batch) break;
    }
  }
  return report;
}
