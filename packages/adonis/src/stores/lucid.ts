import { AsyncLocalStorage } from 'node:async_hooks';
import type { Database } from '@adonisjs/lucid/database';
import type {
  QueryClientContract,
  TransactionClientContract,
} from '@adonisjs/lucid/types/database';
import { RunAlreadyExistsError } from '../errors.js';
import type {
  AttributeFilter,
  BeginTurnOptions,
  BufferedSignalRow,
  CheckpointNameKind,
  CheckpointQuery,
  CheckpointStat,
  ChildWait,
  RunFacetQuery,
  RunFacetRow,
  RunQuery,
  RunStatus,
  RunValueAxis,
  RunValueFacetOptions,
  RunValueFacetRow,
  ScheduleQuery,
  ScheduleRecord,
  SettledStepResult,
  SettleLease,
  SettleTurnOptions,
  SignalWaiter,
  StateStore,
  StepCheckpoint,
  StepResultSettlement,
  StepSettlement,
  TurnSettle,
  TurnStart,
  WakeBus,
  WorkflowRun,
} from '../interfaces.js';
import { RECOVERABLE_RUN_STATUSES, SETTLEABLE_RUN_STATUSES, turnStartKey } from '../interfaces.js';
import { namespaceFilterValues, normalizeNamespace } from '../namespaces.js';
import { mergeRunFacetRows } from '../run-facets.js';
import { runPageWindow } from '../run-pagination.js';
import {
  axisIsRunColumn,
  mergeRunValueFacetRows,
  RUN_VALUE_FACET_LIMIT,
  RUN_VALUE_FACET_SCAN,
  runValueFacetsFromRuns,
} from '../run-value-facets.js';
import {
  attributeColumnFor,
  attributeOperand,
  attributeOperands,
  normalizeAttributeRows,
  sqlComparator,
} from '../search-attributes.js';
import {
  SINGLETON_ACTIVE_STATUSES,
  SINGLETON_ADMITTED_TAG,
  SINGLETON_RESERVED_TAGS,
  settlesTerminally,
  singletonAdmissionDenialPatch,
  singletonAdmissionTags,
  withoutAdmission,
} from '../singleton-admission.js';
import {
  assertSchemaSupported,
  hasColumn,
  hasTable,
  qualify,
  qualifyAll,
  schemaExists as schemaExistsIn,
  validateSchemaName,
} from '../sql-schema.js';
import { GroupCommit } from './group-commit.js';
import {
  CHECKPOINT_COLUMNS_BUT_INPUT,
  type CheckpointRow,
  checkpointToRow,
  parseJsonColumn,
  type RunRow,
  rowToCheckpoint,
  rowToRun,
  rowToSignalWaiter,
  runPatchToRow,
  runToRow,
  SETTLED_CHECKPOINT_COLUMNS,
  settlementToRow,
} from './lucid-mappers.js';
import { LucidPgHotPath, quote } from './lucid-pg-hot-path.js';
import { LucidRawPath, type RawResult } from './lucid-raw-path.js';
import {
  createDurableTables,
  DURABLE_SCHEMA_META_TABLE,
  DURABLE_TABLES,
  LIFECYCLE_PENDING_INDEXED_TAG,
  LIFECYCLE_PENDING_PREDICATE,
} from './lucid-schema.js';
import { createPgWakeBus, type PgWakeBusOptions } from './lucid-wake-bus.js';

/** A Lucid query client — either the connection client or a transaction client. */
type Client = QueryClientContract | TransactionClientContract;

/**
 * Lucid's chainable query-builder type isn't exported precisely enough to type a sub-query callback,
 * so the EXISTS-subquery builder uses this single escape hatch. Confined to {@link
 * LucidStateStore.applyAttributeExists}.
 */
// biome-ignore lint/suspicious/noExplicitAny: Lucid's query-builder type isn't exported precisely.
type AnyQuery = any;

export interface LucidStateStoreOptions {
  /**
   * The Lucid connection name to use. Defaults to the connection's primary (the `Database` default).
   * Pass this if the durable tables live on a dedicated connection.
   */
  connectionName?: string;
  /**
   * Confine the store's RUN reads to one namespace (`getRun`, `listRuns`, `countRuns`, the facet
   * queries and the recovery/dispatch/timer scans): a tenant-boundary view. Writes stay unscoped.
   * Omit (or `{ namespace: undefined }`) for the operator view that sees every namespace. The
   * `scopeReads` config option builds this from `namespace` via {@link LucidStateStore.withScope}.
   */
  scope?: { namespace?: string | undefined } | undefined;
  /**
   * MySQL/MariaDB: the collation `ensureSchema` creates and aligns the durable tables to (see
   * `CreateDurableTablesOptions.collation`). Ignored on other dialects.
   */
  collation?: string | undefined;
  /**
   * Postgres: send the statements of a workflow's hot path (the ones every step runs) as NAMED
   * prepared statements, parsed once per connection. Needs a direct connection or a pooler that
   * supports protocol-level prepared statements (PgBouncer in transaction mode before 1.21 does not).
   * Default off. Ignored on other dialects.
   */
  preparedStatements?: boolean | undefined;
  /**
   * The database schema the durable tables live in (a database on MySQL). Every statement the store
   * issues names it, so the connection's own default is left alone; `ensureSchema` creates it. Omit
   * for the connection's current schema. Not supported on SQLite (the constructor throws).
   */
  schema?: string | undefined;
}

/**
 * A production-grade, persistent `StateStore` backed by AdonisJS **Lucid** (Knex). Runs, checkpoints,
 * timers, signal waiters, run attributes and recovery leases live in SQL, so durable state survives
 * restarts and works across processes — the behavioral twin of core's `InMemoryStateStore`.
 *
 * Portable across SQLite / Postgres / MySQL: JSON payloads are stored as TEXT (serialized here) and
 * all timestamps are epoch-ms integers, so there's no dependency on a dialect's native JSON/date type.
 *
 * Usually you don't construct this directly: `config/durable.ts` selects it via
 * `stores.lucid({ ... })` and the provider builds it for you.
 */
export class LucidStateStore implements StateStore {
  private readonly db: Database;
  private readonly connectionName: string | undefined;
  private readonly options: LucidStateStoreOptions;
  /** The namespace run reads are fenced to, or undefined for the operator view. */
  private readonly scopeNamespace: string | undefined;
  /** The schema the tables live in, or undefined for the connection's current one. */
  private readonly schema: string | undefined;
  /** The durable table names, qualified with {@link schema}, for the query builder. */
  private readonly t: { [K in keyof typeof DURABLE_TABLES]: string };
  /** The Postgres hot path's statements over {@link t}. */
  private readonly sql: HotStatements;

  /** The two writes of every dispatched step, grouped across runs (see `group-commit.ts`). */
  private readonly settles = new GroupCommit<LeasedSettle, SettledStepResult | null | undefined>(
    (batch) => this.commitSettles(batch),
    ({ lease }) => `${lease.owner}\n${lease.namespaces?.join() ?? '*'}`,
    ({ result }) => result.runId,
  );
  private readonly parks = new GroupCommit<ParkedTurn, TurnSettle>(
    (batch) => this.commitParks(batch),
    ({ owner, expectedStatuses }) => `${owner}\n${expectedStatuses.join()}`,
    ({ runId }) => runId,
  );

  constructor(db: Database, options: LucidStateStoreOptions = {}) {
    this.db = db;
    this.connectionName = options.connectionName;
    this.options = options;
    this.scopeNamespace = options.scope?.namespace;
    this.schema = validateSchemaName(options.schema, 'stores.lucid');
    if (this.schema !== undefined)
      assertSchemaSupported(this.client(), this.schema, 'stores.lucid');
    this.t = qualifyAll(DURABLE_TABLES, this.schema);
    this.sql = hotStatements(this.schema);
  }

  /**
   * A store over the same `Database` whose run reads are confined to `scope.namespace` (see
   * {@link LucidStateStoreOptions.scope}). `{ namespace: undefined }` is the unscoped operator view.
   */
  withScope(scope: { namespace?: string | undefined }): LucidStateStore {
    return new LucidStateStore(this.db, { ...this.options, scope });
  }

  /** Fence a runs-table read to the store's scope (no-op for the operator view). */
  private fenced<Q extends { andWhere(column: string, value: unknown): unknown }>(q: Q): Q {
    if (this.scopeNamespace !== undefined) {
      (q as unknown as AnyQuery).whereIn('namespace', namespaceFilterValues(this.scopeNamespace));
    }
    return q;
  }

  /** The base query client (or a named connection's), used unless an explicit tx client is passed. */
  private client(): QueryClientContract {
    return this.connectionName ? this.db.connection(this.connectionName) : this.db.connection();
  }

  /**
   * A {@link WakeBus} over this store's Postgres database (`LISTEN/NOTIFY`, one dedicated listening
   * connection; see `lucid-wake-bus.ts`), or `undefined` on another dialect. The caller owns it and
   * closes it on shutdown. Nothing creates one unless asked (`wakeups: 'push'` in the config).
   */
  createWakeBus(
    options: Omit<PgWakeBusOptions, 'connectionName' | 'schema'> = {},
  ): WakeBus | undefined {
    return createPgWakeBus(this.db, {
      ...options,
      connectionName: this.connectionName,
      schema: this.schema,
    });
  }

  /**
   * The Postgres hot path (see `lucid-pg-hot-path.ts`): the statements a turn and a step result run
   * on every step, as constant SQL. `undefined` on any other dialect, with Lucid's `debug` on, or
   * under a (global) transaction. Resolved per call, like {@link client}.
   */
  private hot(): LucidPgHotPath | undefined {
    // Not on a transaction (an app's global one): see `LucidPgHotPath.for`.
    return LucidPgHotPath.for(this.client(), {
      preparedStatements: this.options.preparedStatements,
    });
  }

  /**
   * The hot reads with explicit column lists: each table's base columns plus the later-wave ones it
   * has, probed once (an older schema without them keeps working) and again after this store's own
   * {@link ensureSchema}. A column another process adds later is not read until the next probe, and a
   * statement already prepared keeps its shape.
   */
  private hotReadStatements: Promise<HotReads> | undefined;
  private hotReads(hot: LucidPgHotPath): Promise<HotReads> {
    this.hotReadStatements ??= this.optionalColumnsPresent(hot)
      .then((present) => {
        const has = (table: string) => (c: string) => present.has(`${table}.${c}`);
        const runCols = [
          ...RUN_BASE_COLUMNS,
          ...RUN_OPTIONAL_COLUMNS.filter(has(DURABLE_TABLES.runs)),
        ];
        const checkpointCols = [
          ...CHECKPOINT_BASE_COLUMNS,
          ...CHECKPOINT_OPTIONAL_COLUMNS.filter(has(DURABLE_TABLES.checkpoints)),
        ];
        return this.sql.reads(runCols.map(quote).join(', '), checkpointCols.map(quote).join(', '));
      })
      .catch((error: unknown) => {
        this.hotReadStatements = undefined; // a failed probe is retried, never cached
        throw error;
      });
    return this.hotReadStatements;
  }

  /**
   * Which of the later-wave columns the runs and checkpoints tables have (`<table>.<column>`): one
   * `information_schema` read on Postgres, a probe per column elsewhere (once per store).
   */
  private async optionalColumnsPresent(hot: LucidPgHotPath): Promise<Set<string>> {
    if (hot.dialect === 'postgres') {
      const rows = await hot.rows(COLUMNS_PRESENT_SQL, [
        this.schema ?? null,
        [DURABLE_TABLES.runs, DURABLE_TABLES.checkpoints],
        [...RUN_OPTIONAL_COLUMNS, ...CHECKPOINT_OPTIONAL_COLUMNS],
      ]);
      return new Set(rows.map((r) => `${String(r.table_name)}.${String(r.column_name)}`));
    }
    const present = new Set<string>();
    const client = this.client();
    for (const [table, columns] of [
      [DURABLE_TABLES.runs, RUN_OPTIONAL_COLUMNS],
      [DURABLE_TABLES.checkpoints, CHECKPOINT_OPTIONAL_COLUMNS],
    ] as const) {
      for (const column of columns) {
        if (await hasColumn(client, this.schema, table, column)) present.add(`${table}.${column}`);
      }
    }
    return present;
  }

  /** Idempotently provision the durable tables (called on boot when `autoSchema` is on). */
  async ensureSchema(): Promise<void> {
    await createDurableTables(this.db, this.connectionName, {
      ...(this.options.collation !== undefined ? { collation: this.options.collation } : {}),
      ...(this.schema !== undefined ? { schema: this.schema } : {}),
    });
    // The tables may have gained columns: the next hot read probes them again.
    this.hotReadStatements = undefined;
    this.foldable = undefined;
  }

  /** The database schema the store's tables live in, or `undefined` for the connection's current one. */
  get schemaName(): string | undefined {
    return this.schema;
  }

  /**
   * What `agora:doctor` reports for a store with a `schema`: whether the schema exists, which durable
   * tables are missing from it, which of `optionalTables` (tables other pieces create when they first
   * run, like the db transport's) are in it, and whether the connection can write there (a probe row
   * inserted into the schema marker table, in a transaction that is rolled back).
   */
  async inspectSchema(optionalTables: string[] = []): Promise<{
    schema: string | undefined;
    schemaExists: boolean;
    missingTables: string[];
    optionalPresent: string[];
    writeError: string | undefined;
  }> {
    const client = this.client();
    const schema = this.schema;
    const schemaExists = schema === undefined || (await schemaExistsIn(client, schema));
    const missingTables: string[] = [];
    for (const table of [...Object.values(DURABLE_TABLES), DURABLE_SCHEMA_META_TABLE]) {
      if (!schemaExists || !(await hasTable(client, schema, table))) missingTables.push(table);
    }
    const optionalPresent: string[] = [];
    if (schemaExists) {
      for (const table of optionalTables) {
        if (await hasTable(client, schema, table)) optionalPresent.push(table);
      }
    }
    let writeError: string | undefined;
    if (!missingTables.includes(DURABLE_SCHEMA_META_TABLE)) {
      const rollback = new Error('durable doctor probe rollback');
      try {
        await client.transaction(async (trx) => {
          await trx
            .insertQuery()
            .table(qualify(schema, DURABLE_SCHEMA_META_TABLE))
            .insert({ id: '__doctor_probe__', fingerprint: 'probe', applied_at: Date.now() });
          throw rollback;
        });
      } catch (error) {
        if (error !== rollback) writeError = error instanceof Error ? error.message : String(error);
      }
    }
    return { schema, schemaExists, missingTables, optionalPresent, writeError };
  }

  // --- runs ---------------------------------------------------------------

  /**
   * Insert the run, or reject with {@link RunAlreadyExistsError} when its id is taken. The insert
   * writes nothing on a conflict instead of failing, so a run that already exists never aborts a
   * surrounding transaction (an app's test `wrapInGlobalTransaction`, on Postgres).
   */
  async createRun(run: WorkflowRun): Promise<void> {
    if (normalizeAttributeRows(run.id, run.searchAttributes).length === 0) {
      // Nothing to index: the insert, then clear any attribute rows a deleted run of this id left.
      // The insert goes first, so a run that already exists keeps its rows. On Postgres both are one
      // statement: the delete is a data-modifying CTE keyed on the id the insert returned, so it
      // only runs when the insert wrote.
      const hot = this.hot();
      if (hot?.dialect === 'postgres') {
        const row = runToRow(run) as unknown as Record<string, unknown>;
        const keys = Object.keys(row);
        const inserted = await hot.rows(
          this.sql.insertRunIfAbsentClearingAttributes(keys),
          keys.map((k) => row[k]),
        );
        if (inserted.length === 0) throw new RunAlreadyExistsError(run.id);
        return;
      }
      const client = this.client();
      if (!(await insertIfAbsent(client, this.t.runs, runToRow(run), ['id']))) {
        throw new RunAlreadyExistsError(run.id);
      }
      await client.from(this.t.attributes).where('run_id', run.id).delete();
      return;
    }
    await this.client().transaction(async (trx) => {
      if (!(await insertIfAbsent(trx, this.t.runs, runToRow(run), ['id']))) {
        throw new RunAlreadyExistsError(run.id);
      }
      await this.reindexAttributes(trx, run.id, run.searchAttributes);
    });
  }

  /**
   * Run `write` in a transaction only when `patch` needs one: a terminal settle reads the run's tags
   * under a row lock to release its singleton slot, and new search attributes rewrite their rows
   * with the run's. Any other patch is one UPDATE, which needs no transaction around it.
   */
  private writeRun<T>(
    patch: Partial<WorkflowRun>,
    write: (client: Client) => Promise<T>,
  ): Promise<T> {
    if (!settlesTerminally(patch) && !('searchAttributes' in patch)) return write(this.client());
    return this.client().transaction((trx) => write(trx));
  }

  async updateRun(runId: string, patch: Partial<WorkflowRun>): Promise<void> {
    if (await this.settleTerminallyHot(runId, undefined, patch)) return;
    const hot = this.hotFor(patch);
    if (hot) {
      const row = await this.releaseSlot(this.client(), runId, patch);
      const keys = Object.keys(row);
      if (keys.length) {
        await hot.run(this.sql.updateRun(keys, false), [...keys.map((k) => row[k]), runId]);
      }
      return;
    }
    await this.writeRun(patch, async (trx) => {
      const row = await this.releaseSlot(trx, runId, patch);
      // Knex throws on an empty `.update({})`; skip the UPDATE when no mapped column changed.
      if (Object.keys(row).length) {
        await trx.from(this.t.runs).where('id', runId).update(row);
      }
      if ('searchAttributes' in patch) {
        await this.reindexAttributes(trx, runId, patch.searchAttributes);
      }
    });
  }

  async updateRunIf(
    runId: string,
    expectedStatuses: RunStatus[],
    patch: Partial<WorkflowRun>,
  ): Promise<boolean> {
    if (await this.settleTerminallyHot(runId, expectedStatuses, patch)) return true;
    return this.updateRunIfGeneral(runId, expectedStatuses, patch);
  }

  /** {@link updateRunIf} without its one-statement terminal settle. */
  private async updateRunIfGeneral(
    runId: string,
    expectedStatuses: RunStatus[],
    patch: Partial<WorkflowRun>,
  ): Promise<boolean> {
    const hot = this.hotFor(patch);
    if (hot) {
      const row = await this.releaseSlot(this.client(), runId, patch);
      const keys = Object.keys(row);
      if (keys.length === 0) {
        const found = await hot.rows(this.sql.runInStatuses, [runId, expectedStatuses]);
        return found.length > 0;
      }
      const { count } = await hot.run(this.sql.updateRun(keys, true), [
        ...keys.map((k) => row[k]),
        runId,
        expectedStatuses,
      ]);
      return count === 1;
    }
    return this.writeRun(patch, async (trx) => {
      const row = await this.releaseSlot(trx, runId, patch);
      let applied: boolean;
      if (Object.keys(row).length) {
        // The status predicate lives IN the UPDATE's WHERE clause, alongside `updateRun`'s existing
        // structure — the database arbitrates, not a prior JS read. Two racing writers can never both
        // report `true` for the same row.
        const affected = await trx
          .from(this.t.runs)
          .where('id', runId)
          .whereIn('status', expectedStatuses)
          .update(row);
        applied = rowsAffected(affected) === 1;
      } else {
        // Knex throws on an empty `.update({})`. Nothing to write, but the predicate's outcome is
        // still observable: report whether it would have matched, without mutating anything.
        const current = await trx
          .from(this.t.runs)
          .where('id', runId)
          .whereIn('status', expectedStatuses)
          .first();
        applied = !!current;
      }
      if (applied && 'searchAttributes' in patch) {
        await this.reindexAttributes(trx, runId, patch.searchAttributes);
      }
      return applied;
    });
  }

  /**
   * A terminal settle (no search attributes) on the Postgres hot path, as ONE statement instead of
   * `BEGIN` + `SELECT tags … FOR UPDATE` + `UPDATE` + `COMMIT`. A patch carrying its own `tags` has
   * the singleton markers stripped from them in JS, as {@link releaseSlot} does. Without `tags`, the
   * UPDATE only matches a row whose stored tags carry no singleton marker: such a run holds no slot,
   * so there is nothing to release and the tags stay as they are, and the database checks it in the
   * same statement that writes (an admission committing concurrently makes the row not match).
   *
   * `true` when the write was applied. `undefined` when this path does not apply or did not match
   * (a marker in the tags, a status outside `expectedStatuses`, a missing row): the caller then runs
   * its general path, which decides the status and releases the slot exactly as before.
   */
  private async settleTerminallyHot(
    runId: string,
    expectedStatuses: RunStatus[] | undefined,
    patch: Partial<WorkflowRun>,
    owner?: string,
    extras?: { probe?: { token: string; prefix: string } | undefined; woken: boolean },
  ): Promise<TerminalWrite | undefined> {
    if (!settlesTerminally(patch) || 'searchAttributes' in patch) return undefined;
    const hot = this.hot();
    if (!hot && !this.oneStatementDialect()) return undefined;
    const ownTags = 'tags' in patch;
    const row = await this.releaseSlot(this.client(), runId, patch, !ownTags);
    const keys = Object.keys(row);
    if (keys.length === 0) return undefined;
    if (owner !== undefined && (keys.includes('locked_by') || keys.includes('locked_until'))) {
      return undefined;
    }
    if (!hot) {
      // Any other dialect: the same one UPDATE, built by Knex.
      const client = this.client();
      const knex = client.getWriteClient();
      const q = client.from(this.t.runs).knexQuery.where('id', runId);
      if (expectedStatuses !== undefined) q.whereIn('status', expectedStatuses);
      if (!ownTags) {
        q.andWhere((w) => {
          w.whereNull('tags').orWhere((marks) => {
            for (const tag of SINGLETON_RESERVED_TAGS) {
              marks.andWhere('tags', 'not like', `%${JSON.stringify(tag)}%`);
            }
          });
        });
      }
      const values: Record<string, unknown> = { ...row };
      if (owner !== undefined) {
        // `locked_until` first: MySQL's SET sees the values assigned before it in the same UPDATE.
        values.locked_until = knex.raw('case when ?? = ? then null else ?? end', [
          'locked_by',
          owner,
          'locked_until',
        ]);
        values.locked_by = knex.raw('case when ?? = ? then null else ?? end', [
          'locked_by',
          owner,
          'locked_by',
        ]);
      }
      return rowsAffected(await q.update(values)) === 1 ? {} : undefined;
    }
    const sql = this.sql.settleRun(
      keys,
      expectedStatuses !== undefined,
      !ownTags,
      owner !== undefined,
    );
    const binds = [
      ...keys.map((k) => row[k]),
      ...(owner !== undefined ? [owner, owner] : []),
      runId,
      ...(expectedStatuses !== undefined ? [expectedStatuses] : []),
    ];
    const probe = extras?.probe;
    const woken = extras?.woken === true && (await this.hasWakeMarkerColumn());
    if (!probe && !woken) {
      return (await hot.run(sql, binds)).count === 1 ? {} : undefined;
    }
    if (hot.dialect === 'mysql') {
      // No RETURNING: the write, then one read of what the settle notifies.
      if ((await hot.run(sql, binds)).count !== 1) return undefined;
      return this.readTerminalExtras(hot, runId, probe, woken);
    }
    // Postgres and SQLite: read back in the same statement (RETURNING sees the written row).
    const waiters = quotedTable(this.schema, DURABLE_TABLES.signalWaiters);
    const returning = [
      woken ? `("wake_requested_at" is not null) as "woken"` : `null as "woken"`,
      ...(probe
        ? hot.dialect === 'postgres'
          ? [
              `exists(select 1 from ${waiters} as w where w."token" = ?) as "w_token"`,
              `exists(select 1 from ${waiters} as w where w."token" like ? escape '!') as "w_prefix"`,
            ]
          : // SQLite's LIKE ignores case: a byte-wise range instead.
            [
              `exists(select 1 from ${waiters} as w where w."token" = ?) as "w_token"`,
              `exists(select 1 from ${waiters} as w where w."token" >= ? and w."token" < ?) as "w_prefix"`,
            ]
        : []),
    ].join(', ');
    const rows = await hot.rows(`${sql} returning ${returning}`, [
      ...binds,
      ...(probe
        ? hot.dialect === 'postgres'
          ? [probe.token, `${escapeLike(probe.prefix)}%`]
          : [probe.token, probe.prefix, `${probe.prefix}${String.fromCodePoint(0x10ffff)}`]
        : []),
    ]);
    const got = rows[0];
    if (!got) return undefined;
    return {
      ...(woken ? { woken: truthy(got.woken) } : {}),
      ...(probe ? { waiters: { token: truthy(got.w_token), prefix: truthy(got.w_prefix) } } : {}),
    };
  }

  /** What a terminal settle notifies, read after its write (MySQL, no RETURNING). */
  private async readTerminalExtras(
    hot: LucidPgHotPath,
    runId: string,
    probe: { token: string; prefix: string } | undefined,
    woken: boolean,
  ): Promise<TerminalWrite> {
    const waiters = quotedTable(this.schema, DURABLE_TABLES.signalWaiters);
    const runs = quotedTable(this.schema, DURABLE_TABLES.runs);
    const cols = [
      ...(probe
        ? [
            `exists(select 1 from ${waiters} as w where w."token" = ?) as "w_token"`,
            `exists(select 1 from ${waiters} as w where w."token" like ? escape '!') as "w_prefix"`,
          ]
        : []),
      woken
        ? `(select "wake_requested_at" is not null from ${runs} where "id" = ?) as "woken"`
        : `null as "woken"`,
    ].join(', ');
    const [got] = await hot.rows(`select ${cols}`, [
      ...(probe ? [probe.token, `${escapeLike(probe.prefix)}%`] : []),
      ...(woken ? [runId] : []),
    ]);
    return {
      ...(woken ? { woken: truthy(got?.woken) } : {}),
      ...(probe ? { waiters: { token: truthy(got?.w_token), prefix: truthy(got?.w_prefix) } } : {}),
    };
  }

  /** See {@link StateStore.foldsTurnWrites}, where {@link canFold}; else each write on its own. */
  readonly foldsTurnWrites: boolean = true;

  /**
   * Whether the grouped step writes apply: a connection they run on, and tables with every later-wave
   * column (they name them all), probed once and again after {@link ensureSchema}.
   */
  private foldable: Promise<boolean> | undefined;
  private async canFold(): Promise<boolean> {
    const hot = this.hot();
    if (!hot || (hot.dialect !== 'postgres' && !this.raw())) return false;
    this.foldable ??= this.optionalColumnsPresent(hot).then(
      (present) =>
        RUN_OPTIONAL_COLUMNS.every((c) => present.has(`${DURABLE_TABLES.runs}.${c}`)) &&
        CHECKPOINT_OPTIONAL_COLUMNS.every((c) => present.has(`${DURABLE_TABLES.checkpoints}.${c}`)),
      () => {
        this.foldable = undefined; // a failed probe is retried, never cached
        return false;
      },
    );
    return this.foldable;
  }

  /** The driver connection itself on SQLite and MySQL (see `lucid-raw-path.ts`). */
  private raw(): LucidRawPath | undefined {
    return LucidRawPath.for(this.client());
  }

  async settleTurn(
    runId: string,
    owner: string,
    expectedStatuses: RunStatus[],
    patch: Partial<WorkflowRun>,
    opts: SettleTurnOptions,
  ): Promise<TurnSettle> {
    const waitSeqs = [...new Set(opts.waitSeqs ?? [])];
    if (opts.insert?.length) {
      const row = runPatchToRow(patch) as Record<string, unknown>;
      // A step-by-step run's suspend: grouped with those of other runs.
      if (
        opts.insert.length === 1 &&
        opts.release === 'unlessWakeRequested' &&
        Object.keys(row).length === PARK_COLUMNS.length &&
        PARK_COLUMNS.every((c) => c in row) &&
        (await this.canFold())
      ) {
        return this.parks.run({
          runId,
          owner,
          expectedStatuses,
          row,
          waitSeqs,
          step: checkpointToRow(opts.insert[0] as StepCheckpoint) as unknown as ParkedTurn['step'],
        });
      }
      // On their own, and first, as steps dispatched without this are.
      const run = await this.client().from(this.t.runs).where('id', runId).select('status').first();
      if (!run || !expectedStatuses.includes(run.status as RunStatus)) {
        return { applied: false, released: false, settledSeqs: [] };
      }
      const inserted: number[] = [];
      for (const cp of opts.insert) {
        if (await this.insertCheckpointIfAbsent(cp)) inserted.push(cp.seq);
      }
      const { insert: _written, ...rest } = opts;
      return {
        ...(await this.settleTurn(runId, owner, expectedStatuses, patch, rest)),
        inserted,
      };
    }
    const oneStatement =
      !('searchAttributes' in patch) &&
      !('lockedBy' in patch) &&
      !('lockedUntil' in patch) &&
      (this.hot() !== undefined || this.oneStatementDialect() !== undefined);
    if (oneStatement && opts.release === 'always' && settlesTerminally(patch)) {
      const done = await this.settleTerminallyHot(runId, expectedStatuses, patch, owner, {
        probe: opts.waiterProbe,
        woken: true,
      });
      if (done) {
        return {
          applied: true,
          released: true,
          settledSeqs: await this.settledAmong(runId, waitSeqs),
          ...done,
        };
      }
    } else if (oneStatement && opts.release === 'unlessWakeRequested') {
      const done = await this.suspendTurnReleasing(runId, expectedStatuses, patch, owner, waitSeqs);
      if (done) return done;
    }
    // Composed, as the engine does without the method: the outcome (deciding the status and
    // releasing a singleton slot as `updateRunIf` does), then the release, then the read-back.
    const applied = await this.updateRunIfGeneral(runId, expectedStatuses, patch);
    if (!applied) return { applied: false, released: false, settledSeqs: [] };
    let released = true;
    if (opts.release === 'always') await this.releaseRunLock(runId, owner);
    else released = await this.releaseRunLockUnlessWakeRequested(runId, owner);
    return { applied, released, settledSeqs: await this.settledAmong(runId, waitSeqs) };
  }

  /** The suspends of several runs, each with the `pending` row of the step it waits on. */
  private async commitParks(batch: ParkedTurn[]): Promise<TurnSettle[]> {
    const hot = this.hot();
    if (hot?.dialect === 'postgres') {
      const { sql, values } = parkTurnsSql(this.schema, batch);
      const rows = await hot.rows(sql, values);
      const byRun = new Map(rows.map((r) => [r.id as string, r]));
      return batch.map(({ runId, step }) => {
        const got = byRun.get(runId);
        if (!got) return { applied: false, released: false, settledSeqs: [] };
        return {
          applied: true,
          released: got.released === true,
          settledSeqs: parseSeqList(got.settled),
          woken: got.woken === true,
          inserted: got.inserted === true ? [step.seq] : [],
        };
      });
    }
    const raw = this.raw();
    if (raw?.dialect === 'sqlite') {
      const list = (xs: readonly unknown[]) => xs.map(() => '?').join(', ');
      const checkpoints = quotedTable(this.schema, DURABLE_TABLES.checkpoints);
      return raw.sqliteTransaction((exec) =>
        batch.map(({ runId, owner, expectedStatuses, row, waitSeqs, step }) => {
          const [got] = exec(
            `update ${quotedTable(this.schema, DURABLE_TABLES.runs)} set ${PARK_COLUMNS.map((c) => `"${c}" = ?`).join(', ')}, "locked_by" = case when "locked_by" = ? and "wake_requested_at" is null then null else "locked_by" end, "locked_until" = case when "locked_by" = ? and "wake_requested_at" is null then null else "locked_until" end where "id" = ? and "status" in (${list(expectedStatuses)}) returning ("locked_by" is null or "locked_by" <> ?) as "released", ("wake_requested_at" is not null) as "woken"${waitSeqs.length ? `, (select group_concat(c."seq") from ${checkpoints} as c where c."run_id" = ? and c."seq" in (${list(waitSeqs)}) and c."status" in ('completed', 'failed')) as "settled"` : ''}`,
            [
              ...PARK_COLUMNS.map((c) => row[c]),
              owner,
              owner,
              runId,
              ...expectedStatuses,
              owner,
              ...(waitSeqs.length ? [runId, ...waitSeqs] : []),
            ],
          ) as Record<string, unknown>[];
          if (!got) return { applied: false, released: false, settledSeqs: [] };
          const wrote = exec(
            insertAbsentSqlite(this.schema, Object.keys(step)),
            Object.values(step),
          );
          return {
            applied: true,
            released: got.released === 1,
            settledSeqs: parseSeqList(got.settled),
            woken: got.woken === 1,
            inserted: wrote === 1 ? [step.seq] : [],
          };
        }),
      );
    }
    return (raw as LucidRawPath).mysqlTransaction(async (exec) => {
      const out: TurnSettle[] = [];
      for (const { runId, owner, expectedStatuses, row, waitSeqs, step } of batch) {
        const settled = await this.settleTurnMysql(exec, runId, owner, expectedStatuses, row, {
          release: 'unlessWakeRequested',
          waitSeqs,
        });
        if (settled.applied) {
          const wrote = await exec(
            insertAbsentMysql(this.schema, Object.keys(step)),
            Object.values(step),
          );
          settled.inserted = wrote.insertId === 1 ? [] : [step.seq];
        }
        out.push(settled);
      }
      return out;
    });
  }

  /** {@link settleTurn} on MySQL, whose `UPDATE` returns nothing, through `exec`. */
  private async settleTurnMysql(
    exec: (sql: string, values: unknown[]) => Promise<RawResult>,
    runId: string,
    owner: string,
    expectedStatuses: RunStatus[],
    row: Record<string, unknown>,
    opts: SettleTurnOptions,
  ): Promise<TurnSettle> {
    const keys = Object.keys(row);
    const waitSeqs = [...new Set(opts.waitSeqs ?? [])];
    const unlessWake = opts.release === 'unlessWakeRequested';
    // No RETURNING: the outcome and the release in one UPDATE (assignments run left to right in
    // MySQL, so `locked_until` is computed before `locked_by` changes), then one read of what a
    // suspend needs back. A terminal settle needs nothing back.
    const keep = unlessWake ? ' and `wake_requested_at` is null' : '';
    const set = keys.map((k) => `\`${k}\` = ?`).join(', ');
    const statuses = expectedStatuses.map(() => '?').join(', ');
    const result = await exec(
      `update ${mysqlTable(this.schema, DURABLE_TABLES.runs)} set ${set}${keys.length ? ', ' : ''}\`locked_until\` = case when \`locked_by\` = ?${keep} then null else \`locked_until\` end, \`locked_by\` = case when \`locked_by\` = ?${keep} then null else \`locked_by\` end where \`id\` = ? and \`status\` in (${statuses})`,
      [...keys.map((k) => row[k]), owner, owner, runId, ...expectedStatuses],
    );
    const applied = result.count > 0;
    if (!applied) return { applied, released: false, settledSeqs: [] };
    const probe = opts.waiterProbe;
    if (!unlessWake && waitSeqs.length === 0) {
      if (!probe) return { applied, released: true, settledSeqs: [] };
      // One read answers both completion-time waiter lookups (the engine skips them on `false`).
      const waitersT = mysqlTable(this.schema, DURABLE_TABLES.signalWaiters);
      const found = await exec(
        `select exists(select 1 from ${waitersT} where \`token\` = ?) as w_token, exists(select 1 from ${waitersT} where \`token\` like ? escape '!') as w_prefix, (select \`wake_requested_at\` is not null from ${mysqlTable(this.schema, DURABLE_TABLES.runs)} where \`id\` = ?) as woken`,
        [probe.token, `${escapeLike(probe.prefix)}%`, runId],
      );
      const row = found.rows[0] as Record<string, unknown> | undefined;
      const truthy = (v: unknown) => v === true || v === 1 || v === '1';
      return {
        applied,
        released: true,
        settledSeqs: [],
        woken: truthy(row?.woken),
        waiters: { token: truthy(row?.w_token), prefix: truthy(row?.w_prefix) },
      };
    }
    const read = await exec(
      `select \`locked_by\` as locked_by${waitSeqs.length ? `, (select group_concat(c.\`seq\`) from ${mysqlTable(this.schema, DURABLE_TABLES.checkpoints)} as c where c.\`run_id\` = r.\`id\` and c.\`seq\` in (${waitSeqs.map(() => '?').join(', ')}) and c.\`status\` in ('completed', 'failed')) as settled` : ''} from ${mysqlTable(this.schema, DURABLE_TABLES.runs)} as r where r.\`id\` = ?`,
      [...waitSeqs, runId],
    );
    const got = read.rows[0] as { locked_by: string | null; settled?: string | null } | undefined;
    return {
      applied,
      released: got?.locked_by !== owner,
      settledSeqs: parseSeqList(got?.settled),
    };
  }

  /** The seqs among `seqs` of `runId` whose checkpoint is settled (`completed` or `failed`). */
  private async settledAmong(runId: string, seqs: number[]): Promise<number[]> {
    if (seqs.length === 0) return [];
    const rows = (await this.client()
      .from(this.t.checkpoints)
      .where('run_id', runId)
      .whereIn('seq', seqs)
      .whereIn('status', ['completed', 'failed'])
      .select('seq')) as Array<{ seq: number | string }>;
    return rows.map((r) => Number(r.seq)).sort((x, y) => x - y);
  }

  /**
   * The hot path for a run write of `patch`: one that needs no transaction (see {@link writeRun}),
   * on a connection that takes it.
   */
  private hotFor(patch: Partial<WorkflowRun>): LucidPgHotPath | undefined {
    if (settlesTerminally(patch) || 'searchAttributes' in patch) return undefined;
    return this.hot();
  }

  async pullRunWakesIn(runIds: string[], wakeAt: number): Promise<void> {
    if (runIds.length === 0) return;
    // Sorted, so two batches sharing runs take their row locks in the same order.
    const ids = [...new Set(runIds)].sort();
    await this.client()
      .from(this.t.runs)
      .whereIn('id', ids)
      .where('status', 'suspended')
      .andWhere((w) => w.whereNull('wake_at').orWhere('wake_at', '>', wakeAt))
      .update({ wake_at: wakeAt });
  }

  /** Whether the runs table has `awaiting_decision_task_id`, probed once per store and cached. */
  private decisionMarkerColumn: Promise<boolean> | undefined;
  private hasDecisionMarkerColumn(trx: Client): Promise<boolean> {
    // Probed on the caller's transaction: a single-connection pool (SQLite) has no other to use.
    this.decisionMarkerColumn ??= hasColumn(
      trx,
      this.schema,
      DURABLE_TABLES.runs,
      'awaiting_decision_task_id',
    ).catch(() => {
      this.decisionMarkerColumn = undefined; // a failed probe is retried, never cached
      return true;
    });
    return this.decisionMarkerColumn;
  }

  /**
   * The row patch for `patch`, plus — when it settles the run terminally — the run's tags without the
   * singleton admission marker, so a terminal settle releases the slot. The current tags are read
   * under a row lock (Postgres/MySQL) so an admission committing concurrently can't be overwritten
   * with a stale tag list.
   */
  private async releaseSlot(
    trx: Client,
    runId: string,
    patch: Partial<WorkflowRun>,
    keepStoredTags = false,
  ): Promise<Record<string, unknown>> {
    const row = runPatchToRow(patch);
    // A patch CLEARING the remote-workflow decision marker (cancel, requeue, settle) on a schema
    // that predates the column (`autoSchema: false`, an old migration): leave it out, as `runToRow`
    // does on insert — there is nothing to clear. Setting it still needs the column.
    if (
      'awaiting_decision_task_id' in row &&
      row.awaiting_decision_task_id == null &&
      !(await this.hasDecisionMarkerColumn(trx))
    ) {
      delete row.awaiting_decision_task_id;
    }
    // Same for the refused-wake marker.
    if (
      'wake_requested_at' in row &&
      row.wake_requested_at == null &&
      !(await this.hasWakeMarkerColumnIn(trx))
    ) {
      delete row.wake_requested_at;
    }
    if (!settlesTerminally(patch) || keepStoredTags) return row;
    let tags: string[] | undefined;
    if ('tags' in patch) {
      tags = patch.tags;
    } else {
      const q = trx.from(this.t.runs).where('id', runId).select('tags');
      if (locksRows(trx)) q.forUpdate();
      const current = (await q.first()) as Pick<RunRow, 'tags'> | null;
      tags = parseJsonColumn<string[]>(current?.tags, `${DURABLE_TABLES.runs}.tags`, runId);
    }
    const released = withoutAdmission(tags);
    return released ? { ...row, ...runPatchToRow({ tags: released }) } : row;
  }

  async tryAdmitSingleton(
    runId: string,
    tag: string,
    workflow: string,
    limit: number,
    retryWakeAt?: number,
  ): Promise<boolean> {
    return this.client().transaction(async (trx) => {
      // Every active run sharing the key. The tag LIKE may over-match (it is only a lock-scope
      // narrowing); the decision re-filters exactly.
      const sharing = () =>
        trx
          .from(this.t.runs)
          .where('workflow', workflow)
          .whereIn('status', SINGLETON_ACTIVE_STATUSES)
          .whereRaw(`tags like ? escape '!'`, [`%"${escapeLike(tag)}"%`]);
      let rows: RunRow[];
      if (locksRows(trx)) {
        // Lock the key's active rows in a stable order (no lock-order deadlock between two claims).
        // A competing claim blocks here until this one commits, then reads the committed holder.
        rows = (await sharing()
          .select(SINGLETON_ADMISSION_COLUMNS)
          .orderBy('id', 'asc')
          .forUpdate()) as RunRow[];
      } else {
        // SQLite has no row locks: take the database write lock FIRST with a no-op write, then read,
        // so no other connection or process can claim between this read and the write below.
        await sharing().update({ workflow });
        rows = (await sharing().select(SINGLETON_ADMISSION_COLUMNS)) as RunRow[];
      }
      const runs = rows.map(rowToRun);
      const tags = singletonAdmissionTags(runs, runId, tag, workflow, limit);
      if (!tags) {
        const parked = singletonAdmissionDenialPatch(runs, runId, tag, workflow, retryWakeAt);
        if (parked) {
          await trx.from(this.t.runs).where('id', runId).update(runPatchToRow(parked));
        }
        return false;
      }
      // Already a holder (a resumed turn): nothing to write.
      if (!runs.find((r) => r.id === runId)?.tags?.includes(SINGLETON_ADMITTED_TAG)) {
        await trx.from(this.t.runs).where('id', runId).update(runPatchToRow({ tags }));
      }
      return true;
    });
  }

  async getRun(runId: string): Promise<WorkflowRun | null> {
    const hot = this.hot();
    if (hot) {
      const sql = await this.hotReads(hot);
      const rows =
        this.scopeNamespace === undefined
          ? await hot.rows(sql.get, [runId])
          : await hot.rows(sql.getScoped, [runId, namespaceFilterValues(this.scopeNamespace)]);
      return rows[0] ? rowToRun(rows[0] as unknown as RunRow) : null;
    }
    const row = await this.fenced(this.client().from(this.t.runs).where('id', runId)).first();
    return row ? rowToRun(row as RunRow) : null;
  }

  async getRuns(runIds: string[]): Promise<WorkflowRun[]> {
    const ids = [...new Set(runIds)];
    if (ids.length === 0) return [];
    const rows = await this.fenced(this.client().from(this.t.runs).whereIn('id', ids));
    return (rows as RunRow[]).map(rowToRun);
  }

  async deleteRun(runId: string): Promise<void> {
    // Child rows first, then the run — checkpoints, signal waiters, attribute rows — all in one
    // transaction so a crash can't leave a half-deleted run. (Buffered signals are token-keyed,
    // not run-scoped, so they are not swept here.)
    await this.client().transaction(async (trx) => {
      await trx.from(this.t.checkpoints).where('run_id', runId).delete();
      await trx.from(this.t.signalWaiters).where('run_id', runId).delete();
      await trx.from(this.t.attributes).where('run_id', runId).delete();
      await trx.from(this.t.runs).where('id', runId).delete();
    });
  }

  async deleteRuns(runIds: string[]): Promise<void> {
    const ids = [...new Set(runIds)];
    if (ids.length === 0) return;
    // deleteRun's four statements, `IN (...)` over chunks that stay under every dialect's bind limit,
    // all in one transaction.
    await this.client().transaction(async (trx) => {
      for (let at = 0; at < ids.length; at += DELETE_RUNS_CHUNK) {
        const chunk = ids.slice(at, at + DELETE_RUNS_CHUNK);
        await trx.from(this.t.checkpoints).whereIn('run_id', chunk).delete();
        await trx.from(this.t.signalWaiters).whereIn('run_id', chunk).delete();
        await trx.from(this.t.attributes).whereIn('run_id', chunk).delete();
        await trx.from(this.t.runs).whereIn('id', chunk).delete();
      }
    });
  }

  // --- checkpoints --------------------------------------------------------

  async getCheckpoint(runId: string, seq: number): Promise<StepCheckpoint | null> {
    const hot = this.hot();
    if (hot) {
      const rows = await hot.rows((await this.hotReads(hot)).getCheckpoint, [runId, seq]);
      return rows[0] ? rowToCheckpoint(rows[0] as unknown as CheckpointRow) : null;
    }
    const row = await this.client()
      .from(this.t.checkpoints)
      .where('run_id', runId)
      .andWhere('seq', seq)
      .first();
    return row ? rowToCheckpoint(row as CheckpointRow) : null;
  }

  async getCheckpoints(runId: string, seqs: number[]): Promise<StepCheckpoint[]> {
    const unique = [...new Set(seqs)];
    const out: StepCheckpoint[] = [];
    for (let at = 0; at < unique.length; at += CHECKPOINT_BATCH) {
      const rows = (await this.client()
        .from(this.t.checkpoints)
        .where('run_id', runId)
        .whereIn('seq', unique.slice(at, at + CHECKPOINT_BATCH))) as CheckpointRow[];
      out.push(...rows.map(rowToCheckpoint));
    }
    return out.sort((a, b) => a.seq - b.seq);
  }

  async getCheckpointsForSettle(runId: string, seqs: number[]): Promise<StepCheckpoint[]> {
    const unique = [...new Set(seqs)];
    const hot = this.hot();
    if (hot && unique.length <= CHECKPOINT_BATCH) {
      const rows = await hot.rows(this.sql.checkpointsForSettle, [runId, unique]);
      return (rows as unknown as CheckpointRow[])
        .map(rowToCheckpoint)
        .sort((a, b) => a.seq - b.seq);
    }
    const out: StepCheckpoint[] = [];
    for (let at = 0; at < unique.length; at += CHECKPOINT_BATCH) {
      const rows = (await this.client()
        .from(this.t.checkpoints)
        .where('run_id', runId)
        .whereIn('seq', unique.slice(at, at + CHECKPOINT_BATCH))
        .select(...CHECKPOINT_COLUMNS_BUT_INPUT)) as CheckpointRow[];
      out.push(...rows.map(rowToCheckpoint));
    }
    return out.sort((a, b) => a.seq - b.seq);
  }

  async saveCheckpoint(checkpoint: StepCheckpoint): Promise<void> {
    // The hottest write (a local step writes its row twice): constant SQL on Postgres.
    const hot = this.hot();
    if (hot) {
      const row = checkpointToRow(checkpoint) as unknown as Record<string, unknown>;
      const keys = Object.keys(row);
      await hot.run(
        hot.dialect === 'mysql'
          ? this.sql.upsertCheckpointMysql(keys)
          : this.sql.upsertCheckpoint(keys),
        keys.map((k) => row[k] ?? null),
      );
      return;
    }
    await this.upsertCheckpoint(this.client(), checkpoint);
  }

  async saveCheckpoints(checkpoints: StepCheckpoint[]): Promise<void> {
    if (checkpoints.length === 0) return;
    // One multi-row upsert per chunk, in one transaction: a rejection writes nothing.
    await this.client().transaction(async (trx) => {
      for (let at = 0; at < checkpoints.length; at += CHECKPOINT_UPSERT_BATCH) {
        await upsertCheckpointRows(
          trx,
          this.t.checkpoints,
          checkpoints.slice(at, at + CHECKPOINT_UPSERT_BATCH),
        );
      }
    });
  }

  async saveCheckpointIfPending(checkpoint: StepCheckpoint): Promise<boolean> {
    return updateCheckpointIfPending(this.client(), this.t.checkpoints, checkpoint);
  }

  async renewCheckpointLease(
    runId: string,
    seq: number,
    expectedWakeAt: number | undefined,
    wakeAt: number | undefined,
  ): Promise<boolean> {
    // One guarded UPDATE: the row-level compare-and-set is atomic on every dialect, so a result or a
    // re-dispatch committed since the caller's read makes this match nothing.
    const query = this.client()
      .from(this.t.checkpoints)
      .where('run_id', runId)
      .andWhere('seq', seq)
      .andWhere('status', 'pending');
    if (expectedWakeAt == null) query.whereNull('wake_at');
    else query.andWhere('wake_at', expectedWakeAt);
    return rowsAffected(await query.update({ wake_at: wakeAt ?? null })) > 0;
  }

  async saveCheckpointsIfPending(checkpoints: StepCheckpoint[]): Promise<boolean[]> {
    if (checkpoints.length === 0) return [];
    // Set-based, in one transaction (a rejection writes nothing): read which of the rows are still
    // `pending` (locked, see `lockPendingCheckpoints`), decide each entry in order (a second entry
    // for a row is compared against the first one's write), then write every winner with one
    // multi-row upsert per chunk.
    return this.client().transaction(async (trx) => {
      const pending = await lockPendingCheckpoints(trx, this.t.checkpoints, checkpoints, ['seq']);
      const wrote: boolean[] = [];
      const writes = new Map<string, StepCheckpoint>();
      for (const cp of checkpoints) {
        const k = checkpointKey(cp.runId, cp.seq);
        if (!pending.has(k)) {
          wrote.push(false);
          continue;
        }
        wrote.push(true);
        writes.set(k, cp);
        if (cp.status !== 'pending') pending.delete(k);
      }
      const rows = [...writes.values()];
      for (let at = 0; at < rows.length; at += CHECKPOINT_UPSERT_BATCH) {
        await upsertCheckpointRows(
          trx,
          this.t.checkpoints,
          rows.slice(at, at + CHECKPOINT_UPSERT_BATCH),
        );
      }
      return wrote;
    });
  }

  async settleCheckpointsIfPending(settlements: StepSettlement[]): Promise<boolean[]> {
    const [only] = settlements;
    if (!only) return [];
    if (settlements.length === 1) {
      const affected = await this.client()
        .from(this.t.checkpoints)
        .where('run_id', only.runId)
        .andWhere('seq', only.seq)
        .andWhere('status', 'pending')
        .update(settlementToRow(only));
      return [rowsAffected(affected) > 0];
    }
    // In one transaction (a rejection writes nothing): lock the rows still `pending`, decide each
    // entry in order (a settled row makes a later entry for it lose), then write the winners with one
    // multi-row upsert per chunk that updates only the settled columns. The rows exist and are
    // locked, so the upsert never inserts: its row carries just the columns an insert would require,
    // and `input` is neither sent nor rewritten.
    return this.client().transaction(async (trx) => {
      const pending = await lockPendingCheckpoints(trx, this.t.checkpoints, settlements, [
        'seq',
        'name',
        'kind',
        'step_id',
        'attempts',
      ]);
      const wrote: boolean[] = [];
      const rows: Array<Record<string, unknown>> = [];
      for (const s of settlements) {
        const k = checkpointKey(s.runId, s.seq);
        const row = pending.get(k);
        wrote.push(row !== undefined);
        if (row === undefined) continue;
        pending.delete(k);
        rows.push({
          run_id: s.runId,
          seq: s.seq,
          name: row.name,
          kind: row.kind,
          step_id: row.step_id,
          attempts: row.attempts,
          ...settlementToRow(s),
        });
      }
      for (let at = 0; at < rows.length; at += CHECKPOINT_UPSERT_BATCH) {
        await trx
          .insertQuery()
          .table(this.t.checkpoints)
          .knexQuery.insert(rows.slice(at, at + CHECKPOINT_UPSERT_BATCH))
          .onConflict(['run_id', 'seq'])
          .merge([...SETTLED_CHECKPOINT_COLUMNS]);
      }
      return wrote;
    });
  }

  async settleResultsIfPending(
    results: StepResultSettlement[],
    opts: { lease?: SettleLease | undefined } = {},
  ): Promise<(SettledStepResult | null)[]> {
    if (results.length === 0) return [];
    const [only] = results;
    if (opts.lease && only && results.length === 1 && (await this.canFold())) {
      const namespaces =
        this.scopeNamespace === undefined ? undefined : namespaceFilterValues(this.scopeNamespace);
      const settled = await this.settles.run({
        result: only,
        lease: { ...opts.lease, namespaces },
      });
      if (settled !== undefined) return [settled];
    }
    // A later entry for a row an earlier one claims loses, before anything is written.
    const seen = new Set<string>();
    const first = results.map((r) => {
      const k = checkpointKey(r.runId, r.seq);
      if (seen.has(k)) return false;
      seen.add(k);
      return true;
    });
    const live = results.filter((_, i) => first[i]);
    const client = this.client();
    const settled =
      client.dialect.name === 'postgres'
        ? await settleResultsReturningPg(client, this.hot(), this.schema, live)
        : this.oneStatementDialect() === 'sqlite'
          ? await settleResultsReturningSqlite(client, this.schema, live)
          : await this.settleResultsPlain(live);
    const out: (SettledStepResult | null)[] = [];
    let k = 0;
    for (let i = 0; i < results.length; i += 1) {
      if (!first[i]) {
        out.push(null);
        continue;
      }
      const r = live[k] as StepResultSettlement;
      k += 1;
      out.push(settled.get(checkpointKey(r.runId, r.seq)) ?? null);
    }
    return out;
  }

  /**
   * {@link settleResultsIfPending} of results of several runs, each also taking its run's lease, in one
   * atomic step. `undefined` for one that settled nothing here (on MySQL, its run was not free to
   * lease): its caller settles it without a lease.
   */
  private async commitSettles(
    batch: LeasedSettle[],
  ): Promise<Array<SettledStepResult | null | undefined>> {
    const found = this.hot();
    if (found?.dialect === 'postgres') {
      const settled = await settleResultsReturningPg(
        this.client(),
        found,
        this.schema,
        batch.map((entry) => entry.result),
        (batch.at(-1) as LeasedSettle).lease,
      );
      return batch.map(
        ({ result }) => settled.get(checkpointKey(result.runId, result.seq)) ?? null,
      );
    }
    const raw = this.raw();
    if (raw?.dialect === 'sqlite') {
      return raw.sqliteTransaction((exec) =>
        batch.map(({ result, lease }) => {
          const { sql, values } = settleResultSqlite(this.schema, result);
          const [written] = exec(sql, values) as unknown as SettledResultRow[];
          if (!written) return null;
          const settled = settledFromRow(written);
          const { namespaces } = lease;
          const list = (xs: readonly unknown[]) => xs.map(() => '?').join(', ');
          const [leased] = exec(
            `update ${quotedTable(this.schema, DURABLE_TABLES.runs)} set "locked_by" = ?, "locked_until" = ? where "id" = ? and "status" = 'suspended' and ("locked_until" is null or "locked_until" <= ?)${namespaces !== undefined ? ` and coalesce("namespace", 'default') in (${list(namespaces)})` : ''} returning ${RUN_ALL_COLUMNS.map(quote).join(', ')}`,
            [lease.owner, lease.leaseUntilMs, result.runId, lease.nowMs, ...(namespaces ?? [])],
          ) as unknown as RunRow[];
          return leased ? { ...settled, leased: rowToRun(leased) } : settled;
        }),
      );
    }
    if (raw?.dialect === 'mysql') {
      const [only] = batch;
      if (only && batch.length === 1) {
        return [await this.settleResultAndLeaseMysql(raw.run.bind(raw), only)];
      }
      return raw.mysqlTransaction(async (exec) => {
        const out: Array<SettledStepResult | undefined> = [];
        for (const entry of batch) out.push(await this.settleResultAndLeaseMysql(exec, entry));
        return out;
      });
    }
    return batch.map(() => undefined);
  }

  /**
   * MySQL has no `RETURNING`, but one `UPDATE` can write both rows: read them, then settle the step and
   * lease the run together, only while neither changed since the read.
   */
  private async settleResultAndLeaseMysql(
    exec: (sql: string, values: unknown[]) => Promise<RawResult>,
    { result, lease }: LeasedSettle,
  ): Promise<SettledStepResult | undefined> {
    const { namespaces } = lease;
    const q = (k: string) => `\`${k}\``;
    const runs = mysqlTable(this.schema, DURABLE_TABLES.runs);
    const checkpoints = mysqlTable(this.schema, DURABLE_TABLES.checkpoints);
    const {
      rows: [read],
    } = await exec(
      `select ${CHECKPOINT_COLUMNS_BUT_INPUT.map((c) => `c.${q(c)} as ${q(`c_${c}`)}`).join(', ')}, ${RUN_ALL_COLUMNS.map((c) => `r.${q(c)} as ${q(`r_${c}`)}`).join(', ')} from ${checkpoints} as c join ${runs} as r on r.\`id\` = c.\`run_id\` where c.\`run_id\` = ? and c.\`seq\` = ?`,
      [result.runId, result.seq],
    );
    if (!read) return undefined;
    const pick = (prefix: string, columns: readonly string[]) =>
      Object.fromEntries(columns.map((c) => [c, read[`${prefix}${c}`]]));
    const stored = rowToCheckpoint(
      pick('c_', CHECKPOINT_COLUMNS_BUT_INPUT) as unknown as CheckpointRow,
    );
    const run = rowToRun(pick('r_', RUN_ALL_COLUMNS) as unknown as RunRow);
    if (
      stored.status !== 'pending' ||
      run.status !== 'suspended' ||
      (run.lockedUntil !== undefined && run.lockedUntil > lease.nowMs) ||
      (namespaces !== undefined && !namespaces.includes(run.namespace ?? 'default'))
    ) {
      return undefined;
    }
    const settlement = {
      runId: result.runId,
      seq: result.seq,
      status: result.status,
      output: result.status === 'completed' ? result.output : stored.output,
      error: result.error,
      events: result.events ?? stored.events,
      startedAt: result.startedAt ?? stored.startedAt,
      finishedAt: result.finishedAt,
    };
    const written = settlementToRow(settlement) as unknown as Record<string, unknown>;
    const keys = Object.keys(written);
    const wrote = await exec(
      `update ${runs} as r join ${checkpoints} as c on c.\`run_id\` = r.\`id\` set ${keys.map((k) => `c.${q(k)} = ?`).join(', ')}, r.\`locked_by\` = ?, r.\`locked_until\` = ? where r.\`id\` = ? and c.\`seq\` = ? and c.\`status\` = 'pending' and r.\`status\` = 'suspended' and r.\`updated_at\` = ? and r.\`wake_requested_at\` <=> ? and (r.\`locked_until\` is null or r.\`locked_until\` <= ?)`,
      [
        ...keys.map((k) => written[k]),
        lease.owner,
        lease.leaseUntilMs,
        result.runId,
        result.seq,
        read.r_updated_at,
        read.r_wake_requested_at,
        lease.nowMs,
      ],
    );
    if (wrote.count === 0) return undefined;
    const { wakeAt: _lease, ...kept } = stored;
    const checkpoint: StepCheckpoint = { ...kept, ...settlement };
    for (const key of ['output', 'error', 'events'] as const) {
      if (checkpoint[key] === undefined) delete checkpoint[key];
    }
    return {
      checkpoint,
      run: { status: run.status, wakeAt: run.wakeAt },
      leased: { ...run, lockedBy: lease.owner, lockedUntil: lease.leaseUntilMs },
    };
  }

  /**
   * {@link settleResultsIfPending} on a dialect without `UPDATE … RETURNING` in one statement
   * (MySQL, SQLite): the runs' statuses, the rows, then the settle (one conditional UPDATE for a
   * single result, the batched transaction for several). The same three statements the engine's
   * read-first path costs.
   */
  private async settleResultsPlain(
    results: StepResultSettlement[],
  ): Promise<Map<string, SettledStepResult>> {
    const out = new Map<string, SettledStepResult>();
    const client = this.client();
    // What the result does not carry keeps its stored value, so the rows are read first, each with
    // its run's status and wake: one joined read (a run without the row settles nothing either way).
    const byRun = new Map<string, number[]>();
    for (const r of results) byRun.set(r.runId, [...(byRun.get(r.runId) ?? []), r.seq]);
    const runs = new Map<string, Pick<RunRow, 'status' | 'wake_at'>>();
    const stored = new Map<string, StepCheckpoint>();
    const groups = [...byRun];
    for (let at = 0; at < groups.length; at += SETTLE_READ_RUNS) {
      const rows = (await client
        .from(`${this.t.checkpoints} as c`)
        .join(`${this.t.runs} as r`, 'r.id', 'c.run_id')
        .where((w) => {
          for (const [runId, seqs] of groups.slice(at, at + SETTLE_READ_RUNS)) {
            w.orWhere((one) => {
              one.where('c.run_id', runId).whereIn('c.seq', seqs);
            });
          }
        })
        .select(
          ...CHECKPOINT_COLUMNS_BUT_INPUT.map((c) => `c.${c}`),
          'r.status as run_status',
          'r.wake_at as run_wake_at',
        )) as Array<CheckpointRow & { run_status: string; run_wake_at: unknown }>;
      for (const row of rows) {
        runs.set(row.run_id, { status: row.run_status, wake_at: row.run_wake_at } as Pick<
          RunRow,
          'status' | 'wake_at'
        >);
        const { run_status: _status, run_wake_at: _wake, ...cpRow } = row;
        const cp = rowToCheckpoint(cpRow as CheckpointRow);
        stored.set(checkpointKey(cp.runId, cp.seq), cp);
      }
    }
    const settleable = results.filter((r) =>
      SETTLEABLE_RUN_STATUSES.includes(runs.get(r.runId)?.status as RunStatus),
    );
    if (settleable.length === 0) return out;
    const settlements = settleable.flatMap((r): StepSettlement[] => {
      const cp = stored.get(checkpointKey(r.runId, r.seq));
      if (!cp) return [];
      return [
        {
          runId: r.runId,
          seq: r.seq,
          status: r.status,
          output: r.status === 'completed' ? r.output : cp.output,
          error: r.error,
          events: r.events ?? cp.events,
          startedAt: r.startedAt ?? cp.startedAt,
          finishedAt: r.finishedAt,
        },
      ];
    });
    const wrote = await this.settleCheckpointsIfPending(settlements);
    // The rows as they now read: the stored row with the settlement written over it (the settle is a
    // compare-and-set on `pending`, so nothing else wrote it in between).
    settlements.forEach((settlement, i) => {
      if (!wrote[i]) return;
      const k = checkpointKey(settlement.runId, settlement.seq);
      const { runId: _runId, seq: _seq, ...written } = settlement;
      // Without the `wakeAt` the settle cleared (the pending row's lost-dispatch lease).
      const { wakeAt: _lease, ...kept } = stored.get(k) as StepCheckpoint;
      const checkpoint: StepCheckpoint = { ...kept, ...written };
      for (const key of ['output', 'error', 'events'] as const) {
        if (checkpoint[key] === undefined) delete checkpoint[key];
      }
      const run = runs.get(settlement.runId) as Pick<RunRow, 'status' | 'wake_at'>;
      out.set(k, {
        checkpoint,
        run: {
          status: run.status as RunStatus,
          wakeAt: run.wake_at == null ? undefined : Number(run.wake_at),
        },
      });
    });
    return out;
  }

  async insertCheckpointIfAbsent(checkpoint: StepCheckpoint): Promise<boolean> {
    const client = this.client();
    const row = checkpointToRow(checkpoint);
    const hot = this.hot();
    // ON CONFLICT … RETURNING: Postgres and SQLite (MySQL takes `insertIfAbsent`'s own statement).
    if (hot && hot.dialect !== 'mysql') {
      const keys = Object.keys(row);
      const values = keys.map((k) => (row as unknown as Record<string, unknown>)[k] ?? null);
      return (await hot.rows(this.sql.insertCheckpointIfAbsent(keys), values)).length > 0;
    }
    return insertIfAbsent(client, this.t.checkpoints, row, ['run_id', 'seq']);
  }

  /** Which of `transports` a `pending` checkpoint names: one `SELECT DISTINCT` over the
   *  `(transport, status)` index (see {@link StateStore.listPendingTransports}). */
  async listPendingTransports(transports: string[]): Promise<string[]> {
    if (transports.length === 0) return [];
    const rows = (await this.client()
      .from(this.t.checkpoints)
      .distinct('transport')
      .whereIn('transport', transports)
      .andWhere('status', 'pending')) as Array<{ transport: string | null }>;
    return rows.flatMap((row) => (row.transport == null ? [] : [String(row.transport)]));
  }

  /** Persist the latest worker heartbeat on the step's checkpoint row (see the interface doc).
   *  A targeted two-column UPDATE — never an upsert: a beat racing the checkpoint's own insert (or
   *  outliving a deleted run) matches zero rows and is a silent no-op, by design. */
  async recordStepHeartbeat(
    runId: string,
    seq: number,
    at: Date,
    progress?: unknown,
  ): Promise<void> {
    await this.client()
      .from(this.t.checkpoints)
      .where('run_id', runId)
      .andWhere('seq', seq)
      .update({
        last_heartbeat_at: at.getTime(),
        // A beat without progress (the pickup beat, an automatic liveness beat) keeps the stored one.
        ...(progress === undefined ? {} : { heartbeat_progress: JSON.stringify(progress) }),
      });
  }

  /**
   * Upsert a checkpoint keyed by `(run_id, seq)` — one native `INSERT … ON CONFLICT … DO UPDATE`
   * statement (portable: SQLite/Postgres upsert, MySQL `ON DUPLICATE KEY`). This is the hottest
   * write path in the system (2–3 checkpoint writes per step); the previous read-then-write
   * transaction cost `BEGIN + SELECT + write + COMMIT` — four round trips — per save.
   */
  private async upsertCheckpoint(client: Client, checkpoint: StepCheckpoint): Promise<void> {
    const row = checkpointToRow(checkpoint);
    await client
      .insertQuery()
      .table(this.t.checkpoints)
      .knexQuery.insert(row)
      .onConflict(['run_id', 'seq'])
      .merge();
  }

  // --- recovery / dispatch queries ----------------------------------------

  async listIncompleteRuns(namespace?: string): Promise<WorkflowRun[]> {
    const q = this.fenced(
      this.client()
        .from(this.t.runs)
        .whereIn('status', [...RECOVERABLE_RUN_STATUSES]),
    );
    if (namespace !== undefined) q.whereIn('namespace', namespaceFilterValues(namespace));
    const rows = await q;
    return (rows as RunRow[]).map(rowToRun);
  }

  async listOrphanedRuns(
    nowMs: number,
    limit: number,
    namespace?: string,
    owner?: string,
  ): Promise<WorkflowRun[]> {
    // The lease predicate lives IN the query: only genuinely orphaned runs (no lease, or an expired
    // one) come back, so a healthy fleet's recovery tick fetches ~zero rows instead of every
    // running run — and issues ~zero lock-probe UPDATEs. `owner` adds the runs still leased to that
    // instance id (a rebooted instance's own leftovers; the engine filters what it is executing).
    const q = this.fenced(
      this.client()
        .from(this.t.runs)
        .whereIn('status', [...RECOVERABLE_RUN_STATUSES])
        .andWhere((sub) => {
          sub.whereNull('locked_until').orWhere('locked_until', '<=', nowMs);
          if (owner !== undefined) sub.orWhere('locked_by', owner);
        }),
    );
    if (namespace !== undefined) q.whereIn('namespace', namespaceFilterValues(namespace));
    const rows = await q.orderBy('created_at', 'asc').limit(limit);
    return (rows as RunRow[]).map(rowToRun);
  }

  async listPendingRuns(limit: number, namespace?: string): Promise<WorkflowRun[]> {
    const q = this.fenced(this.client().from(this.t.runs).where('status', 'pending'));
    if (namespace !== undefined) q.whereIn('namespace', namespaceFilterValues(namespace));
    const rows = await q
      .orderBy('created_at', 'asc') // FIFO dispatch
      .orderBy('id', 'asc') // stable tiebreak, mirrors the in-memory store
      .limit(limit);
    return (rows as RunRow[]).map(rowToRun);
  }

  async claimPendingRuns(
    limit: number,
    owner: string,
    leaseUntilMs: number,
    nowMs: number,
    namespace?: string,
  ): Promise<WorkflowRun[]> {
    if (limit <= 0) return [];
    const client = this.client();
    const dialect = client.dialect.name;
    const free = (q: AnyQuery): AnyQuery => {
      q.where('status', 'pending').andWhere((w: AnyQuery) => {
        w.whereNull('locked_until').orWhere('locked_until', '<=', nowMs);
      });
      if (namespace !== undefined) q.whereIn('namespace', namespaceFilterValues(namespace));
      return this.fenced(q);
    };
    const oldest = (q: AnyQuery): AnyQuery =>
      free(q).select('id').orderBy('created_at', 'asc').orderBy('id', 'asc').limit(limit);
    let rows: RunRow[];
    if (dialect === 'postgres') {
      // One statement: pick the oldest free pending rows, skipping any another claimer holds locked
      // right now, and lease them. Several pollers at once each get a different slice.
      const pick = oldest(client.from(this.t.runs)).forUpdate().skipLocked();
      rows = (await client
        .from(this.t.runs)
        .whereIn('id', pick)
        .update({ locked_by: owner, locked_until: leaseUntilMs })
        .returning('*')) as RunRow[];
    } else if (dialect === 'mysql') {
      // No UPDATE … RETURNING: lock the batch (skipping rows another claimer holds), lease it and read
      // it back, in one transaction.
      rows = await client.transaction(async (trx) => {
        const ids = (
          (await oldest(trx.from(this.t.runs)).forUpdate().skipLocked()) as Array<{
            id: string;
          }>
        ).map((r) => r.id);
        if (ids.length === 0) return [];
        await trx
          .from(this.t.runs)
          .whereIn('id', ids)
          .update({ locked_by: owner, locked_until: leaseUntilMs });
        return (await trx.from(this.t.runs).whereIn('id', ids)) as RunRow[];
      });
    } else if (this.oneStatementDialect() === 'sqlite') {
      // One statement too: SQLite has UPDATE … RETURNING, and a single writer, so the oldest free
      // rows the subquery picks are leased before any other claimer runs (no row locks to skip).
      rows = (await updateReturning(
        client,
        client
          .from(this.t.runs)
          .whereIn('id', oldest(client.from(this.t.runs)))
          .update({ locked_by: owner, locked_until: leaseUntilMs }),
      )) as unknown as RunRow[];
    } else {
      // Another dialect: each run is taken with the lease's own compare-and-set.
      const claimed: WorkflowRun[] = [];
      const candidates = (await free(client.from(this.t.runs))
        .orderBy('created_at', 'asc')
        .orderBy('id', 'asc')
        .limit(limit)) as RunRow[];
      for (const run of candidates.map(rowToRun)) {
        if (await this.tryLockRun(run.id, owner, leaseUntilMs, nowMs)) {
          claimed.push({ ...run, lockedBy: owner, lockedUntil: leaseUntilMs });
        }
      }
      return claimed;
    }
    return rows
      .map(rowToRun)
      .sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime() || a.id.localeCompare(b.id));
  }

  async listDueTimers(nowMs: number, namespace?: string, limit?: number): Promise<WorkflowRun[]> {
    const marker = await this.hasWakeMarkerColumn();
    const q = this.fenced(
      this.client()
        .from(this.t.runs)
        .where('status', 'suspended')
        .where((w) => {
          w.where((d) => d.whereNotNull('wake_at').andWhere('wake_at', '<=', nowMs));
          // A refused wake asked for a turn: due now, whatever the run's timer says.
          if (marker) w.orWhereNotNull('wake_requested_at');
        }),
    );
    if (namespace !== undefined) q.whereIn('namespace', namespaceFilterValues(namespace));
    // Most overdue first, bounded: a backlog drains over several polls instead of one unbounded
    // fetch (served by the existing (status, wake_at) index).
    q.orderBy('wake_at', 'asc');
    if (limit !== undefined) q.limit(limit);
    const rows = await q;
    return (rows as RunRow[]).map(rowToRun);
  }

  async nextDueTimerAt(namespace?: string): Promise<number | undefined> {
    const suspended = () => {
      const q = this.fenced(this.client().from(this.t.runs).where('status', 'suspended'));
      if (namespace !== undefined) q.whereIn('namespace', namespaceFilterValues(namespace));
      return q;
    };
    // Both served by an index: (status, wake_requested_at) and (status, wake_at).
    const [requested, soonest] = await Promise.all([
      (await this.hasWakeMarkerColumn())
        ? suspended().whereNotNull('wake_requested_at').select('id').first()
        : null,
      suspended().whereNotNull('wake_at').min('wake_at as at').first(),
    ]);
    if (requested) return 0;
    const at = (soonest as { at?: number | string | null } | null)?.at;
    return at == null ? undefined : Number(at);
  }

  // --- recovery lease (atomic) --------------------------------------------

  async tryLockRun(
    runId: string,
    owner: string,
    leaseUntilMs: number,
    nowMs: number,
  ): Promise<boolean> {
    // Atomic compare-and-set: acquire ONLY if currently unlocked or the lease has expired. The single
    // conditional UPDATE is the concurrency guard — two instances racing can never both report `true`.
    const affected = await this.client()
      .from(this.t.runs)
      .where('id', runId)
      .andWhere((q) => {
        q.whereNull('locked_until').orWhere('locked_until', '<=', nowMs);
      })
      .update({ locked_by: owner, locked_until: leaseUntilMs });
    return rowsAffected(affected) === 1;
  }

  async beginTurn(
    runId: string,
    owner: string,
    leaseUntilMs: number,
    nowMs: number,
    opts: BeginTurnOptions = {},
  ): Promise<TurnStart | null> {
    const start = [...(opts.startWorkflows ?? [])];
    const skip = [...(opts.skipStatuses ?? [])];
    const withHistory = opts.history === true;
    const scope =
      this.scopeNamespace === undefined ? undefined : namespaceFilterValues(this.scopeNamespace);
    const hot = this.hot();
    if (
      (hot?.dialect !== 'postgres' && hot?.dialect !== 'mysql') ||
      (start.length === 0 && !withHistory)
    ) {
      // Separate statements, the lease first, so everything read after it is read under it. On
      // SQLite they beat one BEGIN IMMEDIATE transaction doing the same (measured: in process, the
      // transaction costs more than the calls it saves), and a turn resuming a run it has a
      // continuation for (nothing to start or read) is the lease's compare-and-set alone anywhere.
      return this.beginTurnComposed(runId, owner, leaseUntilMs, nowMs, start, skip, withHistory);
    }
    if (hot?.dialect === 'postgres') {
      // One statement: the lease's compare-and-set, the start, and the history read. The history
      // subqueries see the statement's snapshot, taken before the lease; a write committed after it
      // either finds the lease held (and stamps a wake request the turn's release sees) or is not
      // this run's to make.
      const sql = await this.hotReads(hot);
      const rows = await hot.rows(scope === undefined ? sql.beginTurn : sql.beginTurnScoped, [
        runId,
        owner,
        leaseUntilMs,
        start,
        start,
        nowMs,
        nowMs,
        skip,
        ...(scope === undefined ? [] : [scope]),
        withHistory,
        withHistory,
      ]);
      const row = rows[0];
      if (!row) return null;
      if (!withHistory) return turnStartOf(row, row.prev_status, undefined, undefined);
      const raw = row.history;
      const list = (typeof raw === 'string' ? JSON.parse(raw) : (raw ?? [])) as CheckpointRow[];
      const frontier = row.frontier == null ? -1 : Number(row.frontier);
      return turnStartOf(row, row.prev_status, list.map(rowToCheckpoint), frontier);
    }
    if (hot?.dialect === 'mysql') {
      // No RETURNING: the lease's compare-and-set and the start as one UPDATE — whether it starts the
      // run is computed first (MySQL assigns left to right, each seeing the ones before) and handed
      // back through `LAST_INSERT_ID(expr)` — then the run (with its waiter frontier) and its history.
      const runs = quotedTable(this.schema, DURABLE_TABLES.runs);
      const waiters = quotedTable(this.schema, DURABLE_TABLES.signalWaiters);
      const list = (xs: unknown[]) => xs.map(() => '?').join(', ');
      const starts = start.length
        ? `"status" = 'pending' and concat("workflow", char(31), "workflow_version") in (${list(start)})`
        : 'false';
      const locked = await hot.run(
        `update ${runs} set "locked_until" = if(last_insert_id(case when ${starts} then 1 else 0 end) >= 0, ?, ?), "locked_by" = ?, "updated_at" = case when ${starts} then ? else "updated_at" end, "status" = case when ${starts} then 'running' else "status" end where "id" = ? and ("locked_until" is null or "locked_until" <= ?)${skip.length ? ` and "status" not in (${list(skip)})` : ''}${scope !== undefined ? ` and "namespace" in (${list(scope)})` : ''}`,
        [
          ...start,
          leaseUntilMs,
          leaseUntilMs,
          owner,
          ...start,
          nowMs,
          ...start,
          runId,
          nowMs,
          ...skip,
          ...(scope ?? []),
        ],
      );
      if (locked.count === 0) return null;
      const started = Number(locked.insertId ?? 0) === 1;
      const cols = (await this.hotReads(hot)).runCols;
      const rows = await hot.rows(
        `select ${cols}${withHistory ? `, (select max(w."seq") from ${waiters} as w where w."run_id" = ?) as "waiter_seq"` : ''} from ${runs} where "id" = ?`,
        withHistory ? [runId, runId] : [runId],
      );
      const row = rows[0];
      if (!row) return null;
      const run = rowToRun(row as unknown as RunRow);
      if (!withHistory) return { run, started };
      const history = await this.listCheckpointsForReplay(runId);
      return { run, started, history, frontier: frontierOf(history, row.waiter_seq) };
    }
    return this.beginTurnComposed(runId, owner, leaseUntilMs, nowMs, start, skip, withHistory);
  }

  /** {@link beginTurn} as separate statements: the lease (and the read of the row it locked) first. */
  private async beginTurnComposed(
    runId: string,
    owner: string,
    leaseUntilMs: number,
    nowMs: number,
    start: string[],
    skip: RunStatus[],
    withHistory: boolean,
  ): Promise<TurnStart | null> {
    const run = await this.tryLockRunAndGet(runId, owner, leaseUntilMs, nowMs);
    if (!run) return null;
    if (skip.includes(run.status)) {
      // Finished meanwhile (rare): the lease goes straight back.
      await this.releaseRunLock(runId, owner);
      return null;
    }
    let started = false;
    if (
      run.status === 'pending' &&
      start.includes(turnStartKey(run.workflow, run.workflowVersion))
    ) {
      const updatedAt = new Date(nowMs);
      started = await this.updateRunIf(runId, ['pending'], { status: 'running', updatedAt });
      if (started) {
        run.status = 'running';
        run.updatedAt = updatedAt;
      } else {
        const current = await this.getRun(runId);
        if (!current) return null;
        Object.assign(run, current);
      }
    }
    if (!withHistory) return { run, started };
    const history = await this.listCheckpointsForReplay(runId);
    const hot = this.hot();
    const waiterSeq = hot
      ? (
          await hot.rows(
            `select max("seq") as "seq" from ${quotedTable(this.schema, DURABLE_TABLES.signalWaiters)} where "run_id" = ?`,
            [runId],
          )
        )[0]?.seq
      : (
          (await this.client()
            .from(this.t.signalWaiters)
            .where('run_id', runId)
            .max('seq as seq')
            .first()) as { seq: number | string | null } | null
        )?.seq;
    return { run, started, history, frontier: frontierOf(history, waiterSeq) };
  }

  async tryLockRunAndGet(
    runId: string,
    owner: string,
    leaseUntilMs: number,
    nowMs: number,
  ): Promise<WorkflowRun | null> {
    const hot = this.hot();
    // UPDATE … RETURNING: Postgres and SQLite.
    if (hot && hot.dialect !== 'mysql') {
      const sql = await this.hotReads(hot);
      const rows =
        this.scopeNamespace === undefined
          ? await hot.rows(sql.lockAndGet, [owner, leaseUntilMs, runId, nowMs])
          : await hot.rows(sql.lockAndGetScoped, [
              owner,
              leaseUntilMs,
              runId,
              nowMs,
              namespaceFilterValues(this.scopeNamespace),
            ]);
      return rows[0] ? rowToRun(rows[0] as unknown as RunRow) : null;
    }
    const client = this.client();
    if (this.oneStatementDialect() === 'sqlite') {
      // As on Postgres below: SQLite has UPDATE … RETURNING too.
      const [row] = await updateReturning(
        client,
        this.fenced(
          client
            .from(this.t.runs)
            .where('id', runId)
            .andWhere((q) => {
              q.whereNull('locked_until').orWhere('locked_until', '<=', nowMs);
            }),
        ).update({ locked_by: owner, locked_until: leaseUntilMs }),
      );
      return row ? rowToRun(row as unknown as RunRow) : null;
    }
    if (client.dialect.name === 'postgres') {
      // One statement: the lease's compare-and-set and the read of the row it locked. The scope
      // fence sits in the WHERE clause, so a run outside it is neither locked nor read.
      const rows = (await this.fenced(
        client
          .from(this.t.runs)
          .where('id', runId)
          .andWhere((q) => {
            q.whereNull('locked_until').orWhere('locked_until', '<=', nowMs);
          }),
      )
        .update({ locked_by: owner, locked_until: leaseUntilMs })
        .returning('*')) as RunRow[];
      return rows[0] ? rowToRun(rows[0]) : null;
    }
    if (!(await this.tryLockRun(runId, owner, leaseUntilMs, nowMs))) return null;
    const run = await this.getRun(runId);
    // Outside the store's read scope: give the lease back.
    if (!run) await this.releaseRunLock(runId, owner);
    return run;
  }

  async releaseRunLock(runId: string, owner?: string): Promise<void> {
    const hot = this.hot();
    if (hot) {
      if (owner === undefined) await hot.run(this.sql.releaseLock, [runId]);
      else await hot.run(this.sql.releaseOwnLock, [runId, owner]);
      return;
    }
    // Owner-scoped release (when `owner` is given): the `locked_by` predicate lives in the UPDATE's
    // WHERE clause, so a stale executor whose lease was taken over matches zero rows and cannot
    // wipe the new owner's lease — same conditional-write shape as renewRunLock.
    const q = this.client().from(this.t.runs).where('id', runId);
    if (owner !== undefined) q.andWhere('locked_by', owner);
    await q.update({ locked_by: null, locked_until: null });
  }

  /**
   * A suspend's settle in one statement where the dialect allows (see {@link settleTurn}): the
   * outcome, the release unless a wake was requested, and the settled `waitSeqs`; `undefined` when
   * this path does not apply (the caller composes it).
   */
  private async suspendTurnReleasing(
    runId: string,
    expectedStatuses: RunStatus[],
    patch: Partial<WorkflowRun>,
    owner: string,
    waitSeqs: number[],
  ): Promise<TurnSettle | undefined> {
    if (settlesTerminally(patch) || 'searchAttributes' in patch) return undefined;
    const found = this.hot();
    const hot = found?.dialect === 'postgres' ? found : undefined;
    const plain = hot ? undefined : this.oneStatementDialect();
    if ((!hot && !plain) || !(await this.hasWakeMarkerColumn())) return undefined;
    const row = await this.releaseSlot(this.client(), runId, patch);
    const keys = Object.keys(row);
    if (
      keys.length === 0 ||
      keys.includes('locked_by') ||
      keys.includes('locked_until') ||
      keys.includes('wake_requested_at')
    ) {
      return undefined;
    }
    if (plain) {
      return this.suspendReleasingPlain(plain, runId, expectedStatuses, row, owner, waitSeqs);
    }
    if (!hot) return undefined;
    const rows = await hot.rows(this.sql.suspendReleasing(keys), [
      ...keys.map((k) => row[k]),
      owner,
      owner,
      runId,
      expectedStatuses,
      owner,
      runId,
      waitSeqs,
    ]);
    const [applied] = rows;
    if (!applied) return { applied: false, released: false, settledSeqs: [] };
    const settled = (applied.settled ?? []) as Array<number | string>;
    return {
      applied: true,
      released: applied.released === true,
      settledSeqs: settled.map(Number),
    };
  }

  /**
   * {@link suspendTurnReleasing} off the Postgres hot path. SQLite: the same one UPDATE …
   * RETURNING. MySQL has no RETURNING: the UPDATE (the release decided in its SET, as on the others),
   * then one read of whose lease it is now and of the settled wait seqs, after the release as the
   * engine's separate re-check was: two statements instead of three.
   */
  private async suspendReleasingPlain(
    dialect: 'mysql' | 'sqlite',
    runId: string,
    expectedStatuses: RunStatus[],
    row: Record<string, unknown>,
    owner: string,
    waitSeqs: number[],
  ): Promise<TurnSettle> {
    const client = this.client();
    const keys = Object.keys(row);
    const mine = '?? = ? and ?? is null';
    const mineArgs = ['locked_by', owner, 'wake_requested_at'];
    // `locked_until` first: MySQL's SET sees the values assigned before it in the same UPDATE.
    const set = [
      ...keys.map(() => '?? = ?'),
      `?? = case when ${mine} then null else ?? end`,
      `?? = case when ${mine} then null else ?? end`,
    ].join(', ');
    const setArgs = [
      ...keys.flatMap((k) => [k, row[k]]),
      'locked_until',
      ...mineArgs,
      'locked_until',
      'locked_by',
      ...mineArgs,
      'locked_by',
    ];
    const statuses = expectedStatuses.map(() => '?').join(', ');
    const update = `update ?? set ${set} where ?? = ? and ?? in (${statuses})`;
    const updateArgs = [this.t.runs, ...setArgs, 'id', runId, 'status', ...expectedStatuses];
    const seqs = waitSeqs.length ? waitSeqs.map(() => '?').join(', ') : 'null';
    const settled =
      `(select group_concat(?? order by ?? separator ',') from ?? where ?? = ? and ?? in (${seqs}) ` +
      `and ?? in ('completed', 'failed'))`;
    if (dialect === 'sqlite') {
      const sqliteSettled = settled.replace(" order by ?? separator ','", '');
      const result = (await client.rawQuery(
        `${update} returning (?? is not ?) as released, ${sqliteSettled} as settled`,
        [
          ...updateArgs,
          'locked_by',
          owner,
          'seq',
          this.t.checkpoints,
          'run_id',
          runId,
          'seq',
          ...waitSeqs,
          'status',
        ] as never[],
      )) as unknown;
      const [done] = rawRows(result);
      if (!done) return { applied: false, released: false, settledSeqs: [] };
      return {
        applied: true,
        released: Number(done.released) === 1,
        settledSeqs: parseSeqList(done.settled),
      };
    }
    const header = (await client.rawQuery(update, updateArgs as never[])) as unknown;
    if (mysqlAffected(header) !== 1) return { applied: false, released: false, settledSeqs: [] };
    const [after] = rawRows(
      (await client.rawQuery(`select ?? as locked_by, ${settled} as settled from ?? where ?? = ?`, [
        'locked_by',
        'seq',
        'seq',
        this.t.checkpoints,
        'run_id',
        runId,
        'seq',
        ...waitSeqs,
        'status',
        this.t.runs,
        'id',
        runId,
      ] as never[])) as unknown,
    );
    return {
      applied: true,
      released: after?.locked_by !== owner,
      settledSeqs: parseSeqList(after?.settled),
    };
  }

  /**
   * The dialects the one-statement run writes take off the Postgres hot path: `mysql`, or `sqlite`
   * for every SQLite client Lucid has. Anything else (a Postgres connection being debugged or in a
   * transaction included) keeps the general path.
   */
  private oneStatementDialect(): 'mysql' | 'sqlite' | undefined {
    const name = this.client().dialect.name as string;
    if (name === 'mysql') return 'mysql';
    if (name === 'better-sqlite3' || name === 'sqlite3' || name === 'libsql') return 'sqlite';
    return undefined;
  }

  async releaseRunLockUnlessWakeRequested(runId: string, owner: string): Promise<boolean> {
    // One conditional UPDATE: a marker a refused wake set after the holder's last look keeps the
    // lease where it is, and the holder runs another turn.
    const marker = await this.hasWakeMarkerColumn();
    const hot = this.hot();
    if (hot) {
      const released = await hot.run(
        marker ? this.sql.releaseUnlessWake : this.sql.releaseOwnLock,
        [runId, owner],
      );
      if (released.count === 1) return true;
      const rows = await hot.rows(this.sql.lockedBy, [runId]);
      return rows[0]?.locked_by !== owner;
    }
    const q = this.client().from(this.t.runs).where('id', runId).andWhere('locked_by', owner);
    if (marker) q.whereNull('wake_requested_at');
    const affected = await q.update({ locked_by: null, locked_until: null });
    if (rowsAffected(affected) === 1) return true;
    // Nothing matched: the lease is not ours (any more), or a turn was asked for.
    const row = (await this.client()
      .from(this.t.runs)
      .where('id', runId)
      .select('locked_by')
      .first()) as Pick<RunRow, 'locked_by'> | null;
    return row?.locked_by !== owner;
  }

  /** {@link hasWakeMarkerColumn} on the caller's transaction (a single-connection pool has no other). */
  private hasWakeMarkerColumnIn(trx: Client): Promise<boolean> {
    this.wakeMarkerColumn ??= hasColumn(
      trx,
      this.schema,
      DURABLE_TABLES.runs,
      'wake_requested_at',
    ).catch(() => {
      this.wakeMarkerColumn = undefined;
      return false;
    });
    return this.wakeMarkerColumn;
  }

  /** Whether the runs table has `wake_requested_at`, probed once per store and cached. */
  private wakeMarkerColumn: Promise<boolean> | undefined;
  private hasWakeMarkerColumn(): Promise<boolean> {
    this.wakeMarkerColumn ??= hasColumn(
      this.client(),
      this.schema,
      DURABLE_TABLES.runs,
      'wake_requested_at',
    ).catch(() => {
      this.wakeMarkerColumn = undefined;
      return false;
    });
    return this.wakeMarkerColumn;
  }

  async renewRunLock(runId: string, owner: string, leaseUntilMs: number): Promise<boolean> {
    const hot = this.hot();
    if (hot) return (await hot.run(this.sql.renewLock, [leaseUntilMs, runId, owner])).count === 1;
    // Extend ONLY if `owner` still holds the lease — a dead worker's lease still expires & is reclaimed.
    const affected = await this.client()
      .from(this.t.runs)
      .where('id', runId)
      .andWhere('locked_by', owner)
      .update({ locked_until: leaseUntilMs });
    return rowsAffected(affected) === 1;
  }

  // --- signal waiters -----------------------------------------------------

  async putSignalWaiter(waiter: SignalWaiter): Promise<void> {
    // Native upsert keyed by the `token` PK — one statement instead of a read-then-write tx (this
    // runs once per wait registration, i.e. on every signal/child/event suspension).
    await this.client()
      .insertQuery()
      .table(this.t.signalWaiters)
      .knexQuery.insert({
        token: waiter.token,
        run_id: waiter.runId,
        seq: waiter.seq,
        parallel_group: waiter.parallelGroup ?? null,
      })
      .onConflict('token')
      .merge();
  }

  async takeSignalWaiter(token: string): Promise<SignalWaiter | null> {
    // Take-and-remove: the row is ours only if our DELETE removed it, so a concurrent take can't hand
    // the same waiter to two callers. The DELETE arbitrates, so no transaction is needed around it,
    // and a token with no waiter (the common case) costs one read.
    const client = this.client();
    const row = await client.from(this.t.signalWaiters).where('token', token).first();
    if (!row) return null;
    const deleted = await client.from(this.t.signalWaiters).where('token', token).delete();
    if (rowsAffected(deleted) !== 1) return null;
    return rowToSignalWaiter(
      row as { token: string; run_id: string; seq: number | string; parallel_group?: unknown },
    );
  }

  async listSignalWaiters(prefix: string): Promise<SignalWaiter[]> {
    // The prefix embeds caller-supplied names (event names via eventPrefix) — escape their LIKE
    // metacharacters so a name containing `%`/`_` can't scan (or match) other tokens.
    const rows = await this.client()
      .from(this.t.signalWaiters)
      .whereRaw(`token like ? escape '!'`, [`${escapeLike(prefix)}%`]);
    return (
      rows as Array<{
        token: string;
        run_id: string;
        seq: number | string;
        parallel_group?: unknown;
      }>
    ).map(rowToSignalWaiter);
  }

  async listSignalWaitersByRunIds(runIds: string[]): Promise<SignalWaiter[]> {
    if (runIds.length === 0) return [];
    const rows = await this.client().from(this.t.signalWaiters).whereIn('run_id', runIds);
    return (
      rows as Array<{
        token: string;
        run_id: string;
        seq: number | string;
        parallel_group?: unknown;
      }>
    ).map(rowToSignalWaiter);
  }

  async hasSignalWaiter(runId: string, tokenPrefix: string): Promise<boolean> {
    // The escaped LIKE makes `%`/`_` literal, but its case sensitivity is the dialect's (SQLite and
    // MySQL's default collations ignore case), so a hit is confirmed in JS. Only a match that is not
    // a real prefix match pays for reading the run's whole matching set.
    const matching = () =>
      this.client()
        .from(this.t.signalWaiters)
        .select('token')
        .where('run_id', runId)
        .andWhereRaw(`token like ? escape '!'`, [`${escapeLike(tokenPrefix)}%`]);
    const first = (await matching().first()) as { token: string } | null;
    if (!first) return false;
    if (first.token.startsWith(tokenPrefix)) return true;
    const rows = (await matching()) as Array<{ token: string }>;
    return rows.some((r) => r.token.startsWith(tokenPrefix));
  }

  async registerChildWaits(entries: ChildWait[]): Promise<void> {
    if (entries.length === 0) return;
    // Waiters before placeholders, in one transaction: the engine reads a placeholder as proof its
    // waiter exists. Split into statements of CHILD_WAIT_ROWS rows to stay under every dialect's
    // bind-parameter limit.
    await this.client().transaction(async (trx) => {
      for (let at = 0; at < entries.length; at += CHILD_WAIT_ROWS) {
        const chunk = entries.slice(at, at + CHILD_WAIT_ROWS);
        await trx
          .insertQuery()
          .table(this.t.signalWaiters)
          .knexQuery.insert(
            chunk.map(({ waiter }) => ({
              token: waiter.token,
              run_id: waiter.runId,
              seq: waiter.seq,
              parallel_group: waiter.parallelGroup ?? null,
            })),
          )
          .onConflict('token')
          .merge();
      }
      for (let at = 0; at < entries.length; at += CHILD_WAIT_ROWS) {
        const chunk = entries.slice(at, at + CHILD_WAIT_ROWS);
        await trx
          .insertQuery()
          .table(this.t.checkpoints)
          .knexQuery.insert(chunk.map(({ checkpoint }) => checkpointToRow(checkpoint)))
          .onConflict(['run_id', 'seq'])
          .merge();
      }
    });
  }

  async compactCheckpoints(
    runId: string,
    fromSeq: number,
    toSeq: number,
    into: StepCheckpoint,
  ): Promise<void> {
    await this.client().transaction(async (trx) => {
      await trx
        .from(this.t.checkpoints)
        .where('run_id', runId)
        .andWhere('seq', '>=', fromSeq)
        .andWhere('seq', '<=', toSeq)
        .delete();
      await this.upsertCheckpoint(trx, into);
    });
  }

  async removeSignalWaiter(waiter: SignalWaiter): Promise<void> {
    // Exact match on (token, run_id, seq): only delete the row THIS caller registered. `token` is the
    // primary key, so a later putSignalWaiter for the same token may have replaced the row with a
    // different run's waiter — the run_id/seq predicate leaves that one untouched. No-op if absent.
    await this.client()
      .from(this.t.signalWaiters)
      .where('token', waiter.token)
      .andWhere('run_id', waiter.runId)
      .andWhere('seq', waiter.seq)
      .delete();
  }

  // --- buffered signals (FIFO per token) ----------------------------------

  async bufferSignal(token: string, payload: unknown): Promise<void> {
    await this.client()
      .table(this.t.bufferedSignals)
      .insert({ token, payload: payload === undefined ? null : JSON.stringify(payload) });
  }

  async listBufferedSignalTokens(prefix: string, limit: number): Promise<string[]> {
    const rows = (await this.client()
      .from(this.t.bufferedSignals)
      .whereRaw(`token like ? escape '!'`, [`${escapeLike(prefix)}%`])
      .distinct('token')
      .orderBy('token', 'asc')
      .limit(limit)) as Array<{ token: string }>;
    return rows.map((r) => r.token);
  }

  async listBufferedSignals(
    tokenPrefix: string,
    afterId: string | undefined,
    limit: number,
  ): Promise<BufferedSignalRow[]> {
    const q = this.client()
      .from(this.t.bufferedSignals)
      .whereRaw(`token like ? escape '!'`, [`${escapeLike(tokenPrefix)}%`]);
    if (afterId !== undefined) q.where('id', '>', Number(afterId));
    const rows = (await q.orderBy('id', 'asc').limit(limit)) as Array<{
      id: number | string;
      token: string;
      payload: string | null;
    }>;
    return rows
      .filter((row) => row.token.startsWith(tokenPrefix))
      .map((row) => ({
        id: String(row.id),
        token: row.token,
        payload: parseJsonColumn(
          row.payload,
          `${DURABLE_TABLES.bufferedSignals}.payload`,
          String(row.id),
        ),
      }));
  }

  async deleteBufferedSignals(ids: string[]): Promise<void> {
    for (let at = 0; at < ids.length; at += 500) {
      await this.client()
        .from(this.t.bufferedSignals)
        .whereIn(
          'id',
          ids.slice(at, at + 500).map((id) => Number(id)),
        )
        .delete();
    }
  }

  async takeBufferedSignal(token: string): Promise<{ payload: unknown } | null> {
    // The oldest signal is ours only if our DELETE removed it, so two takers never get the same one;
    // that needs no transaction, and a token with nothing buffered (the common case) costs one read.
    const client = this.client();
    const hot = this.hot();
    const row = hot
      ? (await hot.rows(this.sql.oldestBufferedSignal, [token]))[0]
      : await client
          .from(this.t.bufferedSignals)
          .where('token', token)
          .orderBy('id', 'asc')
          .first();
    if (!row) return null;
    const r = row as { id: number | string; payload: string | null };
    const deleted = hot
      ? (await hot.run(this.sql.deleteBufferedSignal, [r.id])).count
      : rowsAffected(await client.from(this.t.bufferedSignals).where('id', r.id).delete());
    if (deleted !== 1) return null;
    return {
      payload: parseJsonColumn(
        r.payload,
        `${DURABLE_TABLES.bufferedSignals}.payload`,
        String(r.id),
      ),
    };
  }

  // --- buffered events (name-keyed, match-based consumption) ---------------

  async bufferEvent(input: {
    name: string;
    payload: unknown;
    id: string;
    publishedAt: number;
  }): Promise<void> {
    await this.client()
      .table(this.t.bufferedEvents)
      .insert({
        id: input.id,
        name: input.name,
        payload: input.payload === undefined ? null : JSON.stringify(input.payload),
        published_at: input.publishedAt,
      });
  }

  async listBufferedEvents(
    name: string,
    limit: number,
  ): Promise<Array<{ id: string; payload: unknown; publishedAt: number }>> {
    const hot = this.hot();
    const rows = hot
      ? await hot.rows(this.sql.bufferedEvents, [name, limit])
      : await this.client()
          .from(this.t.bufferedEvents)
          .where('name', name)
          .orderBy('published_at', 'asc') // oldest first
          .limit(limit);
    return (
      rows as Array<{ id: string; payload: string | null; published_at: number | string }>
    ).map((r) => ({
      id: r.id,
      payload: parseJsonColumn(r.payload, `${DURABLE_TABLES.bufferedEvents}.payload`, r.id),
      publishedAt: Number(r.published_at),
    }));
  }

  async pruneBufferedEvents(publishedBefore: number, limit: number): Promise<number> {
    if (!(limit > 0)) return 0;
    // Two statements, not `DELETE ... WHERE id IN (SELECT ... LIMIT n)`: MySQL rejects a LIMIT in an
    // IN subquery. The age predicate is repeated on the DELETE so a row re-published under the same
    // id meanwhile is left alone.
    const rows = (await this.client()
      .from(this.t.bufferedEvents)
      .select('id')
      .where('published_at', '<', publishedBefore)
      .orderBy('published_at', 'asc')
      .limit(limit)) as Array<{ id: string }>;
    if (rows.length === 0) return 0;
    const deleted = await this.client()
      .from(this.t.bufferedEvents)
      .whereIn(
        'id',
        rows.map((r) => r.id),
      )
      .andWhere('published_at', '<', publishedBefore)
      .delete();
    return rowsAffected(deleted);
  }

  async removeBufferedEvent(id: string): Promise<boolean> {
    // Atomic claim: whoever's delete affects the row (returns 1) is the one that gets to deliver;
    // a concurrent claimant sees 0 and backs off. `id` is the primary key.
    const deleted = await this.client().from(this.t.bufferedEvents).where('id', id).delete();
    return rowsAffected(deleted) === 1;
  }

  // --- transaction (exactly-once business write + checkpoint) -------------

  async transaction<T>(
    work: (tx: {
      raw: unknown;
      saveCheckpoint: (cp: StepCheckpoint) => Promise<void>;
    }) => Promise<T>,
  ): Promise<T> {
    return this.client().transaction(async (trx) =>
      work({
        raw: trx,
        // Same native upsert as the standalone path, committed inside THIS transaction.
        saveCheckpoint: async (cp) => {
          await this.upsertCheckpoint(trx, cp);
        },
      }),
    );
  }

  // --- dashboard queries --------------------------------------------------

  /** One `GROUP BY status, origin` over the same predicates {@link listRuns} applies. */
  async runFacets(query: RunFacetQuery): Promise<RunFacetRow[]> {
    const rows = (await this.scopedRuns(query)
      .select('status', 'origin')
      .count('* as count')
      .groupBy('status', 'origin')) as Array<{
      status: RunStatus;
      origin: string | null;
      count: number | string;
    }>;
    return mergeRunFacetRows(
      rows.map((row) => ({ status: row.status, origin: row.origin, count: Number(row.count) })),
    );
  }

  /** One `COUNT(*)` over the same predicates {@link listRuns} applies. */
  async countRuns(query: Omit<RunQuery, 'page' | 'size'>): Promise<number> {
    const rows = await this.scopedRuns(query).count('* as count');
    return Number((rows as Array<{ count: number | string }>)[0]?.count ?? 0);
  }

  // ---- persisted schedules ----------------------------------------------------------------------

  async saveSchedule(record: ScheduleRecord): Promise<void> {
    const row = scheduleToRow(record);
    await this.client()
      .insertQuery()
      .table(this.t.schedules)
      .knexQuery.insert(row)
      .onConflict('id')
      .merge();
  }

  async getSchedule(id: string): Promise<ScheduleRecord | null> {
    const row = await this.client().from(this.t.schedules).where('id', id).first();
    return row ? rowToSchedule(row as ScheduleRow) : null;
  }

  /** One conditional UPDATE: the compare-and-set on `next_fire_at` lives in its WHERE clause. */
  async updateSchedule(
    id: string,
    patch: Partial<Omit<ScheduleRecord, 'id' | 'createdAt'>>,
    expectedNextFireAt?: number | null,
  ): Promise<boolean> {
    const set: Record<string, unknown> = {};
    if (patch.namespace !== undefined) set.namespace = normalizeNamespace(patch.namespace);
    if (patch.workflow !== undefined) set.workflow = patch.workflow;
    if (patch.paused !== undefined) set.paused = patch.paused;
    if ('nextFireAt' in patch) set.next_fire_at = patch.nextFireAt ?? null;
    if ('tags' in patch) set.tags = patch.tags ? JSON.stringify(patch.tags) : null;
    if (patch.spec !== undefined) set.spec = JSON.stringify(patch.spec);
    if (patch.state !== undefined) set.state = JSON.stringify(patch.state);
    if (patch.updatedAt !== undefined) set.updated_at = patch.updatedAt.getTime();
    if (!Object.keys(set).length) return (await this.getSchedule(id)) !== null;
    const q = this.client().from(this.t.schedules).where('id', id);
    if (expectedNextFireAt === null) q.whereNull('next_fire_at');
    else if (expectedNextFireAt !== undefined) q.where('next_fire_at', expectedNextFireAt);
    return rowsAffected(await q.update(set)) > 0;
  }

  async deleteSchedule(id: string): Promise<boolean> {
    const affected = await this.client().from(this.t.schedules).where('id', id).delete();
    return rowsAffected(affected) > 0;
  }

  async listSchedules(query: ScheduleQuery): Promise<ScheduleRecord[]> {
    const q = this.client().from(this.t.schedules);
    if (query.namespace !== undefined) {
      q.whereIn('namespace', namespaceFilterValues(query.namespace));
    }
    if (query.workflow !== undefined) q.where('workflow', query.workflow);
    if (query.paused !== undefined) q.where('paused', query.paused);
    if (query.tag !== undefined) {
      q.whereRaw(`tags like ? escape '!'`, [`%"${escapeLike(query.tag)}"%`]);
    }
    if (query.dueBy !== undefined) {
      q.where('paused', false)
        .whereNotNull('next_fire_at')
        .where('next_fire_at', '<=', query.dueBy);
    }
    // Soonest-due first, never-firing (NULL) last, id as the stable tie-break.
    q.orderByRaw('case when next_fire_at is null then 1 else 0 end asc')
      .orderBy('next_fire_at', 'asc')
      .orderBy('id', 'asc');
    if (query.limit != null) q.limit(query.limit);
    if (query.offset) q.offset(query.offset);
    return ((await q) as ScheduleRow[]).map(rowToSchedule);
  }

  async listRuns(query: RunQuery): Promise<WorkflowRun[]> {
    const q = this.scopedRuns(query);

    // Newest first — recent runs on top in the dashboard — and `id` breaks a tie on `created_at`, so
    // runs created in the same millisecond keep one order across pages.
    q.orderBy('created_at', 'desc').orderBy('id', 'desc');
    const after = query.after;
    if (after !== undefined) {
      // Keyset: strictly past the previous page's last run, spelled so every dialect range-scans
      // `created_at`. No offset at all.
      q.where((seek: AnyQuery) => {
        seek.where('created_at', '<=', after.createdAt).where((tie: AnyQuery) => {
          tie.where('created_at', '<', after.createdAt).orWhere('id', '<', after.id);
        });
      });
      if (query.size !== undefined) q.limit(Math.max(0, Math.trunc(query.size)));
      return ((await q) as RunRow[]).map(rowToRun);
    }
    // The 1-based `page`/`size` the caller speaks becomes SQL's 0-based window HERE — the only
    // place this adapter knows about an offset at all (see `runPageWindow`).
    const { limit, offset } = runPageWindow(query);
    if (limit !== undefined) q.limit(limit);
    if (offset > 0) q.offset(offset);

    const rows = await q;
    return (rows as RunRow[]).map(rowToRun);
  }

  /**
   * The distinct values of ONE filter axis over the runs matching `query`, with counts — what a
   * console's pickers list.
   *
   * Column axes (`workflow`/`status`/`namespace`) are a `GROUP BY` over the whole matching set, so
   * their counts are exact. `tag` and the attribute axes live in a JSON column and a side table with
   * no portable expansion across SQLite/Postgres/MySQL, so they are counted in-process over a
   * bounded scan of the newest matching runs — approximate by design (see `scanRunValueFacets`).
   */
  async runValueFacets(
    axis: RunValueAxis,
    query: RunFacetQuery,
    opts?: RunValueFacetOptions,
  ): Promise<RunValueFacetRow[]> {
    const limit = Math.max(0, opts?.limit ?? RUN_VALUE_FACET_LIMIT);
    if (limit === 0) return [];
    if (!axisIsRunColumn(axis)) {
      // `scanRunValueFacets`' window (`listRuns` page 1 of `scan`, newest first), reading only the
      // columns the count looks at instead of every run's payloads.
      const { limit: scan } = runPageWindow({ page: 1, size: opts?.scan ?? RUN_VALUE_FACET_SCAN });
      const q = this.scopedRuns(query).select(RUN_VALUE_SCAN_COLUMNS).orderBy('created_at', 'desc');
      if (scan !== undefined) q.limit(scan);
      return runValueFacetsFromRuns(((await q) as RunRow[]).map(rowToRun), axis, opts);
    }
    const column = axis.field === 'tenant' ? 'tenant_id' : axis.field;
    const needle = opts?.search?.trim().toLowerCase();
    // One pass over the matching runs (the shape `runFacets` uses), not a self semi-join on `id`.
    const q = this.scopedRuns(query)
      .select(`${column} as value`)
      .count('* as count')
      .groupBy(column);
    if (needle) q.andWhereRaw(`lower(${column}) like ? escape '!'`, [`%${escapeLike(needle)}%`]);
    const rows = (await q) as Array<{ value: string | null; count: number | string }>;
    return mergeRunValueFacetRows(
      rows.map((row) => ({
        // A legacy '' namespace counts as the default pool, as everywhere else.
        value: column === 'namespace' ? normalizeNamespace(row.value) : row.value,
        count: Number(row.count),
      })),
      { ...opts, search: undefined },
    );
  }

  /**
   * The runs matching `query`'s predicates (no ordering, no paging) — one source of truth shared by
   * {@link listRuns} and {@link runValueFacets}, so the values a picker offers are counted over
   * exactly the set the list would show.
   */
  private scopedRuns(query: RunFacetQuery & Pick<RunQuery, 'status' | 'statuses'>): AnyQuery {
    const q: AnyQuery = this.fenced(this.client().from(this.t.runs));

    if (query.workflow) q.where('workflow', query.workflow);
    if (query.workflows) {
      // `workflow IN (...)`; an empty set matches nothing (mirrors the in-memory store).
      if (query.workflows.length) q.whereIn('workflow', query.workflows);
      else q.whereRaw('1 = 0');
    }
    if (query.excludeWorkflows?.length) q.whereNotIn('workflow', query.excludeWorkflows);
    if (query.namespace !== undefined) {
      q.whereIn('namespace', namespaceFilterValues(query.namespace));
    }
    if (query.namespaces) {
      if (query.namespaces.length) {
        q.whereIn('namespace', query.namespaces.flatMap(namespaceFilterValues));
      } else q.whereRaw('1 = 0');
    }
    if (query.origin) q.where('origin', query.origin);
    if (query.tenantId !== undefined) q.where('tenant_id', query.tenantId);
    if (query.tenantIds) {
      // `tenant_id IN (...)`, with `null` standing for "no tenant"; an empty set matches nothing.
      const ids = query.tenantIds.filter((id): id is string => id !== null);
      const withNull = query.tenantIds.includes(null);
      if (ids.length === 0 && !withNull) q.whereRaw('1 = 0');
      else {
        q.andWhere((or: AnyQuery) => {
          if (ids.length) or.orWhereIn('tenant_id', ids);
          if (withNull) or.orWhereNull('tenant_id');
        });
      }
    }
    if (query.status) q.where('status', query.status);
    if (query.statuses) {
      // `status IN (...)`; an empty set matches nothing (mirrors the in-memory store).
      if (query.statuses.length) q.whereIn('status', query.statuses);
      else q.whereRaw('1 = 0');
    }
    // `tags` is stored as a JSON array string; match the quoted token so `etl` doesn't match `etl-foo`.
    // LIKE metacharacters in the tag VALUE are escaped so `50%_off` matches itself, not a pattern.
    if (query.tag === LIFECYCLE_PENDING_INDEXED_TAG && this.client().dialect.name === 'postgres') {
      // The partial index's own predicate, verbatim (see LIFECYCLE_PENDING_INDEX): the owed-event
      // listing then reads that small index instead of the whole table.
      q.whereRaw(LIFECYCLE_PENDING_PREDICATE);
    } else if (query.tag) {
      q.whereRaw(`tags like ? escape '!'`, [`%"${escapeLike(query.tag)}"%`]);
    }
    if (query.tags) {
      if (query.tags.length) {
        q.andWhere((or: AnyQuery) => {
          for (const tag of query.tags as string[]) {
            or.orWhereRaw(`tags like ? escape '!'`, [`%"${escapeLike(tag)}"%`]);
          }
        });
      } else q.whereRaw('1 = 0');
    }

    // Time-range and due-timer predicates push down too (the sweep/recovery poll paths lean on
    // these instead of fetching every in-flight run and comparing in process).
    if (query.createdBefore !== undefined) q.where('created_at', '<=', query.createdBefore);
    if (query.createdAfter !== undefined) q.where('created_at', '>=', query.createdAfter);
    if (query.updatedBefore !== undefined) q.where('updated_at', '<=', query.updatedBefore);
    if (query.updatedAfter !== undefined) q.where('updated_at', '>=', query.updatedAfter);
    if (query.wakeBefore !== undefined) {
      q.whereNotNull('wake_at').where('wake_at', '<=', query.wakeBefore);
    }

    // Typed/range attribute predicates push DOWN into SQL via one EXISTS per filter against the
    // normalized side-table — so the DB filters AND paginates, no full scan + in-process filter.
    if (query.attributes?.length) {
      for (const f of query.attributes) this.applyAttributeExists(q, f);
    }
    return q;
  }

  /**
   * Add one attribute predicate as a correlated EXISTS subquery on the side-table. `<>` (ne) also
   * excludes runs where the attribute is absent (the missing-key-never-matches contract): EXISTS
   * already requires the key row present, so EXISTS(... <> ...) is exactly ne-with-present. Numeric
   * operands compare `num_value`, everything else `str_value`. `in` becomes one EXISTS with a
   * `WHERE IN` over the set — an OR inside a single predicate, which ANDed `eq`s cannot express.
   */
  private applyAttributeExists(q: AnyQuery, f: AttributeFilter): void {
    const col = attributeColumnFor(f) === 'numValue' ? 'num_value' : 'str_value';
    if (f.op === 'in') {
      const operands = attributeOperands(f);
      // An empty set matches nothing — and `WHERE IN ()` is invalid SQL, so spell it directly.
      if (operands.length === 0) {
        q.whereRaw('1 = 0');
        return;
      }
      q.whereExists((sub: AnyQuery) => {
        sub
          .from(this.t.attributes)
          .whereRaw('?? = ??', [`${this.t.attributes}.run_id`, `${this.t.runs}.id`])
          .andWhere(`${this.t.attributes}.key`, f.key)
          .whereIn(`${this.t.attributes}.${col}`, operands);
      });
      return;
    }
    const cmp = sqlComparator(f.op);
    const operand = attributeOperand(f);
    q.whereExists((sub: AnyQuery) => {
      sub
        .from(this.t.attributes)
        .whereRaw('?? = ??', [`${this.t.attributes}.run_id`, `${this.t.runs}.id`])
        .andWhere(`${this.t.attributes}.key`, f.key)
        .andWhere(`${this.t.attributes}.${col}`, cmp, operand);
    });
  }

  async listCheckpoints(runId: string): Promise<StepCheckpoint[]> {
    const rows = await this.client()
      .from(this.t.checkpoints)
      .where('run_id', runId)
      .orderBy('seq', 'asc');
    return (rows as CheckpointRow[]).map(rowToCheckpoint);
  }

  async listCheckpointsForReplay(runId: string): Promise<StepCheckpoint[]> {
    const hot = this.hot();
    const rows = (
      hot
        ? await hot.rows(this.sql.replayCheckpoints, [runId])
        : await this.client()
            .from(this.t.checkpoints)
            .where('run_id', runId)
            .orderBy('seq', 'asc')
            .select(...CHECKPOINT_COLUMNS_BUT_INPUT)
    ) as CheckpointRow[];
    // The input of every row but a completed one, read by seq: a row that completed since the read
    // above still gets its input, as that read reported it unsettled.
    const unsettled = rows
      .filter((row) => row.status !== 'completed')
      .map((row) => Number(row.seq));
    if (unsettled.length > 0) {
      const inputs = new Map<number, string | null>();
      for (let at = 0; at < unsettled.length; at += CHECKPOINT_BATCH) {
        const found = (await this.client()
          .from(this.t.checkpoints)
          .where('run_id', runId)
          .whereIn('seq', unsettled.slice(at, at + CHECKPOINT_BATCH))
          .select('seq', 'input')) as Array<{ seq: number | string; input: string | null }>;
        for (const { seq, input } of found) inputs.set(Number(seq), input);
      }
      for (const row of rows) {
        if (row.status !== 'completed') row.input = inputs.get(Number(row.seq)) ?? null;
      }
    }
    return rows.map(rowToCheckpoint);
  }

  async getLatestCheckpointByName(
    runId: string,
    name: string,
  ): Promise<StepCheckpoint | undefined> {
    const row = await this.client()
      .from(this.t.checkpoints)
      .where('run_id', runId)
      .andWhere('name', name)
      .orderBy('seq', 'desc')
      .first();
    return row ? rowToCheckpoint(row as CheckpointRow) : undefined;
  }

  async listCheckpointsByNamePrefix(runId: string, prefixes: string[]): Promise<StepCheckpoint[]> {
    if (prefixes.length === 0) return [];
    const rows = await this.client()
      .from(this.t.checkpoints)
      .where('run_id', runId)
      .andWhere((q) => {
        for (const p of prefixes) q.orWhereRaw(`name like ? escape '!'`, [`${escapeLike(p)}%`]);
      })
      .orderBy('seq', 'asc');
    return (rows as CheckpointRow[]).map(rowToCheckpoint);
  }

  async countCheckpoints(
    runId: string,
    fromSeq: number,
    toSeq: number,
    statuses: StepCheckpoint['status'][],
  ): Promise<number> {
    if (statuses.length === 0) return 0;
    const hot = this.hot();
    if (hot) {
      const rows = await hot.rows(this.sql.countCheckpoints, [runId, fromSeq, toSeq, statuses]);
      return Number(rows[0]?.count ?? 0);
    }
    const rows = await this.client()
      .from(this.t.checkpoints)
      .where('run_id', runId)
      .andWhere('seq', '>=', fromSeq)
      .andWhere('seq', '<=', toSeq)
      .whereIn('status', statuses)
      .count('* as count');
    return Number((rows as Array<{ count: number | string }>)[0]?.count ?? 0);
  }

  /** The highest matching seq through the `(run_id, seq)` primary key, read downward, `LIMIT 1`. */
  async hasCheckpoints(
    runId: string,
    fromSeq: number,
    toSeq: number,
    statuses: StepCheckpoint['status'][],
  ): Promise<boolean> {
    if (statuses.length === 0) return false;
    const row = await this.client()
      .from(this.t.checkpoints)
      .select('seq')
      .where('run_id', runId)
      .andWhere('seq', '>=', fromSeq)
      .andWhere('seq', '<=', toSeq)
      .whereIn('status', statuses)
      .orderBy('seq', 'desc')
      .first();
    return row !== undefined && row !== null;
  }

  /**
   * One `GROUP BY parallel_group, status, <name kind>` over the run's checkpoints — the buckets a run
   * detail summarizes a fan from, without loading its rows. The name-kind `CASE` is the SQL of
   * `checkpointNameKind` (case-sensitive prefix tests, like `startsWith`), and
   * `min(coalesce(enqueued_at, started_at))` reads `enqueuedAt` the way {@link listCheckpoints} does.
   */
  async checkpointStats(
    runId: string,
    opts?: { group?: string | undefined },
  ): Promise<CheckpointStat[]> {
    const client = this.client();
    const kind = nameKindSql(client.dialect.name);
    const q = client
      .from(this.t.checkpoints)
      .select('parallel_group as grp', 'status')
      .select(client.raw(`${kind} as name_kind`))
      .count('* as n')
      .min('seq as min_seq')
      .max('seq as max_seq')
      .min('name as min_name')
      .max('name as max_name')
      .select(client.raw('min(coalesce(enqueued_at, started_at)) as min_enqueued_at'))
      .min('started_at as min_started_at')
      .max('started_at as max_started_at')
      .max('finished_at as max_finished_at')
      .sum('attempts as sum_attempts')
      .where('run_id', runId);
    if (opts?.group !== undefined) q.andWhere('parallel_group', opts.group);
    q.groupBy('parallel_group', 'status').groupByRaw(kind);
    const rows = (await q) as Array<Record<string, unknown>>;
    // Counts, sums and bigint aggregates come back as strings on Postgres/MySQL.
    const ms = (value: unknown) => new Date(Number(value));
    return rows.map((row) => ({
      group: (row.grp as string | null) ?? null,
      status: row.status as StepCheckpoint['status'],
      nameKind: row.name_kind as CheckpointNameKind,
      count: Number(row.n),
      minSeq: Number(row.min_seq),
      maxSeq: Number(row.max_seq),
      minName: String(row.min_name),
      maxName: String(row.max_name),
      minEnqueuedAt: ms(row.min_enqueued_at),
      minStartedAt: ms(row.min_started_at),
      maxStartedAt: ms(row.max_started_at),
      maxFinishedAt: ms(row.max_finished_at),
      sumAttempts: Number(row.sum_attempts),
    }));
  }

  /**
   * The run's checkpoints matching `query`, in `seq` order and paged in the database — a fan's
   * failures or one page of its members without the rest of the run. An excluded group keeps the
   * ungrouped rows (`parallel_group is null or not in (...)`); an empty `statuses`/`namePrefixes`
   * matches nothing, so it returns before querying.
   */
  async queryCheckpoints(runId: string, query: CheckpointQuery): Promise<StepCheckpoint[]> {
    if (query.statuses?.length === 0 || query.namePrefixes?.length === 0) return [];
    const client = this.client();
    const q = client.from(this.t.checkpoints).where('run_id', runId);
    if (query.group !== undefined) q.andWhere('parallel_group', query.group);
    if (query.excludeGroups?.length) {
      const excluded = query.excludeGroups;
      q.andWhere((sub) => {
        sub.whereNull('parallel_group').orWhereNotIn('parallel_group', excluded);
      });
    }
    if (query.statuses) q.whereIn('status', query.statuses);
    if (query.namePrefixes) {
      const prefixes = query.namePrefixes;
      const dialect = client.dialect.name;
      q.andWhere((sub) => {
        for (const prefix of prefixes) {
          sub.orWhereRaw(prefixSql(dialect, 'name', prefix), [prefix]);
        }
      });
    }
    q.orderBy('seq', 'asc');
    if (query.limit !== undefined) q.limit(query.limit);
    if (query.offset) {
      // An OFFSET alone is not valid SQL on SQLite/MySQL; an unbounded page gets a limit no run reaches.
      if (query.limit === undefined) q.limit(Number.MAX_SAFE_INTEGER);
      q.offset(query.offset);
    }
    return ((await q) as CheckpointRow[]).map(rowToCheckpoint);
  }

  // --- internals ----------------------------------------------------------

  /** Rewrite a run's normalized attribute rows: delete the old set, insert the current one. Mirrors
   *  the in-memory store's reindex so the side-table always reflects the run's live searchAttributes. */
  private async reindexAttributes(
    client: Client,
    runId: string,
    attributes: WorkflowRun['searchAttributes'],
  ): Promise<void> {
    await client.from(this.t.attributes).where('run_id', runId).delete();
    const rows = normalizeAttributeRows(runId, attributes);
    if (rows.length) {
      await client.table(this.t.attributes).multiInsert(
        rows.map((r) => ({
          run_id: r.runId,
          key: r.key,
          str_value: r.strValue,
          num_value: r.numValue,
        })),
      );
    }
  }
}

/**
 * Serialize the store's work on a transaction client. A transaction is ONE connection: two store
 * calls in flight at once (a background run pickup next to a request's own write, under an app's test
 * `wrapInGlobalTransaction`) would send overlapping queries down it, which `pg` deprecates (and 9.0
 * removes), and a statement could land inside a savepoint the other call is rolling back. So while
 * the store's client is a transaction, each call waits for the previous one on that transaction to
 * finish. Re-entrant: a store method calling another one in the same call does not wait for itself.
 * A store on a plain connection is untouched (its pool hands each query its own connection).
 */
const transactionTails = new WeakMap<object, Promise<unknown>>();
const holdingTransaction = new AsyncLocalStorage<object>();

function serializeOnTransactions(proto: object): void {
  const AsyncFunction = (async () => {}).constructor;
  for (const name of Object.getOwnPropertyNames(proto)) {
    if (name === 'constructor') continue;
    const descriptor = Object.getOwnPropertyDescriptor(proto, name);
    const original = descriptor?.value as unknown;
    if (typeof original !== 'function' || !(original instanceof AsyncFunction)) continue;
    const method = original as (this: LucidStateStore, ...args: unknown[]) => Promise<unknown>;
    Object.defineProperty(proto, name, {
      ...descriptor,
      value: function (this: LucidStateStore, ...args: unknown[]): Promise<unknown> {
        const client = (this as unknown as { client(): QueryClientContract }).client();
        if (!client.isTransaction || holdingTransaction.getStore() === client) {
          return method.apply(this, args);
        }
        const previous = transactionTails.get(client) ?? Promise.resolve();
        const run = previous.then(
          () => holdingTransaction.run(client, () => method.apply(this, args)),
          () => holdingTransaction.run(client, () => method.apply(this, args)),
        );
        transactionTails.set(
          client,
          run.catch(() => undefined),
        );
        return run;
      },
    });
  }
}

serializeOnTransactions(LucidStateStore.prototype);

/**
 * Escape LIKE metacharacters (`%`, `_`) — and the escape character itself — using `!` as the ESCAPE
 * char. `!` because a backslash inside a SQL string literal is dialect-divergent (MySQL treats it as
 * its own string escape; SQLite has no default LIKE escape at all), while `'!'` is byte-identical
 * everywhere. Pair every use with `ESCAPE '!'`. Without this, a tag or picker-search value
 * containing `%`/`_` silently widened (or broke) the match.
 */
/** Rows per multi-row INSERT in {@link LucidStateStore.registerChildWaits}. */
const CHILD_WAIT_ROWS = 100;

/** Run ids per `IN (...)` in {@link LucidStateStore.deleteRuns}. */
const DELETE_RUNS_CHUNK = 500;

/**
 * The run columns the singleton admission decision reads (id, workflow, status, tags, creation
 * order) plus the ones `rowToRun` always maps. Read under `FOR UPDATE` for every waiter of the key,
 * so leaving out the payload columns (`input`/`output`/`error`) saves moving and parsing them.
 */
const SINGLETON_ADMISSION_COLUMNS = [
  'id',
  'workflow',
  'workflow_version',
  'status',
  'namespace',
  'tags',
  'created_at',
  'updated_at',
];

/**
 * The run columns the tag/attribute value pickers read (`tags`, `search_attributes`) plus the ones
 * `rowToRun` always maps: a picker scans thousands of runs and never looks at their payloads.
 */
const RUN_VALUE_SCAN_COLUMNS = [
  'id',
  'workflow',
  'workflow_version',
  'status',
  'namespace',
  'tags',
  'search_attributes',
  'created_at',
  'updated_at',
];

/**
 * One conditional UPDATE: the `status = 'pending'` predicate is the compare, the affected-row count
 * the answer. A missing row matches nothing, so it is never created.
 */
/** Most seqs one `IN (...)` read of checkpoints carries. */
const CHECKPOINT_BATCH = 500;
/** Runs per joined read of {@link LucidStateStore.settleResultsIfPending}'s plain path. */
const SETTLE_READ_RUNS = 100;
/** Most checkpoint rows one multi-row upsert writes (kept under every dialect's bind limit). */
const CHECKPOINT_UPSERT_BATCH = 200;

/** One multi-row `INSERT … ON CONFLICT (run_id, seq) DO UPDATE` (MySQL: `ON DUPLICATE KEY`). */
async function upsertCheckpointRows(
  client: Client,
  checkpointsTable: string,
  checkpoints: StepCheckpoint[],
): Promise<void> {
  if (checkpoints.length === 0) return;
  await client
    .insertQuery()
    .table(checkpointsTable)
    .knexQuery.insert(checkpoints.map(checkpointToRow))
    .onConflict(['run_id', 'seq'])
    .merge();
}

async function updateCheckpointIfPending(
  client: Client,
  checkpointsTable: string,
  checkpoint: StepCheckpoint,
): Promise<boolean> {
  const { run_id: _runId, seq: _seq, ...row } = checkpointToRow(checkpoint);
  const affected = await client
    .from(checkpointsTable)
    .where('run_id', checkpoint.runId)
    .andWhere('seq', checkpoint.seq)
    .andWhere('status', 'pending')
    .update(row);
  return rowsAffected(affected) > 0;
}

/**
 * A case-sensitive "`column` starts with ?" predicate, binding the prefix once. `LIKE` would ignore
 * case on SQLite and on MySQL's default collations (and treat `_` as a wildcard), where the JS
 * `startsWith` this must agree with does not. MySQL compares bytes via `BINARY`.
 */
function prefixSql(dialect: string, column: string, prefix: string): string {
  const head = `substr(${column}, 1, ${prefix.length})`;
  return dialect === 'mysql' ? `binary ${head} = ?` : `${head} = ?`;
}

/** The SQL `CASE` of `checkpointNameKind` over the `name` column. */
function nameKindSql(dialect: string): string {
  const starts = (prefix: string) => {
    const head = `substr(name, 1, ${prefix.length})`;
    return dialect === 'mysql' ? `binary ${head} = '${prefix}'` : `${head} = '${prefix}'`;
  };
  return (
    `case when ${starts('signal:child:')} then 'child' ` +
    `when ${starts('fan:')} then 'folded' ` +
    `when ${starts('spawn:')} then 'spawn' else 'step' end`
  );
}

function escapeLike(value: string): string {
  return value.replace(/[!%_]/g, (c) => `!${c}`);
}

// --- the Postgres hot path's statements (see `lucid-pg-hot-path.ts`) --------------------------------

const CHECKPOINT_LIST = CHECKPOINT_COLUMNS_BUT_INPUT.map(quote).join(', ');
/**
 * The runs columns every schema has. The hot path names its columns instead of `*`: a named prepared
 * statement's result type is fixed when it is parsed, so a `*` statement fails ("cached plan must
 * not change result type") once a column is added under it — another pod's `ensureSchema` during a
 * rolling upgrade.
 */
const RUN_BASE_COLUMNS = [
  'id',
  'workflow',
  'workflow_version',
  'status',
  'namespace',
  'input',
  'output',
  'error',
  'wake_at',
  'locked_by',
  'locked_until',
  'recovery_attempts',
  'tags',
  'search_attributes',
  'priority',
  'created_at',
  'updated_at',
] as const;
/** Runs columns that arrived in later schema waves: read only when the table has them. */
const RUN_OPTIONAL_COLUMNS = [
  'origin',
  'awaiting_decision_task_id',
  'wake_requested_at',
  'tenant_id',
  'tenant_kind',
] as const;
/** Checkpoint columns that arrived in later schema waves: read only when the table has them. */
const CHECKPOINT_OPTIONAL_COLUMNS = [
  'queue',
  'parallel_group',
  'last_heartbeat_at',
  'heartbeat_progress',
  // Not in CHECKPOINT_COLUMNS_BUT_INPUT: the other explicit reads leave it out (see CheckpointRow).
  'transport',
] as const;
const CHECKPOINT_BASE_COLUMNS = [
  ...CHECKPOINT_COLUMNS_BUT_INPUT.filter(
    (c) => !(CHECKPOINT_OPTIONAL_COLUMNS as readonly string[]).includes(c),
  ),
  'input',
];
/** The later-wave columns present, in the configured schema (`?` first) or the current one. */
const COLUMNS_PRESENT_SQL = `select "table_name", "column_name" from information_schema.columns where "table_schema" = coalesce(?, current_schema()) and "table_name" = any(?) and "column_name" = any(?)`;
const BUFFERED_SIGNAL_LIST = ['id', 'token', 'payload'].map(quote).join(', ');
const BUFFERED_EVENT_LIST = ['id', 'name', 'payload', 'published_at'].map(quote).join(', ');

/** The hot reads whose column list depends on the schema: the run reads and the checkpoint read. */
interface HotReads {
  get: string;
  getScoped: string;
  lockAndGet: string;
  lockAndGetScoped: string;
  getCheckpoint: string;
  /** {@link LucidStateStore.beginTurn} on Postgres (see {@link beginTurnPgSql}). */
  beginTurn: string;
  beginTurnScoped: string;
  /** The runs column list (quoted, comma-joined) these reads name. */
  runCols: string;
}

/**
 * The Postgres hot path's statements over the tables of one schema (a quoted `"schema"."table"`, or
 * the bare table without one): built once per schema, see {@link hotStatements}.
 */
interface HotStatements {
  /** {@link HotReads} for the runs column list `cols` and checkpoints column list `checkpointCols`
   *  (each quoted, comma-joined). */
  reads(cols: string, checkpointCols: string): HotReads;
  runInStatuses: string;
  releaseLock: string;
  releaseOwnLock: string;
  releaseUnlessWake: string;
  lockedBy: string;
  renewLock: string;
  checkpointsForSettle: string;
  replayCheckpoints: string;
  countCheckpoints: string;
  oldestBufferedSignal: string;
  deleteBufferedSignal: string;
  bufferedEvents: string;
  /**
   * `INSERT` of a run that writes nothing when its id is taken, returning the id it wrote; when it
   * writes, it also deletes the attribute rows of that id.
   */
  insertRunIfAbsentClearingAttributes(keys: string[]): string;
  /** `INSERT` of a checkpoint that writes nothing when its position is taken. */
  insertCheckpointIfAbsent(keys: string[]): string;
  /** `INSERT` of a checkpoint that overwrites the columns `keys` of the row at its position. */
  upsertCheckpoint(keys: string[]): string;
  /** {@link upsertCheckpoint} as MySQL writes it (`ON DUPLICATE KEY UPDATE`, as Knex's merge). */
  upsertCheckpointMysql(keys: string[]): string;
  /** `UPDATE` of one run's columns `keys`, with a status predicate when `conditional`. */
  updateRun(keys: string[], conditional: boolean): string;
  /**
   * {@link updateRun} of a suspend (conditional) that also lets go of the lease unless a wake was
   * requested, returning whether the lease is no longer the owner's and which of the wait seqs are
   * settled (see `LucidStateStore.suspendTurnReleasing`). Bindings: the `keys` values, the owner
   * twice, the run id, the statuses, the owner, the run id, the wait seqs.
   */
  suspendReleasing(keys: string[]): string;
  /**
   * {@link updateRun} for a terminal settle; with `unmarked`, it also only matches a row whose tags
   * carry no singleton marker (see `LucidStateStore.settleTerminallyHot`).
   */
  settleRun(keys: string[], conditional: boolean, unmarked: boolean, releasing?: boolean): string;
}

/** A completed-or-not checkpoint as a `json_build_object` of the replay columns (`input` only when
 *  the step is not completed, as the replay read). */
const HISTORY_OBJECT = CHECKPOINT_COLUMNS_BUT_INPUT.map((col) => `'${col}', c.${quote(col)}`)
  .concat([`'input', case when c."status" = 'completed' then null else c."input" end`])
  .join(', ');

/**
 * {@link LucidStateStore.beginTurn} on Postgres, one statement. `prev` reads the run's status under a
 * row lock, so the `UPDATE` (the lease's compare-and-set, and `pending` → `running` when asked) knows
 * whether it started the run; the history and frontier are subqueries of the `RETURNING`, only
 * evaluated when asked for. Placeholders: run id, owner, lease until, start keys, start keys, now
 * (updated_at), now (lease check), skipped statuses, [scope namespaces], history?, history?.
 */
function beginTurnPgSql(
  runs: string,
  checkpoints: string,
  waiters: string,
  runCols: string,
  scoped: boolean,
): string {
  const cols = runCols
    .split(', ')
    .map((c) => `r.${c}`)
    .join(', ');
  const starts = `r."status" = 'pending' and (r."workflow" || chr(31) || r."workflow_version") = any(?::text[])`;
  return `with prev as (select "id", "status" from ${runs} where "id" = ? for update)
update ${runs} as r set "locked_by" = ?, "locked_until" = ?,
  "status" = case when ${starts} then 'running' else r."status" end,
  "updated_at" = case when ${starts} then ?::bigint else r."updated_at" end
from prev
where r."id" = prev."id" and (r."locked_until" is null or r."locked_until" <= ?)
  and not (r."status" = any(?::text[]))${scoped ? ` and r."namespace" = any(?::text[])` : ''}
returning ${cols}, prev."status" as "prev_status",
  case when ?::boolean then (select coalesce(json_agg(json_build_object(${HISTORY_OBJECT}) order by c."seq"), '[]'::json) from ${checkpoints} as c where c."run_id" = r."id") end as "history",
  case when ?::boolean then greatest(
    (select max(c."seq") from ${checkpoints} as c where c."run_id" = r."id"),
    (select max(w."seq") from ${waiters} as w where w."run_id" = r."id")) end as "frontier"`;
}

/** {@link TurnStart} of a leased run row, its previous status and (maybe) history and frontier. */
function turnStartOf(
  row: Record<string, unknown>,
  prevStatus: unknown,
  history: StepCheckpoint[] | undefined,
  frontier: number | undefined,
): TurnStart {
  const run = rowToRun(row as unknown as RunRow);
  const started = prevStatus === 'pending' && run.status === 'running';
  return history === undefined ? { run, started } : { run, started, history, frontier };
}

/** The frontier of `history`: its highest seq, or the highest waiter seq when higher (`-1` none). */
function frontierOf(history: StepCheckpoint[], waiterSeq: unknown): number {
  let max = waiterSeq == null ? -1 : Number(waiterSeq);
  for (const cp of history) if (cp.seq > max) max = cp.seq;
  return max;
}

/** A quoted, schema-qualified table name for raw SQL: `"schema"."table"`, or `"table"`. */
function quotedTable(schema: string | undefined, table: string): string {
  return schema ? `${quote(schema)}.${quote(table)}` : quote(table);
}

const hotStatementsBySchema = new Map<string, HotStatements>();

/** {@link HotStatements} for `schema` (the connection's current schema when unset). */
function hotStatements(schema: string | undefined): HotStatements {
  const cacheKey = schema ?? '';
  const cached = hotStatementsBySchema.get(cacheKey);
  if (cached) return cached;
  const RUNS_T = quotedTable(schema, DURABLE_TABLES.runs);
  const CHECKPOINTS_T = quotedTable(schema, DURABLE_TABLES.checkpoints);
  const ATTRIBUTES_T = quotedTable(schema, DURABLE_TABLES.attributes);
  const SIGNALS_T = quotedTable(schema, DURABLE_TABLES.bufferedSignals);
  const EVENTS_T = quotedTable(schema, DURABLE_TABLES.bufferedEvents);
  const WAITERS_T = quotedTable(schema, DURABLE_TABLES.signalWaiters);
  /** Statements whose column list is the row's own keys, built once per key set. */
  const shaped = new Map<string, string>();
  const shapedSql = (key: string, build: () => string): string => {
    let text = shaped.get(key);
    if (text === undefined) {
      text = build();
      shaped.set(key, text);
    }
    return text;
  };
  /** `INSERT` of one row of `table` (quoted) with the columns `keys`. */
  const insertSql = (table: string, keys: string[]): string =>
    `insert into ${table} (${keys.map(quote).join(', ')}) values (${keys.map(() => '?').join(', ')})`;
  const statements: HotStatements = {
    reads: (cols, checkpointCols) => ({
      runCols: cols,
      beginTurn: shapedSql(`begin-turn:${cols}`, () =>
        beginTurnPgSql(RUNS_T, CHECKPOINTS_T, WAITERS_T, cols, false),
      ),
      beginTurnScoped: shapedSql(`begin-turn-scoped:${cols}`, () =>
        beginTurnPgSql(RUNS_T, CHECKPOINTS_T, WAITERS_T, cols, true),
      ),
      getCheckpoint: shapedSql(
        `checkpoint-get:${checkpointCols}`,
        () =>
          `select ${checkpointCols} from ${CHECKPOINTS_T} where "run_id" = ? and "seq" = ? limit 1`,
      ),
      get: shapedSql(
        `run-get:${cols}`,
        () => `select ${cols} from ${RUNS_T} where "id" = ? limit 1`,
      ),
      getScoped: shapedSql(
        `run-get-scoped:${cols}`,
        () => `select ${cols} from ${RUNS_T} where "id" = ? and "namespace" = any(?) limit 1`,
      ),
      lockAndGet: shapedSql(
        `run-lock:${cols}`,
        () =>
          `update ${RUNS_T} set "locked_by" = ?, "locked_until" = ? where "id" = ? and ("locked_until" is null or "locked_until" <= ?) returning ${cols}`,
      ),
      lockAndGetScoped: shapedSql(
        `run-lock-scoped:${cols}`,
        () =>
          `update ${RUNS_T} set "locked_by" = ?, "locked_until" = ? where "id" = ? and ("locked_until" is null or "locked_until" <= ?) and "namespace" = any(?) returning ${cols}`,
      ),
    }),
    runInStatuses: `select 1 from ${RUNS_T} where "id" = ? and "status" = any(?) limit 1`,
    releaseLock: `update ${RUNS_T} set "locked_by" = null, "locked_until" = null where "id" = ?`,
    releaseOwnLock: `update ${RUNS_T} set "locked_by" = null, "locked_until" = null where "id" = ? and "locked_by" = ?`,
    releaseUnlessWake: `update ${RUNS_T} set "locked_by" = null, "locked_until" = null where "id" = ? and "locked_by" = ? and "wake_requested_at" is null`,
    lockedBy: `select "locked_by" from ${RUNS_T} where "id" = ? limit 1`,
    renewLock: `update ${RUNS_T} set "locked_until" = ? where "id" = ? and "locked_by" = ?`,
    checkpointsForSettle: `select ${CHECKPOINT_LIST} from ${CHECKPOINTS_T} where "run_id" = ? and "seq" = any(?)`,
    replayCheckpoints: `select ${CHECKPOINT_LIST} from ${CHECKPOINTS_T} where "run_id" = ? order by "seq" asc`,
    countCheckpoints: `select count(*) as "count" from ${CHECKPOINTS_T} where "run_id" = ? and "seq" >= ? and "seq" <= ? and "status" = any(?)`,
    oldestBufferedSignal: `select ${BUFFERED_SIGNAL_LIST} from ${SIGNALS_T} where "token" = ? order by "id" asc limit 1`,
    deleteBufferedSignal: `delete from ${SIGNALS_T} where "id" = ?`,
    bufferedEvents: `select ${BUFFERED_EVENT_LIST} from ${EVENTS_T} where "name" = ? order by "published_at" asc limit ?`,
    insertRunIfAbsentClearingAttributes: (keys) =>
      shapedSql(
        `insert-run-if-absent-clearing:${keys.join(',')}`,
        () =>
          `with "inserted" as (${insertSql(RUNS_T, keys)} on conflict ("id") do nothing returning "id"), ` +
          `"cleared" as (delete from ${ATTRIBUTES_T} where "run_id" in (select "id" from "inserted")) ` +
          `select "id" from "inserted"`,
      ),
    upsertCheckpointMysql: (keys) =>
      shapedSql(`upsert-checkpoint-mysql:${keys.join(',')}`, () => {
        const set = keys.map((k) => `${quote(k)} = values(${quote(k)})`).join(', ');
        return `${insertSql(CHECKPOINTS_T, keys)} on duplicate key update ${set}`;
      }),
    upsertCheckpoint: (keys) =>
      shapedSql(`upsert-checkpoint:${keys.join(',')}`, () => {
        // As Knex's `.onConflict(['run_id', 'seq']).merge()`: every written column is overwritten.
        const set = keys
          .filter((k) => k !== 'run_id' && k !== 'seq')
          .map((k) => `${quote(k)} = excluded.${quote(k)}`)
          .join(', ');
        return `${insertSql(CHECKPOINTS_T, keys)} on conflict ("run_id", "seq") do update set ${set}`;
      }),
    insertCheckpointIfAbsent: (keys) =>
      shapedSql(
        `insert-if-absent:${keys.join(',')}`,
        () =>
          `${insertSql(CHECKPOINTS_T, keys)} on conflict ("run_id", "seq") do nothing returning "seq"`,
      ),
    updateRun: (keys, conditional) =>
      shapedSql(`update-run:${conditional}:${keys.join(',')}`, () => {
        const set = keys.map((k) => `${quote(k)} = ?`).join(', ');
        const where = conditional ? `"id" = ? and "status" = any(?)` : `"id" = ?`;
        return `update ${RUNS_T} set ${set} where ${where}`;
      }),
    suspendReleasing: (keys) =>
      shapedSql(`suspend-releasing:${keys.join(',')}`, () => {
        const set = keys.map((k) => `${quote(k)} = ?`).join(', ');
        // SET reads the row's previous values: the lease goes only when it is the owner's and no wake
        // asked for another turn, as `releaseUnlessWake` decides. RETURNING reads the new row, whose
        // lease is still the owner's only when that wake kept it.
        const mine = `"locked_by" = ? and "wake_requested_at" is null`;
        return (
          `update ${RUNS_T} set ${set}, ` +
          `"locked_by" = case when ${mine} then null else "locked_by" end, ` +
          `"locked_until" = case when ${mine} then null else "locked_until" end ` +
          `where "id" = ? and "status" = any(?) ` +
          `returning ("locked_by" is distinct from ?) as "released", ` +
          `array(select "seq" from ${CHECKPOINTS_T} where "run_id" = ? and "seq" = any(?) ` +
          `and "status" in ('completed', 'failed') order by "seq") as "settled"`
        );
      }),
    settleRun: (keys, conditional, unmarked, releasing = false) =>
      shapedSql(`settle-run:${conditional}:${unmarked}:${releasing}:${keys.join(',')}`, () => {
        // With `releasing`, the owner's lease goes in the same write (two more bindings, the owner
        // twice, after the `keys` values); another owner's lease is left as it is.
        // `locked_until` first: MySQL's SET sees the values assigned before it in the same UPDATE.
        const lease = releasing
          ? `, "locked_until" = case when "locked_by" = ? then null else "locked_until" end` +
            `, "locked_by" = case when "locked_by" = ? then null else "locked_by" end`
          : '';
        const set = keys.map((k) => `${quote(k)} = ?`).join(', ') + lease;
        const status = conditional ? ` and "status" = any(?)` : '';
        // The markers are literals (no LIKE metacharacter, no quote): JSON writes each as `"<tag>"`.
        const marks = SINGLETON_RESERVED_TAGS.map(
          (tag) => `"tags" not like '%${JSON.stringify(tag)}%'`,
        ).join(' and ');
        const tags = unmarked ? ` and ("tags" is null or (${marks}))` : '';
        return `update ${RUNS_T} set ${set} where "id" = ?${status}${tags}`;
      }),
  };
  hotStatementsBySchema.set(cacheKey, statements);
  return statements;
}

/**
 * {@link LucidStateStore.settleResultsIfPending} on Postgres: one `UPDATE … FROM (VALUES …) …
 * RETURNING` for the whole batch (entries already deduplicated by row). The run's status is checked
 * in the same statement, and read back with its `wake_at`. What a result does not carry keeps its
 * stored value: `output` unless it completed, `events` and `started_at` unless present. The row's
 * `wake_at` (the pending step's lost-dispatch lease) is cleared.
 */
async function settleResultsReturningPg(
  client: Client,
  hot: LucidPgHotPath | undefined,
  schema: string | undefined,
  results: StepResultSettlement[],
  /** Take the lease of each result's run too (on the hot path). */
  lease?: ScopedLease,
): Promise<Map<string, SettledStepResult>> {
  const values: string[] = [];
  const bindings: unknown[] = [];
  for (const r of results) {
    const row = settlementToRow({
      ...r,
      startedAt: r.startedAt ?? new Date(0),
    });
    values.push(
      '(?::text, ?::int, ?::text, ?::text, ?::text, ?::boolean, ?::text, ?::bigint, ?::bigint)',
    );
    bindings.push(
      r.runId,
      r.seq,
      r.status,
      r.status === 'completed' ? row.output : null,
      row.error,
      r.events !== undefined,
      row.events,
      r.startedAt ? row.started_at : null,
      row.finished_at,
    );
  }
  const cols = CHECKPOINT_COLUMNS_BUT_INPUT.map((c) => `c.${c}`).join(', ');
  const statuses = SETTLEABLE_RUN_STATUSES.map(() => '?').join(', ');
  bindings.push(...SETTLEABLE_RUN_STATUSES);
  const sql = `update ${quotedTable(schema, DURABLE_TABLES.checkpoints)} as c set
      status = v.status,
      output = case when v.status = 'completed' then v.output else c.output end,
      error = v.error,
      events = case when v.has_events then v.events else c.events end,
      started_at = coalesce(v.started_at, c.started_at),
      finished_at = v.finished_at,
      wake_at = null
    from (values ${values.join(', ')})
      as v(run_id, seq, status, output, error, has_events, events, started_at, finished_at),
      ${quotedTable(schema, DURABLE_TABLES.runs)} as r
    where c.run_id = v.run_id and c.seq = v.seq and c.status = 'pending'
      and r.id = c.run_id and r.status in (${statuses})
    returning ${cols}, r.status as run_status, r.wake_at as run_wake_at`;
  let text = sql;
  if (lease) {
    // The lease depends on the settle's row, so a result that settled nothing leases nothing.
    text = `with s as (${sql}), l as (
      update ${quotedTable(schema, DURABLE_TABLES.runs)} as r set "locked_by" = ?, "locked_until" = ?
      where r."id" in (select s.run_id from s) and r."status" = 'suspended'
        and (r."locked_until" is null or r."locked_until" <= ?)${lease.namespaces !== undefined ? ` and coalesce(r."namespace", 'default') = any(?::text[])` : ''}
      returning ${RUN_ALL_COLUMNS.map((c) => `r.${quote(c)}`).join(', ')})
    select s.*, (select row_to_json(l) from l where l."id" = s.run_id) as leased from s`;
    bindings.push(
      lease.owner,
      lease.leaseUntilMs,
      lease.nowMs,
      ...(lease.namespaces !== undefined ? [lease.namespaces] : []),
    );
  }
  const { rows } = (
    hot ? { rows: await hot.rows(text, bindings) } : await client.rawQuery(text, bindings as never)
  ) as { rows: SettledResultRow[] };
  const out = new Map<string, SettledStepResult>();
  for (const row of rows) {
    const settled = settledFromRow(row);
    out.set(checkpointKey(settled.checkpoint.runId, settled.checkpoint.seq), settled);
  }
  return out;
}

/**
 * {@link LucidStateStore.settleResultsIfPending} on SQLite: what {@link settleResultsReturningPg}
 * does, as one `UPDATE … RETURNING` per result (SQLite has no `UPDATE … FROM (VALUES …)` of a batch
 * with the joined run in its RETURNING): the run's status is checked in the statement and read back,
 * with its `wake_at`, by subqueries. A single writer: nothing commits between the check and the read.
 */
async function settleResultsReturningSqlite(
  client: Client,
  schema: string | undefined,
  results: StepResultSettlement[],
): Promise<Map<string, SettledStepResult>> {
  const out = new Map<string, SettledStepResult>();
  for (const r of results) {
    const { sql, values } = settleResultSqlite(schema, r);
    const [written] = rawRows(
      await client.rawQuery(sql, values as never[]),
    ) as unknown as SettledResultRow[];
    if (written) out.set(checkpointKey(r.runId, r.seq), settledFromRow(written));
  }
  return out;
}

/** A settled row read back with its run's status and wake (and the run, when it was leased). */
type SettledResultRow = CheckpointRow & {
  run_status: string;
  run_wake_at: string | number | null;
  leased?: RunRow | string | null;
};

function settledFromRow(row: SettledResultRow): SettledStepResult {
  const leased = typeof row.leased === 'string' ? (JSON.parse(row.leased) as RunRow) : row.leased;
  return {
    checkpoint: rowToCheckpoint(row),
    run: {
      status: row.run_status as RunStatus,
      wakeAt: row.run_wake_at == null ? undefined : Number(row.run_wake_at),
    },
    ...(leased ? { leased: rowToRun(leased) } : {}),
  };
}

/** A step result to settle, and the lease to take on its run with it. */
interface LeasedSettle {
  result: StepResultSettlement;
  lease: ScopedLease;
}

/** A lease only taken on a run of one of `namespaces` (any, when absent). */
type ScopedLease = SettleLease & { namespaces?: readonly string[] | undefined };

/** The run columns a suspend writes. */
const PARK_COLUMNS = ['status', 'wake_at', 'updated_at'] as const;

/** A turn's suspend, with the row of the one step it dispatches. */
interface ParkedTurn {
  runId: string;
  owner: string;
  expectedStatuses: RunStatus[];
  row: Record<string, unknown>;
  waitSeqs: number[];
  step: Record<string, unknown> & { seq: number };
}

/**
 * The suspends of `batch` (one per run) in one Postgres statement: what {@link LucidStateStore.settleTurn}
 * does for each, then the insert of each step whose run's suspend applied. Arrays carry the batch, so
 * the text is the same for any size.
 */
function parkTurnsSql(
  schema: string | undefined,
  batch: ParkedTurn[],
): { sql: string; values: unknown[] } {
  const runs = quotedTable(schema, DURABLE_TABLES.runs);
  const checkpoints = quotedTable(schema, DURABLE_TABLES.checkpoints);
  // Every step names the same columns but `transport`, which only a pinned one has.
  const columns = Object.keys(batch.reduce((a, b) => ({ ...a, ...b.step }), {}));
  const types = (c: string) =>
    CHECKPOINT_INT_COLUMNS.has(c) ? 'int' : c.endsWith('_at') ? 'bigint' : 'text';
  const sql = `with v as (
    select * from unnest(?::text[], ?::text[], ?::bigint[], ?::bigint[], ?::text[]${columns.map((c) => `, ?::${types(c)}[]`).join('')})
      as v("v_id", "v_status", "v_wake", "v_updated", "v_waits"${columns.map((c) => `, ${quote(c)}`).join('')})
  ), t as (
    update ${runs} as r set "status" = v."v_status", "wake_at" = v."v_wake", "updated_at" = v."v_updated",
      "locked_by" = case when r."locked_by" = ? and r."wake_requested_at" is null then null else r."locked_by" end,
      "locked_until" = case when r."locked_by" = ? and r."wake_requested_at" is null then null else r."locked_until" end
    from v where r."id" = v."v_id" and r."status" = any(?)
    returning r."id", (r."locked_by" is null or r."locked_by" <> ?) as "released", (r."wake_requested_at" is not null) as "woken",
      (select coalesce(array_agg(c."seq"), '{}') from ${checkpoints} as c where c."run_id" = r."id" and c."seq" = any(string_to_array(v."v_waits", ',')::int[]) and c."status" in ('completed', 'failed')) as "settled"
  ), i as (
    insert into ${checkpoints} (${columns.map(quote).join(', ')})
    select ${columns.map((c) => `v.${quote(c)}`).join(', ')} from v join t on t."id" = v."v_id"
    on conflict ("run_id", "seq") do nothing returning "run_id"
  ) select t.*, exists(select 1 from i where i."run_id" = t."id") as "inserted" from t`;
  const { owner, expectedStatuses } = batch[0] as ParkedTurn;
  return {
    sql,
    values: [
      batch.map((p) => p.runId),
      batch.map((p) => p.row.status),
      batch.map((p) => p.row.wake_at ?? null),
      batch.map((p) => p.row.updated_at),
      batch.map((p) => p.waitSeqs.join(',')),
      ...columns.map((c) => batch.map((p) => p.step[c] ?? null)),
      owner,
      owner,
      expectedStatuses,
      owner,
    ],
  };
}

/** The checkpoint columns that are `integer` (the others are text or epoch ms). */
const CHECKPOINT_INT_COLUMNS = new Set(['seq', 'attempts']);

/** `INSERT` of a checkpoint with the columns `keys`, writing nothing when its position is taken. */
function insertAbsentSqlite(schema: string | undefined, keys: string[]): string {
  return `insert into ${quotedTable(schema, DURABLE_TABLES.checkpoints)} (${keys.map(quote).join(', ')}) values (${keys.map(() => '?').join(', ')}) on conflict ("run_id", "seq") do nothing`;
}

/** The same on MySQL, where `insertId` 1 says the position was taken (see {@link insertIfAbsent}). */
function insertAbsentMysql(schema: string | undefined, keys: string[]): string {
  return `insert into ${mysqlTable(schema, DURABLE_TABLES.checkpoints)} (${keys.map((k) => `\`${k}\``).join(', ')}) values (${keys.map(() => '?').join(', ')}) on duplicate key update \`run_id\` = if(last_insert_id(1), \`run_id\`, \`run_id\`)`;
}

/** {@link settleResultsReturningSqlite}'s statement for one result, and its values. */
function settleResultSqlite(
  schema: string | undefined,
  r: StepResultSettlement,
): { sql: string; values: unknown[] } {
  const checkpoints = quotedTable(schema, DURABLE_TABLES.checkpoints);
  const runs = quotedTable(schema, DURABLE_TABLES.runs);
  const row = settlementToRow({ ...r, startedAt: r.startedAt ?? new Date(0) });
  return {
    sql: `update ${checkpoints} set
      status = ?,
      output = case when ? = 'completed' then ? else output end,
      error = ?,
      events = case when ? then ? else events end,
      started_at = coalesce(?, started_at),
      finished_at = ?,
      wake_at = null
    where run_id = ? and seq = ? and status = 'pending'
      and exists (select 1 from ${runs} where id = ? and status in (${SETTLEABLE_RUN_STATUSES.map(() => '?').join(', ')}))
    returning ${CHECKPOINT_COLUMNS_BUT_INPUT.map(quote).join(', ')}, (select status from ${runs} where id = ?) as run_status,
      (select wake_at from ${runs} where id = ?) as run_wake_at`,
    values: [
      r.status,
      r.status,
      r.status === 'completed' ? row.output : null,
      row.error,
      r.events !== undefined ? 1 : 0,
      row.events,
      r.startedAt ? row.started_at : null,
      row.finished_at,
      r.runId,
      r.seq,
      r.runId,
      ...SETTLEABLE_RUN_STATUSES,
      r.runId,
      r.runId,
    ],
  };
}

/** A MySQL backquoted, schema-qualified table name: `` `schema`.`table` ``, or `` `table` ``. */
function mysqlTable(schema: string | undefined, table: string): string {
  const q = (name: string) => `\`${name.replace(/`/g, '``')}\``;
  return schema ? `${q(schema)}.${q(table)}` : q(table);
}

/** Every runs column of the current schema. */
const RUN_ALL_COLUMNS = [...RUN_BASE_COLUMNS, ...RUN_OPTIONAL_COLUMNS];

/**
 * Insert `row` into `table` unless a row with the same `key` exists, as a statement that never
 * fails on the conflict, and say whether it wrote. A failing statement would abort a surrounding
 * Postgres transaction, so the conflict is never detected by catching a duplicate-key error.
 *
 * - Postgres and SQLite: `INSERT … ON CONFLICT (key) DO NOTHING RETURNING key`, a row back when it wrote.
 * - MySQL: `INSERT … ON DUPLICATE KEY UPDATE key = IF(LAST_INSERT_ID(1), key, key)`, which leaves an
 *   existing row as it is and reports `insertId` 1 for it, 0 for a row it wrote (`table` has no
 *   AUTO_INCREMENT). The affected-row count cannot tell them apart (mysql2 counts found rows), and
 *   `INSERT IGNORE` would turn a value the column cannot hold into a silent truncation.
 */
async function insertIfAbsent(
  client: Client,
  table: string,
  row: object,
  key: string[],
): Promise<boolean> {
  if (client.dialect.name === 'mysql') {
    const first = key[0] as string;
    const knex = client.getWriteClient();
    const { sql, bindings } = client
      .insertQuery()
      .table(table)
      .knexQuery.insert(row)
      .onConflict(key)
      .merge({ [first]: knex.raw('if(last_insert_id(1), ??, ??)', [first, first]) })
      .toSQL()
      .toNative();
    const result = (await client.rawQuery(sql, bindings as never[])) as unknown;
    const header = (Array.isArray(result) ? result[0] : result) as { insertId?: number };
    return Number(header?.insertId ?? 0) === 0;
  }
  const insert = client.insertQuery().table(table).knexQuery.insert(row).onConflict(key);
  const inserted = (await insert.ignore().returning(key[0] as string)) as unknown[];
  return inserted.length > 0;
}

function checkpointKey(runId: string, seq: number): string {
  return `${runId}\u0000${seq}`;
}

/**
 * Inside `trx`, the rows among `entries` still `pending`, keyed by {@link checkpointKey}, with
 * `columns` read. Locked on Postgres and MySQL, so a concurrent settle waits; SQLite has no row locks,
 * so the database write lock is taken FIRST with a no-op write, and no other connection or process
 * settles a row between the read and the caller's writes.
 */
async function lockPendingCheckpoints(
  trx: Client,
  checkpointsTable: string,
  entries: Array<{ runId: string; seq: number }>,
  columns: string[],
): Promise<Map<string, Record<string, unknown>>> {
  const first = entries[0];
  if (first && !locksRows(trx)) {
    await trx
      .from(checkpointsTable)
      .where('run_id', first.runId)
      .andWhere('seq', first.seq)
      .andWhere('status', 'pending')
      .update({ status: 'pending' });
  }
  const byRun = new Map<string, Set<number>>();
  for (const { runId, seq } of entries) {
    const seqs = byRun.get(runId) ?? new Set<number>();
    seqs.add(seq);
    byRun.set(runId, seqs);
  }
  const pending = new Map<string, Record<string, unknown>>();
  for (const [runId, seqSet] of byRun) {
    const seqs = [...seqSet];
    for (let at = 0; at < seqs.length; at += CHECKPOINT_BATCH) {
      const q = trx
        .from(checkpointsTable)
        .where('run_id', runId)
        .whereIn('seq', seqs.slice(at, at + CHECKPOINT_BATCH))
        .andWhere('status', 'pending')
        .select(...columns);
      if (locksRows(trx)) q.forUpdate();
      for (const row of (await q) as Array<Record<string, unknown>>) {
        pending.set(checkpointKey(runId, Number(row.seq)), row);
      }
    }
  }
  return pending;
}

/** Whether this connection's dialect supports `SELECT … FOR UPDATE` row locks. */
function locksRows(client: Client): boolean {
  const name = client.dialect.name;
  return name === 'postgres' || name === 'mysql';
}

/** Knex `.update()` / `.delete()` return the affected row count as a number across dialects. */
/**
 * Run the UPDATE `query` (built, not yet run) as `UPDATE … RETURNING *` on SQLite, whose Lucid
 * builder resolves an update to its row count, and resolve the rows it wrote.
 */
async function updateReturning(
  client: Client,
  query: { toSQL(): { toNative(): { sql: string; bindings: unknown } } },
): Promise<Array<Record<string, unknown>>> {
  const { sql, bindings } = query.toSQL().toNative();
  return rawRows(await client.rawQuery(`${sql} returning *`, bindings as never[]));
}

/** What a one-statement terminal settle read back besides applying (see `settleTerminallyHot`). */
interface TerminalWrite {
  woken?: boolean;
  waiters?: { token: boolean; prefix: boolean };
}

/** A boolean column as any driver returns it. */
function truthy(value: unknown): boolean {
  return value === true || value === 1 || value === '1' || value === 't';
}

/** The rows of a raw query's result, whatever the driver's shape (`pg`, `mysql2`, SQLite). */
function rawRows(result: unknown): Array<Record<string, unknown>> {
  if (Array.isArray(result)) {
    // mysql2: `[rows, fields]`; SQLite: the rows.
    const [first] = result;
    if (Array.isArray(first)) return first as Array<Record<string, unknown>>;
    return result as Array<Record<string, unknown>>;
  }
  const rows = (result as { rows?: unknown } | null)?.rows;
  return Array.isArray(rows) ? (rows as Array<Record<string, unknown>>) : [];
}

/** The affected rows of a raw `mysql2` write (`[ResultSetHeader, …]`). */
function mysqlAffected(result: unknown): number {
  const header = (Array.isArray(result) ? result[0] : result) as { affectedRows?: number } | null;
  return Number(header?.affectedRows ?? 0);
}

/** A comma-separated seq list (`group_concat`) as numbers; none for `null`. */
function parseSeqList(value: unknown): number[] {
  if (value == null) return [];
  if (Array.isArray(value)) return value.map(Number);
  const text = String(value);
  if (text === '' || text === '{}') return [];
  return text
    .replace(/[{}]/g, '')
    .split(',')
    .map((v) => Number(v.trim()));
}

function rowsAffected(result: unknown): number {
  if (typeof result === 'number') return result;
  if (Array.isArray(result)) return result.length;
  return 0;
}

/** A `durable_schedules` row as the driver hands it back. */
interface ScheduleRow {
  id: string;
  namespace: string;
  workflow: string;
  paused: boolean | number | string;
  next_fire_at: number | string | null;
  tags: string | null;
  spec: string;
  state: string;
  tenant_id?: string | null;
  tenant_kind?: string | null;
  created_at: number | string;
  updated_at: number | string;
}

function scheduleToRow(r: ScheduleRecord): Record<string, unknown> {
  return {
    id: r.id,
    namespace: normalizeNamespace(r.namespace),
    workflow: r.workflow,
    paused: r.paused,
    next_fire_at: r.nextFireAt,
    tags: r.tags?.length ? JSON.stringify(r.tags) : null,
    spec: JSON.stringify(r.spec),
    state: JSON.stringify(r.state),
    // Only when set: a schedule with no tenant saves on a schema without the columns.
    ...(r.tenantId !== undefined
      ? { tenant_id: r.tenantId, tenant_kind: r.tenantKind ?? null }
      : {}),
    created_at: r.createdAt.getTime(),
    updated_at: r.updatedAt.getTime(),
  };
}

function rowToSchedule(row: ScheduleRow): ScheduleRecord {
  const tags = row.tags
    ? parseJsonColumn<string[]>(row.tags, `${DURABLE_TABLES.schedules}.tags`, row.id)
    : undefined;
  return {
    id: row.id,
    namespace: normalizeNamespace(row.namespace),
    workflow: row.workflow,
    // SQLite/MySQL hand a boolean column back as 0/1 (some drivers as a string).
    paused: row.paused === true || row.paused === 1 || row.paused === '1' || row.paused === 'true',
    nextFireAt: row.next_fire_at == null ? null : Number(row.next_fire_at),
    ...(tags?.length ? { tags } : {}),
    ...(row.tenant_id != null ? { tenantId: row.tenant_id } : {}),
    ...(row.tenant_kind != null ? { tenantKind: row.tenant_kind } : {}),
    spec:
      parseJsonColumn<Record<string, unknown>>(
        row.spec,
        `${DURABLE_TABLES.schedules}.spec`,
        row.id,
      ) ?? {},
    state:
      parseJsonColumn<Record<string, unknown>>(
        row.state,
        `${DURABLE_TABLES.schedules}.state`,
        row.id,
      ) ?? {},
    createdAt: new Date(Number(row.created_at)),
    updatedAt: new Date(Number(row.updated_at)),
  };
}
