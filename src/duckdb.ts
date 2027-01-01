import { randomUUID } from 'node:crypto'
import { DuckDBInstance, DuckDBTypeId, StatementType, type DuckDBConnection } from '@duckdb/node-api'
import { compileChecks, evaluateChecks } from './checks.js'
import {
  isIncremental,
  materializationStatements,
  validateSQLAsset,
  wantsRefresh,
} from './materialization.js'
import { identifier, literal } from './sql.js'
import type { ExecutionContext, ExecutionResult } from './types.js'

export { materializeSQL, validateSQLAsset } from './materialization.js'

interface Closable {
  closeSync?(): void
  close?(): Promise<void> | void
}

interface Reader extends Closable {
  columnTypeId?(index: number): DuckDBTypeId
  getRows?(): unknown[][]
  getRowsJS(): unknown[][]
  getRowObjectsJS(): object[]
}

export interface DuckDBSession extends Closable {
  run(sql: string): Promise<unknown>
  runAndReadAll(sql: string): Promise<Reader>
  interrupt(): void
  extractStatements?: DuckDBConnection['extractStatements']
}

export interface DuckDBDatabase extends Closable {
  connect(): DuckDBSession | Promise<DuckDBSession>
}

export type DuckDBFactory = (path: string) => Promise<DuckDBDatabase>

async function close(resource: Closable): Promise<void> {
  if (resource.closeSync) resource.closeSync()
  else await resource.close?.()
}

async function run(connection: DuckDBSession, sql: string): Promise<void> {
  const result = await connection.run(sql)
  if (
    result &&
    typeof result === 'object' &&
    'closeSync' in result &&
    typeof result.closeSync === 'function'
  ) {
    result.closeSync()
  }
}

async function read<T>(connection: DuckDBSession, sql: string, rows: (reader: Reader) => T): Promise<T> {
  const result = await connection.runAndReadAll(sql)
  try {
    return rows(result)
  } finally {
    await close(result)
  }
}

async function executeSQL(
  connection: DuckDBSession,
  sql: string,
  signal: AbortSignal,
  single = false,
): Promise<void> {
  signal.throwIfAborted()
  if (!connection.extractStatements) return run(connection, sql)
  const statements = await connection.extractStatements(sql)
  if (single && statements.count !== 1) throw new Error('Materialization requires a single SQL query')
  for (let index = 0; index < statements.count; index++) {
    signal.throwIfAborted()
    const statement = await statements.prepare(index)
    try {
      if (statement.statementType === StatementType.TRANSACTION) {
        throw new Error(
          'Asset SQL and hooks run inside a transaction. Remove explicit transaction statements.',
        )
      }
      signal.throwIfAborted()
      const result = await statement.run()
      result.closeSync()
    } finally {
      statement.destroySync()
    }
  }
}

async function exists(connection: DuckDBSession, name: string): Promise<boolean> {
  const [table, schema, catalog] = name.split('.').reverse()
  const sql = `SELECT 1 FROM information_schema.tables
WHERE lower(table_name) = lower(${literal(table)})
AND lower(table_schema) = lower(${schema ? literal(schema) : 'current_schema()'})
AND lower(table_catalog) = lower(${catalog ? literal(catalog) : 'current_database()'}) LIMIT 1`
  return read(connection, sql, (result) => result.getRowsJS().length > 0)
}

/** A database per path and a fresh session per operation. The caller owns the executor's lifetime. */
export class DuckDBExecutor implements AsyncDisposable {
  private readonly databases = new Map<string, Promise<DuckDBDatabase>>()
  private readonly schemas = new Map<string, Promise<void>>()
  private readonly open: DuckDBFactory
  private memoryGeneration = randomUUID()

  /** Checkpoints can reuse in-memory writes for the lifetime of this open executor. */
  get memoryId(): string {
    return this.memoryGeneration
  }

  constructor(open: DuckDBFactory = (path) => DuckDBInstance.create(path)) {
    this.open = open
  }

  private async connect(path: string): Promise<DuckDBSession> {
    let database = this.databases.get(path)
    if (!database) {
      database = this.open(path)
      this.databases.set(path, database)
      database.catch(() => this.databases.delete(path))
    }
    return (await database).connect()
  }

  // Two independent transactions creating the same schema can conflict even with IF NOT EXISTS.
  private async ensureSchema(connection: DuckDBSession, database: string, name: string): Promise<void> {
    const schema = name.split('.').slice(0, -1).map(identifier).join('.')
    if (!schema) return
    const key = JSON.stringify([database, schema.toLowerCase()])
    const pending = this.schemas.get(key)
    if (pending) return pending
    const creation = run(connection, `CREATE SCHEMA IF NOT EXISTS ${schema}`)
    this.schemas.set(key, creation)
    try {
      await creation
    } finally {
      this.schemas.delete(key)
    }
  }

  async hasRelation(name: string, database = ':memory:'): Promise<boolean> {
    const connection = await this.connect(database)
    try {
      return await exists(connection, name)
    } finally {
      await close(connection)
    }
  }

  async query(sql: string, database = ':memory:', signal?: AbortSignal): Promise<Record<string, unknown>[]> {
    signal?.throwIfAborted()
    const connection = await this.connect(database)
    const interrupt = () => connection.interrupt()
    signal?.addEventListener('abort', interrupt, { once: true })
    try {
      signal?.throwIfAborted()
      const rows = await read(
        connection,
        sql,
        (reader) => reader.getRowObjectsJS() as Record<string, unknown>[],
      )
      signal?.throwIfAborted()
      return rows
    } catch (error) {
      signal?.throwIfAborted()
      throw error
    } finally {
      signal?.removeEventListener('abort', interrupt)
      await close(connection)
    }
  }

  async execute(context: ExecutionContext): Promise<ExecutionResult> {
    const { signal, database, window, only, pipeline } = context
    signal.throwIfAborted()
    let { asset } = context
    validateSQLAsset(asset)
    const connection = await this.connect(database)
    const interrupt = () => connection.interrupt()
    signal.addEventListener('abort', interrupt, { once: true })
    let inTransaction = false
    try {
      const checkRows = async (sql: string) => {
        if (connection.extractStatements && (await connection.extractStatements(sql)).count !== 1) {
          throw new Error('A custom check requires a single query')
        }
        signal.throwIfAborted()
        return read(connection, sql, (reader) =>
          reader.getRows && reader.columnTypeId?.(0) === DuckDBTypeId.DECIMAL
            ? reader.getRows()
            : reader.getRowsJS(),
        )
      }
      signal.throwIfAborted()
      if (only === 'checks') return { checks: await evaluateChecks(compileChecks(asset), checkRows, signal) }
      if (asset.materialization || asset.type === 'duckdb.seed') {
        await this.ensureSchema(connection, database, asset.name)
      }
      await run(connection, 'BEGIN TRANSACTION')
      inTransaction = true
      let refresh = wantsRefresh(asset, window)
      if (!refresh && isIncremental(asset) && !(await exists(connection, asset.name))) {
        refresh = true
        asset = context.render(true)
        validateSQLAsset(asset)
      }
      for (const hook of asset.hooks?.pre ?? []) await executeSQL(connection, hook.query, signal)
      for (const sql of materializationStatements(asset, window, refresh, pipeline.root)) {
        await executeSQL(connection, sql, signal, !!asset.materialization || asset.type === 'duckdb.seed')
      }
      for (const hook of asset.hooks?.post ?? []) await executeSQL(connection, hook.query, signal)
      const definitions = only === 'main' ? [] : compileChecks(asset)
      const checks = await evaluateChecks(
        definitions.filter((c) => c.blocking),
        checkRows,
        signal,
      )
      const rejected = checks.some((result) => result.status === 'failed')
      signal.throwIfAborted()
      // A SQL error can abort an entire DuckDB transaction. Advisory checks must not discard a good write.
      if (!rejected) {
        // Once COMMIT starts, wait for the definitive outcome before handling cancellation.
        signal.removeEventListener('abort', interrupt)
        await run(connection, 'COMMIT')
        inTransaction = false
        signal.addEventListener('abort', interrupt, { once: true })
      }
      for (const check of definitions.filter((c) => !c.blocking)) {
        try {
          checks.push(...(await evaluateChecks([check], checkRows, signal)))
        } catch (error) {
          if (inTransaction || !signal.aborted) throw error
          const { type, name, column, blocking } = check
          checks.push({ type, name, column, blocking, status: 'skipped' })
        }
      }
      if (rejected) {
        await run(connection, 'ROLLBACK')
        inTransaction = false
      }
      return { checks, metrics: { committed: !rejected, fullRefresh: refresh } }
    } catch (error) {
      if (inTransaction) await run(connection, 'ROLLBACK').catch(() => {})
      signal.throwIfAborted()
      throw error
    } finally {
      signal.removeEventListener('abort', interrupt)
      await close(connection)
    }
  }

  async close(): Promise<void> {
    const databases = [...this.databases.values()]
    this.databases.clear()
    this.memoryGeneration = randomUUID()
    await Promise.all(databases.map(async (database) => close(await database)))
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close()
  }
}
