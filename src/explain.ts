import { DuckDBInstance, StatementType, type DuckDBConnection } from '@duckdb/node-api'
import { compileChecks } from './checks.js'
import { columnType, isIncremental, wantsRefresh } from './materialization.js'
import { tables } from './parse-sql.js'
import type { PipelinePlan, PlanStep } from './plan.js'
import { renderAsset } from './render.js'
import { body, identifier, relation } from './sql.js'
import type { Asset, Pipeline } from './types.js'

type Field = { name: string; type: string }

// Genuine external inputs are common. Only diagnose typos close to a known relation in this database.
function near(name: string, known: string): boolean {
  if (name === known || Math.abs(name.length - known.length) > 1 || Math.min(name.length, known.length) < 3)
    return false
  let i = 0
  while (name[i] === known[i]) i++
  const a = name.slice(i),
    b = known.slice(i)
  if (a.length !== b.length) return a.slice(1) === b || b.slice(1) === a
  return a.slice(1) === b.slice(1) || (a[0] === b[1] && a[1] === b[0] && a.slice(2) === b.slice(2))
}

async function bind(connection: DuckDBConnection, sql: string): Promise<Field[]> {
  const extracted = await connection.extractStatements(`SELECT * FROM (\n${body(sql)}\n) AS preview`)
  if (extracted.count !== 1) throw new Error('Expected one SELECT')
  const statement = await extracted.prepare(0)
  try {
    if (statement.statementType !== StatementType.SELECT) throw new Error('Expected a SELECT')
    return Array.from({ length: statement.columnCount }, (_, i) => ({
      name: statement.columnName(i),
      type: statement.columnType(i).toString(),
    }))
  } finally {
    statement.destroySync()
  }
}

// Only synthetic, empty relations reach execution. User SQL is bound as a prepared statement and discarded.
async function mock(connection: DuckDBConnection, asset: Asset, fields: Field[]) {
  const schema = asset.name.split('.').slice(0, -1).map(identifier).join('.')
  if (schema) (await connection.run('CREATE SCHEMA IF NOT EXISTS ' + schema)).closeSync()
  if (asset.materialization?.strategy?.startsWith('scd2_')) {
    fields.push(
      { name: '_valid_from', type: 'TIMESTAMPTZ' },
      { name: '_valid_until', type: 'TIMESTAMPTZ' },
      { name: '_is_current', type: 'BOOLEAN' },
    )
  }
  const projections = fields.map(
    ({ name, type }) => (type === '"NULL"' ? 'NULL' : `CAST(NULL AS ${type})`) + ' AS ' + identifier(name),
  )
  const sql = `CREATE VIEW ${relation(asset.name)} AS SELECT ${projections.join(', ')} WHERE FALSE`
  const statements = await connection.extractStatements(sql)
  if (statements.count !== 1) throw new Error('Invalid inferred schema')
  const statement = await statements.prepare(0)
  try {
    const result = await statement.run()
    result.closeSync()
  } finally {
    statement.destroySync()
  }
}

async function inspect(
  connection: DuckDBConnection,
  pipeline: Pipeline,
  plan: PipelinePlan,
  steps: PlanStep[],
  checked: Set<string>,
  warnings: Set<string>,
) {
  const known = new Set(
    plan.steps
      .filter((step) => step.database === steps[0].database)
      .map((step) => step.asset.name.toLowerCase()),
  )
  const available = new Set<string>()

  async function infer(query: string, label: string) {
    const result = await connection.runAndReadAll(
      'SELECT json_serialize_sql($1, skip_null := true, skip_empty := true)',
      [query],
    )
    const serialized = String(result.getRowsJS()[0][0])
    result.closeSync()
    const tree = JSON.parse(serialized)
    if (tree.error || tree.statements.length !== 1) {
      warnings.add(`${label}: local validation covers single SELECT statements`)
      return
    }
    const refs = new Set<string>()
    tables(tree, refs, new Set())
    try {
      return await bind(connection, query)
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      if (
        /^(?:Permission Error: Cannot access|IO Error: .*extension|.*external access.*disabled)/i.test(
          message,
        )
      ) {
        warnings.add(`${label}: external scan requires a live connection`)
        return
      }
      if (/^(?:Catalog|Binder) Error: (?:Table|Catalog|Schema) with name .*does not exist/i.test(message)) {
        const missing = [...refs].filter((name) => !available.has(name))
        for (const name of missing)
          if (!known.has(name)) {
            const suggestion = [...known].find((candidate) => near(name, candidate))
            if (suggestion) throw new Error(`${label}: unknown relation ${name}. Did you mean ${suggestion}?`)
          }
        warnings.add(`${label}: unresolved input ${missing.join(', ') || message.split('\n')[0]}`)
        return
      }
      throw new Error(`${label}: ${message}`, { cause: error })
    }
  }

  for (const { asset, selected, window } of steps) {
    const sql = asset.type === 'duckdb.sql' && asset.materialization?.strategy !== 'ddl'
    const incremental = sql && isIncremental(asset) && !wantsRefresh(asset, window)
    const source = incremental
      ? renderAsset(
          pipeline,
          pipeline.assets.find((a) => a.name === asset.name)!,
          { ...window, fullRefresh: true },
        )
      : asset
    let fields = sql ? await infer(source.sql!, asset.name) : undefined
    if (fields) {
      const names = new Set(fields.map((field) => field.name.toLowerCase()))
      for (const col of asset.columns)
        if (!names.has(col.name.toLowerCase())) {
          throw new Error(`${asset.name}: declared column "${col.name}" is missing from the query`)
        }
    }
    const inferred = !!fields
    if (!fields && asset.columns.length) {
      const columns = asset.columns.map(
        (col) => (col.type ? `CAST(NULL AS ${columnType(col)})` : 'NULL') + ' AS ' + identifier(col.name),
      )
      fields = await bind(connection, 'SELECT ' + columns.join(', '))
    }
    if (asset.name.split('.').length > 2) {
      warnings.add(`${asset.name}: local validation skips attached catalogs`)
      continue
    }
    if (!fields) {
      if (!sql && selected && ['duckdb.seed', 'ingestr'].includes(asset.type))
        warnings.add(`${asset.name}: declare columns to check this input locally`)
      continue
    }
    await mock(connection, asset, fields)
    available.add(asset.name.toLowerCase())
    if (incremental && asset.sql !== source.sql && !(await infer(asset.sql!, asset.name))) continue
    if (selected && (inferred || asset.type === 'duckdb.seed' || asset.materialization?.strategy === 'ddl'))
      checked.add(asset.name)
  }

  // Relationship checks may point at another asset without a scheduling edge.
  for (const { asset, selected } of steps)
    if (selected && (asset.columns.some((column) => column.checks?.length) || asset.custom_checks.length)) {
      for (const check of compileChecks(asset)) {
        const label = `${asset.name} / ${check.name}`
        const fields = await infer(check.query, label)
        if (fields && fields.length !== 1) throw new Error(`${label}: expected a single result column`)
      }
    }
}

/** Bind selected queries and their upstream schemas without opening configured databases or reading files. */
export async function explainPipeline(
  pipeline: Pipeline,
  plan: PipelinePlan,
): Promise<{ checked: string[]; warnings: string[] }> {
  const needed = new Set(
    plan.steps.filter((s) => s.selected && s.asset.enabled !== false).map((s) => s.asset.name),
  )
  for (const step of [...plan.steps].reverse())
    if (needed.has(step.asset.name)) {
      for (const parent of step.depends) needed.add(parent)
    }
  const groups = new Map<string, PlanStep[]>()
  for (const step of plan.steps)
    if (needed.has(step.asset.name)) {
      const group = groups.get(step.database) ?? []
      group.push(step)
      groups.set(step.database, group)
    }
  const checked = new Set<string>(),
    warnings = new Set<string>()
  for (const steps of groups.values()) {
    const db = await DuckDBInstance.create(':memory:', {
      temp_directory: '',
      enable_external_access: 'false',
      autoinstall_known_extensions: 'false',
      threads: '1',
    })
    try {
      const connection = await db.connect()
      try {
        await inspect(connection, pipeline, plan, steps, checked, warnings)
      } finally {
        connection.closeSync()
      }
    } finally {
      db.closeSync()
    }
  }
  return {
    checked: plan.steps.map((s) => s.asset.name).filter((name) => checked.has(name)),
    warnings: [...warnings],
  }
}
