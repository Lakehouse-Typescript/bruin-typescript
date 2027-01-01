import { dirname, resolve } from 'node:path'
import { compileChecks } from './checks.js'
import { body, identifier, literal, relation, sqlScript } from './sql.js'
import type { Asset, Column, RunWindow } from './types.js'

const incremental = new Set([
  'append',
  'truncate+insert',
  'delete+insert',
  'merge',
  'time_interval',
  'scd2_by_time',
  'scd2_by_column',
])
const stage = '"__bruin_stage"'

export function isIncremental(asset: Asset): boolean {
  return incremental.has(asset.materialization?.strategy ?? '')
}

export function wantsRefresh(asset: Asset, window: RunWindow): boolean {
  return !asset.full_refresh_restricted && (window.fullRefresh || asset.parameters.full_refresh === true)
}

export function columnType(column: Column): string {
  const name = column.type?.trim()
  if (!name) throw new Error(`Column ${column.name} requires a type`)
  const { precision, scale, length } = column
  for (const [field, value] of Object.entries({ precision, scale, length })) {
    if (value !== undefined && (!Number.isSafeInteger(value) || value < (field === 'scale' ? 0 : 1))) {
      throw new Error(`Invalid ${field} on column ${column.name}`)
    }
  }
  if (scale !== undefined && (precision === undefined || scale > precision)) {
    throw new Error(`Column ${column.name} requires precision at least as large as scale`)
  }
  if (name.includes('(')) return name
  if (precision !== undefined) return `${name}(${precision}${scale === undefined ? '' : ', ' + scale})`
  return length === undefined ? name : `${name}(${length})`
}

function validateTable(asset: Asset): void {
  const mat = asset.materialization!
  const { strategy = 'create+replace', incremental_key: key, time_granularity: unit } = mat
  if (!incremental.has(strategy) && strategy !== 'create+replace' && strategy !== 'ddl') {
    throw new Error(`Unsupported DuckDB table strategy: ${strategy}`)
  }
  if (['delete+insert', 'time_interval', 'scd2_by_time'].includes(strategy) && !key?.trim()) {
    throw new Error(`${strategy} requires incremental_key`)
  }
  if (strategy === 'time_interval' && unit !== 'date' && unit !== 'timestamp') {
    throw new Error('time_interval requires time_granularity: date or timestamp')
  }
  if (strategy === 'merge' && key) throw new Error('merge uses primary_key instead of incremental_key')
  if (
    mat.incremental_predicate !== undefined &&
    (!['delete+insert', 'merge'].includes(strategy) || typeof mat.incremental_predicate !== 'string')
  ) {
    throw new Error('incremental_predicate requires a SQL string and a delete+insert or merge strategy')
  }
  if (strategy === 'ddl') {
    if (!asset.columns.length) throw new Error('ddl requires columns')
    for (const column of asset.columns) columnType(column)
  }
  if (strategy === 'merge' || strategy.startsWith('scd2_')) {
    if (!asset.columns.some((column) => column.primary_key))
      throw new Error(`${strategy} requires a primary_key column`)
  }
  if (strategy.startsWith('scd2_')) {
    const reserved = asset.columns.find((column) =>
      /^_(?:valid_from|valid_until|is_current)$/i.test(column.name),
    )
    if (reserved) throw new Error(`${reserved.name} is reserved for SCD2 history`)
    const timestamp = asset.columns.find((column) => column.name === key)
    if (key && !/^(?:date$|timestamp)/i.test(timestamp?.type ?? '')) {
      throw new Error('SCD2 incremental_key requires a declared DATE or TIMESTAMP column')
    }
  }
}

export function validateSQLAsset(asset: Asset): void {
  const mat = asset.materialization
  if (asset.type === 'duckdb.seed') {
    if (typeof asset.parameters.path !== 'string' || !asset.parameters.path.trim()) {
      throw new Error('duckdb.seed requires parameters.path')
    }
    if (mat && (mat.type !== 'table' || (mat.strategy && mat.strategy !== 'create+replace'))) {
      throw new Error('duckdb.seed supports table create+replace')
    }
  } else if (asset.type === 'duckdb.sql' && mat?.strategy !== 'ddl' && !asset.sql?.trim()) {
    throw new Error('duckdb.sql requires SQL')
  }
  if (mat?.type === 'table') validateTable(asset)
  else if (mat) {
    if (mat.type !== 'view') throw new Error(`Unsupported DuckDB materialization: ${mat.type}`)
    if (mat.strategy) throw new Error('DuckDB views do not take a materialization strategy')
  }
  const seen = new Set<string>()
  for (const col of asset.columns) {
    identifier(col.name)
    const key = col.name.toLowerCase()
    if (seen.has(key)) throw new Error(`Duplicate column: ${col.name}`)
    seen.add(key)
    if (col.merge_sql && col.update_on_merge) throw new Error(`Set only one merge option on ${col.name}`)
    if (col.primary_key && (col.merge_sql || col.update_on_merge))
      throw new Error(`Cannot update primary key ${col.name} on merge`)
  }
  compileChecks(asset)
}

function ddl(asset: Asset, table: string): string {
  const defs = asset.columns.map((column) => {
    const nullable = column.nullable === false ? ' NOT NULL' : ''
    const fallback = column.default === undefined ? '' : ` DEFAULT ${column.default}`
    return `${identifier(column.name)} ${columnType(column)}${nullable}${fallback}`
  })
  const keys = asset.columns.filter((c) => c.primary_key).map((c) => identifier(c.name))
  if (keys.length) defs.push(`PRIMARY KEY (${keys.join(', ')})`)
  for (const { name, foreign_key: fk } of asset.columns) {
    if (fk)
      defs.push(
        `FOREIGN KEY (${identifier(name)}) REFERENCES ${relation(fk.table)} (${identifier(fk.column)})`,
      )
  }
  return `CREATE TABLE IF NOT EXISTS ${table} (\n  ${defs.join(',\n  ')}\n)`
}

function seed(asset: Asset, table: string, root: string): string {
  const path = asset.parameters.path as string
  const file = /^https?:\/\//i.test(path) ? path : resolve(asset.file ? dirname(asset.file) : root, path)
  const types = asset.columns
    .filter((column) => column.type)
    .map((column) => `${literal(column.name)}: ${literal(columnType(column))}`)
  const options = types.length ? `, types = {${types.join(', ')}}` : ''
  return `CREATE OR REPLACE TABLE ${table} AS SELECT * FROM read_csv_auto(${literal(file)}, header = true${options})`
}

function match(columns: Column[]): string {
  return columns
    .filter((c) => c.primary_key)
    .map((c) => {
      const key = identifier(c.name)
      return `target.${key} IS NOT DISTINCT FROM source.${key}`
    })
    .join(' AND ')
}

function merge(asset: Asset, table: string, query: string, predicate: string): string {
  const names = asset.columns.map((column) => identifier(column.name))
  const updates = asset.columns
    .filter((c) => !c.primary_key && (c.merge_sql || c.update_on_merge))
    .map((c) => {
      const key = identifier(c.name)
      return `${key} = ${c.merge_sql || 'source.' + key}`
    })
  const update = updates.length ? `WHEN MATCHED THEN UPDATE SET ${updates.join(', ')}\n` : ''
  return `MERGE INTO ${table} AS target
USING (\n${query}\n) AS source
ON ${match(asset.columns)}${predicate}
${update}WHEN NOT MATCHED THEN INSERT (${names.join(', ')}) VALUES (${names.map((name) => 'source.' + name).join(', ')})`
}

function history(asset: Asset, table: string, query: string, refresh: boolean): string[] {
  const { strategy, incremental_key: key } = asset.materialization!
  const stamp = asset.columns.find((c) => c.name === key)
  let validFrom = 'CURRENT_TIMESTAMP'
  if (stamp) {
    const value = 'source.' + identifier(stamp.name)
    validFrom = /timestamptz|with time zone/i.test(stamp.type!)
      ? `CAST(${value} AS TIMESTAMPTZ)`
      : `CAST(${value} AS TIMESTAMP) AT TIME ZONE 'UTC'`
  }
  const names = asset.columns.map((c) => 'source.' + identifier(c.name))
  const projection = `${names.join(', ')}, ${validFrom} AS _valid_from, TIMESTAMPTZ '9999-12-31 23:59:59+00' AS _valid_until, TRUE AS _is_current`
  const keys = asset.columns
    .filter((c) => c.primary_key)
    .map((c) => identifier(c.name))
    .join(', ')
  const statements = [
    `CREATE TEMP TABLE ${stage} AS\n${query}`,
    `SELECT error('SCD2 requires one row per primary key') FROM ${stage} GROUP BY ${keys} HAVING count(*) > 1 LIMIT 1`,
  ]
  if (stamp)
    statements.push(
      `SELECT error('SCD2 incremental_key must be non-null') FROM ${stage} WHERE ${identifier(stamp.name)} IS NULL LIMIT 1`,
    )
  if (refresh)
    return [...statements, `CREATE OR REPLACE TABLE ${table} AS SELECT ${projection} FROM ${stage} AS source`]
  const join = match(asset.columns)
  const changed =
    strategy === 'scd2_by_time'
      ? `${validFrom} > target._valid_from`
      : asset.columns
          .filter((c) => !c.primary_key)
          .map((c) => {
            const col = identifier(c.name)
            return `source.${col} IS DISTINCT FROM target.${col}`
          })
          .join(' OR ') || 'FALSE'
  return [
    ...statements,
    `UPDATE ${table} AS target SET _valid_until = ${validFrom}, _is_current = FALSE FROM ${stage} AS source
WHERE target._is_current AND ${join} AND (${changed})`,
    `UPDATE ${table} AS target SET _valid_until = CURRENT_TIMESTAMP, _is_current = FALSE
WHERE target._is_current AND NOT EXISTS (SELECT 1 FROM ${stage} AS source WHERE ${join})`,
    `INSERT INTO ${table} BY NAME SELECT ${projection} FROM ${stage} AS source
WHERE NOT EXISTS (SELECT 1 FROM ${table} AS target WHERE target._is_current AND ${join})`,
  ]
}

export function materializationStatements(
  asset: Asset,
  window: RunWindow,
  refresh: boolean,
  root: string,
): string[] {
  const table = relation(asset.name)
  if (asset.type === 'duckdb.seed') return [seed(asset, table, root)]
  const mat = asset.materialization
  const query = body(asset.sql ?? '')
  if (!mat) return [query]
  if (mat.type === 'view') return [`CREATE OR REPLACE VIEW ${table} AS\n${query}`]
  const strategy = mat.strategy ?? 'create+replace'
  if (strategy === 'ddl') return [ddl(asset, table)]
  if (strategy.startsWith('scd2_')) return history(asset, table, query, refresh)
  if (refresh || strategy === 'create+replace') return [`CREATE OR REPLACE TABLE ${table} AS\n${query}`]
  const predicate = mat.incremental_predicate ? ` AND (${mat.incremental_predicate})` : ''
  const insert = `INSERT INTO ${table} BY NAME\n${query}`
  switch (strategy) {
    case 'merge':
      return [merge(asset, table, query, predicate)]
    case 'append':
      return [insert]
    case 'truncate+insert':
      return [`TRUNCATE TABLE ${table}`, insert]
    case 'delete+insert': {
      const key = identifier(mat.incremental_key!)
      return [
        `CREATE TEMP TABLE ${stage} AS\n${query}`,
        `DELETE FROM ${table} AS target WHERE EXISTS (
  SELECT 1 FROM ${stage} AS source WHERE target.${key} IS NOT DISTINCT FROM source.${key}
)${predicate}`,
        `INSERT INTO ${table} BY NAME SELECT * FROM ${stage}`,
      ]
    }
    case 'time_interval': {
      const value = (timestamp: string) =>
        literal(mat.time_granularity === 'date' ? timestamp.slice(0, 10) : timestamp)
      return [
        `DELETE FROM ${table} WHERE ${identifier(mat.incremental_key!)} BETWEEN ${value(window.start)} AND ${value(window.end)}`,
        insert,
      ]
    }
    default:
      throw new Error(`Unsupported DuckDB table strategy: ${strategy}`)
  }
}

/** Render the main task without connecting. The executor detects a missing incremental target at run time. */
export function materializeSQL(asset: Asset, window: RunWindow): string {
  validateSQLAsset(asset)
  return sqlScript([
    ...(asset.hooks?.pre ?? []).map((h) => h.query),
    ...materializationStatements(asset, window, wantsRefresh(asset, window), process.cwd()),
    ...(asset.hooks?.post ?? []).map((h) => h.query),
  ])
}
