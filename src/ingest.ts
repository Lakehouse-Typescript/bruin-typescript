import { closeSync, openSync, readSync, statSync } from 'node:fs'
import { fileTypes, string } from './project-files.js'
import { identifier, literal, relation } from './sql.js'
import type { Asset, Pipeline } from './types.js'

const options = new Set([
  'source_connection',
  'source_table',
  'source',
  'file_type',
  'destination',
  'destination_connection',
  'destination_table',
  'incremental_strategy',
  'full_refresh',
])

function csvEncoding(path: string, explicit?: string) {
  if (explicit) {
    switch (explicit.toLowerCase().replace(/[-_]/g, '')) {
      case 'utf8':
        return 'utf-8'
      case 'utf16':
      case 'utf16le':
        return 'utf-16'
      case 'latin1':
      case 'iso88591':
        return 'latin-1'
      default:
        throw new Error(`Unsupported CSV encoding: ${explicit}. Use utf-8, utf-16 or latin-1.`)
    }
  }
  if (statSync(path, { throwIfNoEntry: false })?.isFile()) {
    const fd = openSync(path, 'r')
    try {
      const bom = Buffer.alloc(2)
      if (readSync(fd, bom) === 2 && bom[0] === 255 && bom[1] === 254) return 'utf-16'
    } finally {
      closeSync(fd)
    }
  }
  return 'utf-8'
}

function sourceRelation(pipeline: Pipeline, asset: Asset) {
  const { source_connection: name, source_table: table, source, file_type } = asset.parameters
  string(name, 'ingestr parameters.source_connection')
  string(table, 'ingestr parameters.source_table')
  if (/^query:/i.test(table)) throw new Error('Use a SQL asset for custom source queries')
  const file = pipeline.sources && Object.hasOwn(pipeline.sources, name) ? pipeline.sources[name] : undefined
  if (!file) {
    if (
      name !== asset.connection ||
      (!Object.hasOwn(pipeline.databases, name) && name !== 'duckdb-default')
    ) {
      throw new Error(
        `Unknown local ingestr source: ${name}. Configure a local file or use the destination DuckDB connection.`,
      )
    }
    if (file_type || (source && source !== 'duckdb'))
      throw new Error('Source type conflicts with DuckDB connection')
    if (table.toLowerCase() === asset.name.toLowerCase())
      throw new Error('Source and destination tables must differ')
    return relation(table)
  }
  if (!fileTypes.includes(file.type)) throw new Error(`Unsupported local ingestr source type: ${file.type}`)
  const normalize = (type: unknown) => (type === 'ndjson' ? 'jsonl' : type)
  for (const hint of [source, file_type]) {
    if (hint !== undefined && normalize(hint) !== normalize(file.type))
      throw new Error(`Source type conflicts with ${file.type} connection`)
  }
  if (file.encoding && file.type !== 'csv') throw new Error('Only CSV connections accept encoding')
  const path = literal(file.path)
  switch (file.type) {
    case 'csv':
      return `read_csv(${path}, header = true, encoding = ${literal(csvEncoding(file.path, file.encoding))})`
    case 'parquet':
      return `read_parquet(${path})`
    case 'json':
      return `read_json_auto(${path})`
    default:
      return `read_ndjson_auto(${path})`
  }
}

/** Adapt a finite local Ingestr load to the transactional DuckDB executor and its checks. */
export function asDuckDBAsset(pipeline: Pipeline, asset: Asset): Asset {
  const { parameters, materialization } = asset
  if (parameters.destination !== undefined && parameters.destination !== 'duckdb') {
    throw new Error('Local ingestr supports a DuckDB destination')
  }
  if (!parameters.destination && !asset.connection)
    throw new Error('ingestr requires destination or connection')
  if (parameters.destination_table !== undefined && parameters.destination_table !== asset.name) {
    throw new Error('Use the destination table name as the asset name for local ingestr')
  }
  for (const key of Object.keys(parameters)) {
    if (!options.has(key)) throw new Error(`Unsupported local ingestr parameter: ${key}`)
  }
  if (parameters.full_refresh !== undefined && typeof parameters.full_refresh !== 'boolean')
    throw new Error('full_refresh must be a boolean')
  if (materialization && materialization.type !== 'table')
    throw new Error('Local ingestr requires table materialization')
  for (const key of Object.keys(materialization ?? {})) {
    if (key !== 'type' && key !== 'strategy')
      throw new Error(`Unsupported local ingestr materialization option: ${key}`)
  }
  if (materialization?.strategy && parameters.incremental_strategy !== undefined) {
    throw new Error('Choose materialization.strategy or parameters.incremental_strategy')
  }
  const legacy = parameters.incremental_strategy
  const strategy =
    materialization?.strategy ?? (legacy === 'replace' || legacy === undefined ? 'create+replace' : legacy)
  if (
    typeof strategy !== 'string' ||
    !['create+replace', 'append', 'truncate+insert', 'merge'].includes(strategy)
  ) {
    throw new Error(`Unsupported local ingestr strategy: ${strategy}`)
  }
  const from = sourceRelation(pipeline, asset)
  let sql = `SELECT * FROM ${from}`
  let columns = asset.columns
  if (strategy === 'merge') {
    const keys = columns.filter((c) => c.primary_key).map((c) => identifier(c.name))
    if (!keys.length) throw new Error('Local ingestr merge requires a primary_key column')
    columns = columns.map((c) =>
      c.primary_key || c.merge_sql ? c : { ...c, update_on_merge: c.update_on_merge ?? true },
    )
    // An ambiguous batch cannot safely decide which record to keep.
    sql = `SELECT ${columns.map((c) => identifier(c.name)).join(', ')} FROM ${from}
QUALIFY CASE WHEN count(*) OVER (PARTITION BY ${keys.join(', ')}) > 1 THEN error('Duplicate ingestr merge key') ELSE true END`
  }
  return { ...asset, type: 'duckdb.sql', materialization: { type: 'table', strategy }, sql, columns }
}
