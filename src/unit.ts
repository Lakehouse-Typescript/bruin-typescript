import { DuckDBInstance, StatementType, type DuckDBConnection } from '@duckdb/node-api'
import { columnType } from './materialization.js'
import { tables } from './parse-sql.js'
import { renderAsset } from './render.js'
import { body, identifier, literal, relation } from './sql.js'
import type { Asset, Pipeline, Variables } from './types.js'
import { assertRows, type UnitExpectation } from './unit-assertions.js'
import { createRunWindow, type WindowOptions } from './window.js'

export type { UnitExpectation } from './unit-assertions.js'

export interface UnitInput {
  asset: string
  rows: Variables[]
}

export interface Fixture extends UnitInput {
  name: string
}

export interface UnitTest {
  name: string
  description?: string
  engine?: 'duckdb' | 'warehouse'
  inputs?: UnitInput[]
  fixtures?: string[]
  variables?: Variables
  execution_time?: string
  expected: UnitExpectation & { ctes?: Record<string, UnitExpectation> }
}

export interface UnitTestOptions extends WindowOptions {
  assets?: readonly string[]
  name?: string
  signal?: AbortSignal
  engine?: 'duckdb'
}

export interface UnitTestResult {
  name: string
  asset: string
  status: 'succeeded' | 'failed'
  error?: string
  rows?: number
}

interface Node {
  type?: string
  function_name?: string
  column_names?: string[]
  query_location?: number
  alias?: string
  select_list?: Node[]
  cte_map?: { map: { key: string; value: unknown }[] }
}

interface Tree {
  error: boolean
  error_message?: string
  statements: { node: Node }[]
}

async function convert(connection: DuckDBConnection, sql: string, value: string): Promise<string> {
  const result = await connection.runAndReadAll(sql, [value])
  try {
    return String(result.getRowsJS()[0][0])
  } finally {
    result.closeSync()
  }
}

async function parse(connection: DuckDBConnection, query: string): Promise<Tree> {
  const tree = JSON.parse(
    await convert(
      connection,
      'SELECT json_serialize_sql($1, skip_null := true, skip_empty := true, skip_default := true)',
      query,
    ),
  ) as Tree
  if (tree.error || tree.statements.length !== 1) {
    throw new Error(
      'Unit tests require a single read-only SELECT' + (tree.error_message ? ': ' + tree.error_message : ''),
    )
  }
  return tree
}

async function deserialize(connection: DuckDBConnection, tree: Tree): Promise<string> {
  return convert(connection, 'SELECT json_deserialize_sql($1::JSON)', JSON.stringify(tree))
}

// Replace parsed expressions only. Text inside quoted identifiers, strings and comments stays literal.
async function freeze(connection: DuckDBConnection, tree: Tree, query: string, time: string) {
  const types = new Map([
    ['now', 'TIMESTAMPTZ'],
    ['current_timestamp', 'TIMESTAMPTZ'],
    ['current_date', 'DATE'],
    ['current_time', 'TIMETZ'],
    ['localtime', 'TIME'],
    ['localtimestamp', 'TIMESTAMP'],
    ['get_current_timestamp', 'TIMESTAMPTZ'],
    ['today', 'DATE'],
  ])
  const replacements = await parse(
    connection,
    'SELECT ' +
      [...types.values()]
        .map((type) => {
          if (type === 'TIME' || type === 'TIMETZ') {
            return type + ' ' + literal(time.slice(11, -1) + (type === 'TIMETZ' ? '+00' : ''))
          }
          return `CAST(TIMESTAMPTZ ${literal(time)} AS ${type})`
        })
        .join(', '),
  )
  const expressions = new Map(
    [...types.keys()].map((name, i) => [name, replacements.statements[0].node.select_list![i]]),
  )
  const bytes = Buffer.from(query)
  function visit(value: unknown, projected = false) {
    if (!value || typeof value !== 'object') return
    const node = value as Node
    const name =
      node.type === 'FUNCTION'
        ? node.function_name
        : node.type === 'COLUMN_REF' &&
            node.column_names?.length === 1 &&
            /^current_|^localtime/i.test(node.column_names[0])
          ? node.column_names[0]
          : undefined
    const replacement = name && expressions.get(name.toLowerCase())
    if (replacement && bytes[node.query_location ?? -1] !== 34) {
      const alias = node.alias ?? (projected ? name + (node.type === 'FUNCTION' ? '()' : '') : undefined)
      for (const key of Object.keys(node)) delete (node as Variables)[key]
      Object.assign(node, replacement, { alias })
      return
    }
    for (const [key, child] of Object.entries(node)) {
      if (key === 'select_list' && Array.isArray(child)) {
        for (const item of child) visit(item, true)
      } else visit(child)
    }
  }
  visit(tree)
}

function fixtures(pipeline: Pipeline, test: UnitTest): Map<string, UnitInput> {
  if (pipeline.fixtures !== undefined && !Array.isArray(pipeline.fixtures))
    throw new Error('Pipeline fixtures must be an array')
  if (test.fixtures !== undefined && !Array.isArray(test.fixtures))
    throw new Error('Unit test fixtures must be an array')
  if (test.inputs !== undefined && !Array.isArray(test.inputs))
    throw new Error('Unit test inputs must be an array')
  const shared = new Map<string, Fixture>()
  for (const fixture of pipeline.fixtures ?? []) {
    if (typeof fixture?.asset !== 'string' || !fixture.asset.trim() || !Array.isArray(fixture.rows)) {
      throw new Error('Each fixture requires an asset and rows')
    }
    if (!fixture.name || shared.has(fixture.name))
      throw new Error(`Invalid or duplicate fixture: ${fixture.name}`)
    shared.set(fixture.name, fixture)
  }
  const inputs = new Map<string, UnitInput>()
  for (const name of test.fixtures ?? []) {
    const fixture = shared.get(name)
    if (!fixture) throw new Error(`Unknown fixture: ${name}`)
    const key = fixture.asset.toLowerCase()
    if (inputs.has(key)) throw new Error(`Multiple fixtures for ${key}`)
    inputs.set(key, fixture)
  }
  const explicit = new Set<string>()
  for (const input of test.inputs ?? []) {
    if (typeof input?.asset !== 'string' || !input.asset.trim() || !Array.isArray(input.rows)) {
      throw new Error('Each unit test input requires an asset and rows')
    }
    const key = input.asset.toLowerCase()
    if (explicit.has(key)) throw new Error(`Duplicate unit test input: ${key}`)
    explicit.add(key)
    inputs.set(key, input)
  }
  return inputs
}

function cell(value: unknown): string {
  if (value === null || value === undefined) return 'NULL'
  if (typeof value === 'boolean' || (typeof value === 'number' && Number.isFinite(value)))
    return String(value)
  if (typeof value === 'string') return literal(value)
  if (typeof value === 'object') return literal(JSON.stringify(value))
  throw new Error('Fixture values must be JSON values')
}

async function mock(
  connection: DuckDBConnection,
  name: string,
  source: Asset | undefined,
  rows: Variables[],
) {
  if (!Array.isArray(rows)) throw new Error(`Input ${name} requires rows`)
  const columns = new Map(
    source?.columns.map((column) => [column.name.toLowerCase(), column.type && columnType(column)]),
  )
  const keys = new Set<string>()
  const records = rows.map((row) => {
    if (!row || typeof row !== 'object' || Array.isArray(row))
      throw new Error(`Invalid fixture row for ${name}`)
    const fields = new Map<string, unknown>()
    for (const [column, value] of Object.entries(row)) {
      const key = column.toLowerCase()
      keys.add(key)
      fields.set(key, value)
    }
    return fields
  })
  if (!rows.length) for (const name of columns.keys()) keys.add(name)
  if (!keys.size) throw new Error(`Provide fixture rows or declare columns for ${name}`)
  const parts = name.split('.')
  if (parts.length > 1)
    (
      await connection.run('CREATE SCHEMA IF NOT EXISTS ' + parts.slice(0, -1).map(identifier).join('.'))
    ).closeSync()
  const names = [...keys]
  const select = names.map((name) => {
    const type = columns.get(name)
    const value = rows.length ? identifier(name) : 'NULL'
    return (type ? `CAST(${value} AS ${type})` : value) + ' AS ' + identifier(name)
  })
  const values = records.map((record) => '(' + names.map((key) => cell(record.get(key))).join(', ') + ')')
  const from = rows.length
    ? ` FROM (VALUES ${values.join(', ')}) AS fixture(${names.map(identifier).join(', ')})`
    : ' WHERE FALSE'
  const sql = `CREATE TABLE ${relation(name)} AS SELECT ${select.join(', ')}${from}`
  if ((await connection.extractStatements(sql)).count !== 1)
    throw new Error(`Invalid fixture schema for ${name}`)
  const result = await connection.run(sql)
  result.closeSync()
}

async function verify(
  connection: DuckDBConnection,
  query: string,
  name: string,
  expectation: UnitExpectation,
) {
  const statements = await connection.extractStatements(query)
  if (statements.count !== 1) throw new Error('Unit tests require one SELECT')
  const statement = await statements.prepare(0)
  try {
    if (statement.statementType !== StatementType.SELECT) throw new Error('Unit tests require a SELECT')
    // Count-only assertions can validate a large query without converting its records to JS objects.
    if (expectation.rows === undefined) {
      const result = await statement.stream()
      try {
        let count = 0
        for await (const chunk of result) count += chunk.rowCount
        assertRows(name, count, expectation)
        return count
      } finally {
        result.closeSync()
      }
    }
    const result = await statement.runAndReadAll()
    try {
      const rows = result.getRowObjectsJson()
      assertRows(name, rows, expectation)
      return rows.length
    } finally {
      result.closeSync()
    }
  } finally {
    statement.destroySync()
  }
}

async function runCase(
  connection: DuckDBConnection,
  pipeline: Pipeline,
  source: Asset,
  test: UnitTest,
  options: UnitTestOptions,
) {
  if ((options.engine ?? test.engine ?? 'duckdb') !== 'duckdb')
    throw new Error('Use the duckdb engine for local unit tests')
  if (!source.type.endsWith('.sql') || !source.sql) throw new Error('Unit tests require a SQL asset')
  const window = createRunWindow(pipeline, {
    ...options,
    variables: { ...options.variables, ...test.variables },
    executionDate: test.execution_time ?? options.executionDate,
  })
  const asset = renderAsset(pipeline, source, window)
  const raw = body(asset.sql!)
  if ((await connection.extractStatements(raw)).count !== 1)
    throw new Error('Unit tests require a single read-only SELECT')
  // Only the SELECT of a CTAS, view or INSERT is tested. The enclosing write never reaches execution.
  const query = raw.replace(
    /^(?:CREATE\s+(?:OR\s+REPLACE\s+)?(?:TABLE|VIEW)\s+(?:IF\s+NOT\s+EXISTS\s+)?[\w".]+\s+AS|INSERT\s+INTO\s+[\w".]+(?:\s*\([^)]*\))?)\s+(?=(?:WITH|SELECT|FROM|VALUES)\b)/i,
    '',
  )
  const tree = await parse(connection, query)
  const inputs = fixtures(pipeline, test)
  const sources = new Set<string>()
  tables(tree, sources, new Set())
  for (const name of sources) {
    const declared = pipeline.assets.find((asset) => asset.name.toLowerCase() === name)
    const input = inputs.get(name)
    await mock(connection, name, declared, input ? input.rows : [])
  }
  if (test.execution_time) await freeze(connection, tree, query, window.execution)
  if (!test.expected || typeof test.expected !== 'object' || Array.isArray(test.expected)) {
    throw new Error('Unit test requires an expected mapping')
  }
  const { ctes, ...expected } = test.expected
  for (const [name, expectation] of Object.entries(ctes ?? {})) {
    const entries = tree.statements[0].node.cte_map?.map ?? []
    const index = entries.findIndex((entry) => entry.key.toLowerCase() === name.toLowerCase())
    if (index < 0) throw new Error(`Unknown CTE: ${name}`)
    const intermediate = await parse(connection, 'SELECT * FROM ' + identifier(name))
    intermediate.statements[0].node.cte_map = { map: entries.slice(0, index + 1) }
    await verify(connection, await deserialize(connection, intermediate), name, expectation)
  }
  if (expected.rows === undefined && expected.count === undefined && Object.keys(ctes ?? {}).length) return
  return verify(
    connection,
    test.execution_time ? await deserialize(connection, tree) : query,
    'result',
    expected,
  )
}

async function isolated(pipeline: Pipeline, asset: Asset, test: UnitTest, options: UnitTestOptions) {
  const db = await DuckDBInstance.create(':memory:', { enable_external_access: 'false', threads: '1' })
  try {
    const connection = await db.connect()
    const interrupt = () => connection.interrupt()
    options.signal?.addEventListener('abort', interrupt, { once: true })
    try {
      options.signal?.throwIfAborted()
      const timezone = await connection.run("SET TimeZone = 'UTC'")
      timezone.closeSync()
      const rows = await runCase(connection, pipeline, asset, test, options)
      options.signal?.throwIfAborted()
      return rows
    } finally {
      options.signal?.removeEventListener('abort', interrupt)
      connection.closeSync()
    }
  } finally {
    db.closeSync()
  }
}

/** Run each fixture in an isolated in-memory DuckDB with file and network access disabled. */
export async function runUnitTests(pipeline: Pipeline, options: UnitTestOptions = {}) {
  const tests: UnitTestResult[] = []
  const selected = options.assets ?? (pipeline.target ? [pipeline.target] : undefined)
  for (const name of selected ?? []) {
    if (!pipeline.assets.some((asset) => asset.name === name))
      throw new Error(`Unknown unit test asset: ${name}`)
  }
  for (const asset of pipeline.assets) {
    if (selected && !selected.includes(asset.name)) continue
    if (asset.unit_tests !== undefined && !Array.isArray(asset.unit_tests)) {
      throw new Error(`${asset.name}: unit_tests must be an array`)
    }
    const seen = new Set<string>()
    for (const test of asset.unit_tests ?? []) {
      if (typeof test?.name !== 'string' || !test.name.trim() || seen.has(test.name))
        throw new Error(`${asset.name}: invalid or duplicate unit test name: ${test?.name}`)
      seen.add(test.name)
      if (options.name && test.name !== options.name) continue
      options.signal?.throwIfAborted()
      try {
        const rows = await isolated(pipeline, asset, test, options)
        tests.push({ asset: asset.name, name: test.name, status: 'succeeded', rows })
      } catch (error) {
        options.signal?.throwIfAborted()
        tests.push({
          asset: asset.name,
          name: test.name,
          status: 'failed',
          error: error instanceof Error ? error.message : String(error),
        })
      }
    }
  }
  if (options.name && !tests.length) throw new Error(`Unknown unit test: ${options.name}`)
  return { ok: tests.every((test) => test.status === 'succeeded'), tests }
}
