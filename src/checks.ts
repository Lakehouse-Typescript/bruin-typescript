import { DuckDBDecimalValue } from '@duckdb/node-api'
import type { Asset, Check, Column, TaskResult } from './types.js'
import { body, identifier, literal, relation } from './sql.js'

interface SQLCheck {
  type: 'column_test' | 'custom_test'
  column?: string
  name: string
  query: string
  expected: unknown
  blocking: boolean
  retries: number
}

function threshold(value: unknown): string {
  if (typeof value === 'string') return literal(value)
  if (typeof value === 'number' && Number.isFinite(value)) return String(value)
  throw new Error('Expected a numeric or string threshold')
}

function columnSQL(table: string, column: Column, { name, value }: Check): string {
  const key = identifier(column.name)
  const count = (predicate: string) => `SELECT count(*) FROM ${table} WHERE ${predicate}`
  switch (name) {
    case 'not_null':
      return count(`${key} IS NULL`)
    case 'unique':
      return `SELECT count(${key}) - count(DISTINCT ${key}) FROM ${table}`
    case 'positive':
      return count(`${key} <= 0`)
    case 'negative':
      return count(`${key} >= 0`)
    case 'non_negative':
      return count(`${key} < 0`)
    case 'min':
      return count(`${key} < ${threshold(value)}`)
    case 'max':
      return count(`${key} > ${threshold(value)}`)
    case 'pattern':
      if (typeof value !== 'string') throw new Error('pattern requires a string value')
      return count(`CAST(${key} AS VARCHAR) !~ ${literal(value)}`)
    case 'accepted_values': {
      if (
        !Array.isArray(value) ||
        !value.length ||
        !value.every((item) => typeof item === 'string' || Number.isFinite(item))
      ) {
        throw new Error('accepted_values requires a non-empty list of strings or numbers')
      }
      return count(
        `CAST(${key} AS VARCHAR) NOT IN (${value.map((item) => literal(String(item))).join(', ')})`,
      )
    }
    case 'relationships': {
      const parent = column.foreign_key
      if (!parent?.table || !parent.column)
        throw new Error('relationships requires foreign_key.table and foreign_key.column')
      const foreign = identifier(parent.column)
      return count(
        `${key} IS NOT NULL AND ${key} NOT IN (SELECT ${foreign} FROM ${relation(parent.table)} WHERE ${foreign} IS NOT NULL)`,
      )
    }
    default:
      throw new Error(`Unknown column check: ${name}`)
  }
}

function options(check: Check, asset: Asset) {
  const retries = check.retries ?? asset.retries
  if (!Number.isSafeInteger(retries) || retries < 0) throw new Error(`Invalid retries for ${check.name}`)
  if (check.blocking !== undefined && typeof check.blocking !== 'boolean')
    throw new Error(`Invalid blocking for ${check.name}`)
  return { blocking: check.blocking ?? true, retries }
}

export function compileChecks(asset: Asset): SQLCheck[] {
  const checks: SQLCheck[] = []
  const table = relation(asset.name)
  for (const column of asset.columns) {
    for (const check of column.checks ?? []) {
      checks.push({
        ...options(check, asset),
        type: 'column_test',
        name: `${column.name}.${check.name}`,
        column: column.name,
        query: columnSQL(table, column, check),
        expected: 0,
      })
    }
  }
  for (const check of asset.custom_checks) {
    if (!check.name.trim() || !check.query?.trim()) throw new Error('custom_checks require name and query')
    if (check.count !== undefined) {
      if (check.value !== undefined) throw new Error(`Specify either count or value for ${check.name}`)
      if (!Number.isSafeInteger(check.count) || check.count < 0)
        throw new Error(`Invalid count for ${check.name}`)
    }
    if (
      check.value !== undefined &&
      typeof check.value !== 'string' &&
      typeof check.value !== 'boolean' &&
      !Number.isFinite(check.value)
    )
      throw new Error(`Invalid value for ${check.name}`)
    const inner = body(check.query)
    const query =
      check.count === undefined
        ? `SELECT * FROM (\n${inner}\n) AS custom_check LIMIT 2`
        : `SELECT count(*) FROM (\n${inner}\n) AS custom_check`
    checks.push({
      ...options(check, asset),
      type: 'custom_test',
      name: check.name,
      query,
      expected: check.count ?? check.value ?? 0,
    })
  }
  return checks
}

function decimalEquals(actual: DuckDBDecimalValue, expected: unknown): boolean {
  // Align the decimal places using integers so neither side loses precision in a double.
  const text = String(typeof expected === 'boolean' ? Number(expected) : expected)
  const match = /^(-?\d+)(?:\.(\d+))?(?:[eE]([+-]?\d{1,3}))?$/.exec(text)
  if (!match) return false
  const fraction = match[2] ?? ''
  const digits = BigInt(match[1] + fraction)
  const shift = actual.scale + Number(match[3] ?? 0) - fraction.length
  return shift >= 0
    ? actual.value === digits * 10n ** BigInt(shift)
    : actual.value * 10n ** BigInt(-shift) === digits
}

function measured(actual: unknown) {
  if (typeof actual === 'bigint')
    return Number.isSafeInteger(Number(actual)) ? Number(actual) : String(actual)
  if (actual instanceof DuckDBDecimalValue) {
    const text = actual.toString()
    const number = Number(text)
    if (Number.isInteger(number) && !Number.isSafeInteger(number)) return text
    return decimalEquals(actual, number) ? number : text
  }
  return actual
}

function equals(actual: unknown, expected: unknown): boolean {
  if (actual === null || actual === undefined) return false
  if (actual instanceof DuckDBDecimalValue) return decimalEquals(actual, expected)
  if (typeof actual === 'boolean' && typeof expected === 'number') return Number(actual) === expected
  if (typeof expected === 'boolean' && (typeof actual === 'bigint' || typeof actual === 'number')) {
    return Number(actual) === Number(expected)
  }
  return String(actual) === String(expected)
}

export async function evaluateChecks(
  checks: SQLCheck[],
  read: (query: string) => Promise<unknown[][]>,
  signal: AbortSignal,
): Promise<TaskResult[]> {
  const results: TaskResult[] = []
  for (const { type, name, column, query, expected, retries, blocking } of checks) {
    for (let attempts = 1; attempts <= retries + 1; attempts++) {
      signal.throwIfAborted()
      const result: TaskResult = { type, name, status: 'failed', attempts, blocking, expected }
      if (column) result.column = column
      try {
        const rows = await read(query)
        signal.throwIfAborted()
        if (rows.length !== 1 || rows[0].length !== 1) throw new Error('Expected one row and one column')
        const actual = rows[0][0]
        result.actual = measured(actual)
        if (equals(actual, expected)) result.status = 'succeeded'
        else result.error = `${name} returned ${String(actual)}, expected ${String(expected)}`
      } catch (error) {
        signal.throwIfAborted()
        result.evaluationError = true
        result.error = `${name}: ${error instanceof Error ? error.message : String(error)}`
      }
      if (result.status === 'succeeded' || attempts > retries) {
        results.push(result)
        break
      }
    }
  }
  return results
}
