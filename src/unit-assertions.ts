import { parseInstant } from './window.js'
import type { Variables } from './types.js'

export interface UnitExpectation {
  rows?: Variables[]
  count?: number
  match?: 'subset' | 'exact'
  order?: 'any' | 'strict'
}

function decimal(text: string): string | undefined {
  const match = /^([+-]?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d{1,4}))?$/.exec(text)
  if (!match) return
  const digits = (match[2] + (match[3] ?? '')).replace(/^0+/, '')
  if (!digits) return '0'
  const significant = digits.replace(/0+$/, '')
  const exponent = Number(match[4] ?? 0) - (match[3]?.length ?? 0) + digits.length - significant.length
  return (match[1] === '-' ? '-' : '') + significant + 'e' + exponent
}

function same(value: unknown, want: unknown): boolean {
  if (value === want) return true
  if (value == null || want == null) return false
  if (typeof value === 'boolean' || typeof want === 'boolean') return false
  if (typeof value === 'object' || typeof want === 'object')
    return JSON.stringify(value) === JSON.stringify(want)
  const a = String(value),
    b = String(want)
  if (a === b) return true
  const number = decimal(a)
  if (number !== undefined) return number === decimal(b)
  if (!/^\d{4}-\d\d-\d\d/.test(a) || !/^\d{4}-\d\d-\d\d/.test(b)) return false
  try {
    const instant = (text: string) => parseInstant(text.replace(/([ T].*[+-]\d\d)$/, '$1:00'))
    return instant(a).equals(instant(b))
  } catch {
    return false
  }
}

function lowerKeys(row: Variables): Variables {
  if (!row || typeof row !== 'object' || Array.isArray(row)) throw new Error('Rows must be mappings')
  return Object.fromEntries(Object.entries(row).map(([name, value]) => [name.toLowerCase(), value]))
}

export function assertRows(name: string, actual: Variables[] | number, expected: UnitExpectation): void {
  const size = typeof actual === 'number' ? actual : actual.length
  if (expected.count === undefined && expected.rows === undefined)
    throw new Error(`${name}: expected rows or count`)
  if (expected.count !== undefined) {
    if (!Number.isSafeInteger(expected.count) || expected.count < 0) throw new Error(`${name}: invalid count`)
    if (expected.count !== size) throw new Error(`${name}: expected ${expected.count} rows, got ${size}`)
  }
  if (expected.match !== undefined && !['exact', 'subset'].includes(expected.match))
    throw new Error(`${name}: invalid match`)
  if (expected.order !== undefined && !['strict', 'any'].includes(expected.order))
    throw new Error(`${name}: invalid order`)
  if (expected.rows === undefined || typeof actual === 'number') return
  if (!Array.isArray(expected.rows)) throw new Error(`${name}: expected.rows must be an array`)
  const want = expected.rows.map(lowerKeys)
  if (expected.match === 'exact' && want.length !== actual.length) {
    throw new Error(`${name}: expected exactly ${want.length} rows, got ${actual.length}`)
  }
  const rows = actual.map(lowerKeys)
  const matches = (i: number, j: number) =>
    Object.entries(want[i]).every(([k, v]) => Object.hasOwn(rows[j], k) && same(rows[j][k], v))
  // Match each actual row at most once. A broad partial row can be reassigned to make room for a narrower one.
  const owner = new Map<number, number>()
  function assign(i: number, visited: Set<number>): boolean {
    for (let j = 0; j < rows.length; j++) {
      if (visited.has(j) || !matches(i, j)) continue
      visited.add(j)
      const previous = owner.get(j)
      if (previous === undefined || assign(previous, visited)) {
        owner.set(j, i)
        return true
      }
    }
    return false
  }
  let cursor = 0
  for (const [i, row] of want.entries()) {
    if (expected.order === 'strict') {
      while (cursor < rows.length && !matches(i, cursor)) cursor++
      if (cursor++ < rows.length) continue
    } else if (assign(i, new Set())) continue
    throw new Error(`${name}: missing expected row ${i + 1} ${JSON.stringify(row)}`)
  }
}
