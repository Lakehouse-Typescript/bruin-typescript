// Run `npm run demo` from the repository root.

import assert from 'node:assert/strict'
import { fileURLToPath } from 'node:url'
import { DuckDBExecutor, loadPipeline, runPipeline } from 'bruin-typescript'

const pipeline = await loadPipeline(fileURLToPath(new URL('./orders', import.meta.url)))
const duckdb = new DuckDBExecutor()
try {
  const result = await runPipeline(pipeline, { duckdb, database: ':memory:' })
  assert.ok(result.ok, JSON.stringify(result.state))
  const rows = await duckdb.query('SELECT * FROM analytics.report ORDER BY position')
  assert.deepEqual(
    rows.map((row) => [row.city, row.revenue_cents]),
    [
      ['Berlin', 1600n],
      ['Oslo', 225n],
    ],
  )
  console.table(rows)
} finally {
  await duckdb.close()
}
