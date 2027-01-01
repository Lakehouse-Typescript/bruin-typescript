import assert from 'node:assert/strict'
import { join } from 'node:path'
import { assertValidOpenLineageEvent } from 'openlineage'
import {
  DuckDBExecutor,
  loadPipeline,
  openLineageEvents,
  runPipeline,
  validatePipeline,
} from 'bruin-typescript'

const root = process.argv[2] ?? process.env.BRUIN_SOURCE
if (!root) throw new Error('Supply a local bruin-data/bruin checkout with npm run test:upstream -- PATH')

const examples = [
  [
    'duckdb',
    3,
    10,
    [
      ['SELECT country, count FROM macro_example WHERE count > 1', [{ country: 'germany', count: 2n }]],
      ['SELECT name FROM raw.seed ORDER BY name', [{ name: 'B' }, { name: 'Y' }]],
    ],
  ],
  [
    'duckdb-example',
    4,
    6,
    [
      [
        'SELECT sum(product_count) AS products, sum(total_stock) AS stock FROM product_price_summary',
        [{ products: 4n, stock: 185n }],
      ],
    ],
  ],
  [
    'duckdb-lineage',
    4,
    0,
    [
      [
        'SELECT name, country FROM example ORDER BY name',
        [
          { name: 'Jane', country: 'Canada' },
          { name: 'Jill', country: 'Australia' },
          { name: 'Jim', country: 'UK' },
          { name: 'John', country: 'USA' },
        ],
      ],
    ],
  ],
]

for (const [name, assets, checks, queries] of examples) {
  const pipeline = await loadPipeline(join(root, 'templates', name))
  const options = { database: ':memory:' }
  const validation = await validatePipeline(pipeline, options)
  assert.equal(validation.checked.length, assets)
  assert.deepEqual(validation.warnings, [])
  const duckdb = new DuckDBExecutor()
  try {
    const run = await runPipeline(pipeline, { ...options, duckdb })
    assert.ok(run.ok, JSON.stringify(run.state))
    assert.equal(run.summary.main.succeeded, assets)
    assert.equal(run.summary.column_test?.succeeded ?? 0, checks)
    const events = openLineageEvents(pipeline, run)
    for (const event of events) assertValidOpenLineageEvent(event)
    for (const [query, expected] of queries) assert.deepEqual(await duckdb.query(query), expected)
    console.log(`${name} passed with ${assets} assets, ${checks} checks and ${events.length} lineage events.`)
  } finally {
    await duckdb.close()
  }
}
