import { Check } from 'deequ-typescript'
import {
  DuckDBExecutor,
  definePipeline,
  deequExecutor,
  openLineageEvents,
  runPipeline,
} from 'bruin-typescript'

const pipeline = definePipeline({
  name: 'shop',
  assets: [
    {
      name: 'orders',
      materialization: { type: 'table' },
      sql: 'SELECT * FROM (VALUES (1, 200), (2, 300)) AS orders(id, cents)',
    },
    { name: 'validated_orders', type: 'deequ', depends: ['orders'] },
    {
      name: 'revenue',
      depends: ['orders', 'validated_orders'],
      materialization: { type: 'table' },
      sql: 'SELECT sum(cents) AS total FROM orders',
    },
  ],
})

const duckdb = new DuckDBExecutor()
try {
  const deequ = deequExecutor(
    () => duckdb.query('SELECT * FROM orders'),
    [
      new Check('error', 'order IDs').isComplete('id').isUnique('id'),
      new Check('error', 'order values').isPositive('cents'),
    ],
  )
  const result = await runPipeline(pipeline, { duckdb, executors: { deequ } })
  for (const event of openLineageEvents(pipeline, result, 'shop-demo')) {
    console.log(event.eventType, event.job.name)
  }
  if (!result.ok) throw new Error(JSON.stringify(result.state))
  const [revenue] = await duckdb.query('SELECT total FROM revenue')
  console.log(`Revenue: ${revenue.total} cents`)
} finally {
  await duckdb.close()
}
