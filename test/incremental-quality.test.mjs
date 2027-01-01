import assert from 'node:assert/strict'
import test from 'node:test'
import { assertValidOpenLineageEvent } from 'openlineage'
import { compileChecks, evaluateChecks } from '../dist/checks.js'
import { DuckDBExecutor } from '../dist/duckdb.js'
import { openLineageEvents } from '../dist/lineage.js'
import { definePipeline } from '../dist/project.js'
import { createRunWindow } from '../dist/window.js'

function fixture(t) {
  const executor = new DuckDBExecutor()
  t.after(() => executor.close())
  function context(input, only) {
    const pipeline = definePipeline({ name: 'shop', assets: [{ name: 'orders', ...input }] })
    const [asset] = pipeline.assets
    return {
      pipeline,
      asset,
      database: ':memory:',
      attempt: 1,
      render: () => asset,
      only,
      signal: new AbortController().signal,
      window: createRunWindow(pipeline),
    }
  }
  return { executor, context }
}

test('delete+insert replays nullable keys, preserves unmatched rows and applies the target predicate', async (t) => {
  const { executor, context } = fixture(t)
  const materialization = {
    type: 'table',
    strategy: 'delete+insert',
    incremental_key: 'order key',
    incremental_predicate: 'target.active',
  }
  const input = (rows) =>
    context({
      materialization,
      sql: `SELECT * FROM (VALUES ${rows}) AS x("order key", active, item)`,
    })
  await executor.execute(
    input("(NULL, true, 'old'), (NULL, false, 'archive'), (1, true, 'original'), (2, true, 'keep')"),
  )
  const delta = input("(NULL, true, 'a'), (NULL, true, 'b'), (1, true, 'changed')")
  for (let attempt = 0; attempt < 2; attempt++) {
    assert.equal((await executor.execute(delta)).metrics.committed, true)
    assert.deepEqual(await executor.query('SELECT item FROM orders ORDER BY item'), [
      { item: 'a' },
      { item: 'archive' },
      { item: 'b' },
      { item: 'changed' },
      { item: 'keep' },
    ])
  }
  // An unqualified key in the subquery could silently bind to the outer table.
  await assert.rejects(
    executor.execute(context({ materialization, sql: "SELECT 'incomplete' AS item" })),
    /order key/i,
  )
  assert.equal((await executor.query('SELECT count(*) AS n FROM orders'))[0].n, 5n)
})

test('scalar checks retain exact DECIMAL values across SQL, result JSON and OpenLineage', async (t) => {
  const { executor, context } = fixture(t)
  const checks = [
    { name: 'large', query: 'SELECT 9007199254740993.00::DECIMAL(20, 2)', value: '9007199254740993' },
    { name: 'rounded', query: 'SELECT 9007199254740993.00::DECIMAL(20, 2)', value: '9007199254740992' },
    { name: 'negative', query: 'SELECT -1.20::DECIMAL(5, 2)', value: -1.2 },
    { name: 'tiny', query: 'SELECT 0.00000000001::DECIMAL(14, 12)', value: 1e-11 },
    { name: 'unmeasured', query: 'SELECT missing_column', value: 0, retries: 1 },
    { name: 'wrong shape', query: 'SELECT 1, 2', value: 1, blocking: false },
    { name: 'missing', query: 'SELECT NULL', value: 0 },
    { name: 'unsafe', query: 'SELECT 9007199254740992.00::DECIMAL(20, 2)', value: '9007199254740992' },
  ]
  const ctx = context({ sql: 'SELECT 1', custom_checks: checks }, 'checks')
  const result = await executor.execute(ctx)
  const tasks = JSON.parse(JSON.stringify(result.checks))
  assert.deepEqual(
    tasks.map((task) => task.status),
    ['succeeded', 'failed', 'succeeded', 'succeeded', 'failed', 'failed', 'failed', 'succeeded'],
  )
  assert.equal(tasks[0].actual, '9007199254740993.00')
  assert.equal(tasks[4].attempts, 2)
  assert.equal(tasks[4].evaluationError, true)
  assert.equal(tasks[5].evaluationError, true)
  assert.equal(tasks[6].actual, null)
  assert.equal(tasks[7].actual, '9007199254740992.00')
  const events = openLineageEvents(ctx.pipeline, {
    pipeline: ctx.pipeline.name,
    run_id: ctx.window.runId,
    ok: false,
    startedAt: '2026-03-20T01:00:00Z',
    finishedAt: '2026-03-20T01:00:10Z',
    state: [{ name: ctx.asset.name, status: 'failed', tasks }],
  })
  for (const event of events) assertValidOpenLineageEvent(event)
  const quality = events.find((event) => event.job.name.endsWith('#quality') && event.eventType === 'FAIL')
  const { assertions } = quality.inputs[0].inputFacets.dataQualityAssertions
  assert.deepEqual(
    assertions.map((a) => a.status),
    ['pass', 'fail', 'pass', 'pass', 'error', 'error', 'fail', 'pass'],
  )
  assert.equal(assertions[0].actual, '9007199254740993.00')
  assert.equal(assertions[5].severity, 'warn')
  assert.equal(assertions[5].success, false)
})

test('a successful retry clears the previous error and a cancelled last read rejects', async () => {
  const [asset] = definePipeline({
    name: 'shop',
    assets: [
      {
        name: 'orders',
        sql: 'SELECT 1',
        custom_checks: [{ name: 'retry', query: 'SELECT 1', value: 1, retries: 1 }],
      },
    ],
  }).assets
  const checks = compileChecks(asset)
  const controller = new AbortController()
  let calls = 0
  const [result] = await evaluateChecks(
    checks,
    async () => {
      if (++calls === 1) throw new Error('temporarily unavailable')
      return [[1]]
    },
    controller.signal,
  )
  assert.equal(result.status, 'succeeded')
  assert.equal(result.attempts, 2)
  assert.equal(result.evaluationError, undefined)
  const stopped = new Error('run stopped')
  await assert.rejects(
    evaluateChecks(
      checks,
      async () => {
        controller.abort(stopped)
        return [[1]]
      },
      controller.signal,
    ),
    (error) => error === stopped,
  )
})
