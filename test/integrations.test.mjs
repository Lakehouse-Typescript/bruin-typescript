import assert from 'node:assert/strict'
import test from 'node:test'
import { Check, Dataset } from 'deequ-typescript'
import { assertValidOpenLineageEvent } from 'openlineage'
import { airbyteExecutor, dbtExecutor, deequExecutor, openLineageEvents } from '../dist/integrations.js'

const context = { signal: new AbortController().signal, attempt: 2 }

test('Deequ keeps per-constraint outcomes, severity, and scalar metrics', async () => {
  const verify = deequExecutor(
    () =>
      Dataset.fromRows([
        { id: 1n, city: 'Oslo' },
        { id: 1n, city: null },
      ]),
    [
      new Check('error', 'order ids').hasSize((n) => n === 2).isUnique('id'),
      new Check('warning', 'locations').isComplete('city'),
    ],
  )
  const { checks } = await verify(context)
  assert.deepEqual(
    checks.map(({ status, blocking, column, actual }) => [status, blocking, column, actual]),
    [
      ['succeeded', true, undefined, 2],
      ['failed', true, 'id', 0],
      ['failed', false, 'city', 0.5],
    ],
  )
  assert.match(checks[1].error, /constraint/)
  assert.match(checks[2].name, /locations/)
  assert.equal(await verify({ ...context, only: 'main' }), undefined)
  assert.throws(() => deequExecutor(() => [], []), /at least one constraint/)
})

test('Deequ distinguishes a missing column from an empty filter', async () => {
  const execute = deequExecutor(
    () => [{ id: 1 }],
    [
      new Check('error', 'missing').isComplete('missing'),
      new Check('warning', 'filtered').isComplete('id').where('id < 0'),
    ],
  )
  const { checks } = await execute(context)
  assert.equal(checks[0].status, 'failed')
  assert.equal(checks[0].evaluationError, true)
  assert.equal(checks[1].status, 'skipped')
})

test('Airbyte passes the attempt and cancellation signal, and reports only sync metrics', async () => {
  const execute = airbyteExecutor(
    async ({ sourceConfig, signal, attemptNumber }) => {
      assert.equal(signal, context.signal)
      assert.equal(attemptNumber, 2)
      assert.deepEqual(sourceConfig, { path: 'input' })
      return {
        status: 'SUCCEEDED',
        recordsRead: 11,
        recordsCommitted: 10,
        recordsRejected: 1,
        checkpointsCommitted: 3,
        catalog: {},
      }
    },
    () => ({ sourceConfig: { path: 'input' } }),
  )
  assert.deepEqual((await execute(context)).metrics, {
    recordsRead: 11,
    recordsCommitted: 10,
    recordsRejected: 1,
    checkpointsCommitted: 3,
  })
  assert.equal(await execute({ ...context, only: 'checks' }), undefined)
})

test('Airbyte respects connector cancellation and validates reported counts', async () => {
  const signal = AbortSignal.abort(new Error('connector stopped'))
  await assert.rejects(airbyteExecutor(assert.fail, () => ({ signal }))(context), /connector stopped/)
  const malformed = airbyteExecutor(
    async () => ({ status: 'SUCCEEDED', recordsRead: -1 }),
    () => ({}),
  )
  await assert.rejects(malformed(context), /recordsRead/)
})

test('dbt preserves a runner failure and receives per-attempt arguments and output', async () => {
  const output = []
  const failure = new Error('model failed')
  class Runner {
    constructor({ signal, onOutput }) {
      assert.equal(signal, context.signal)
      this.output = onOutput
    }
    async invoke(args) {
      assert.deepEqual(args, ['build', '--select', 'orders'])
      this.output('stderr', 'failed')
      return { success: false, exitCode: 1, exception: failure }
    }
  }
  const execute = dbtExecutor(
    Runner,
    ({ asset }) => ['build', '--select', asset.name],
    (...args) => output.push(args),
  )
  assert.equal(await execute({ ...context, only: 'checks' }), undefined)
  await assert.rejects(execute({ ...context, asset: { name: 'orders' } }), (error) => error === failure)
  assert.deepEqual(output, [['stderr', 'failed']])
})

test('pre-cancelled work never reads data or starts a connector', async () => {
  const abort = { signal: AbortSignal.abort(new Error('cancelled')) }
  const never = () => assert.fail('unexpected invocation')
  for (const execute of [
    deequExecutor(never, [new Check('error', 'ids').isUnique('id')]),
    airbyteExecutor(never, never),
    dbtExecutor(never, never),
  ])
    await assert.rejects(execute(abort), /cancelled/)
})

const pipeline = {
  name: 'shop',
  environment: 'prod',
  assets: [
    { name: 'orders', symbolic: ['vendor'], uris: ['s3://bucket/orders.parquet?signature=private'] },
    { name: 'report', symbolic: [], uris: [] },
  ],
}
const result = {
  pipeline: pipeline.name,
  ok: false,
  run_id: 'backfill-42',
  startedAt: '2026-03-20T01:00:00Z',
  finishedAt: '2026-03-20T01:00:10Z',
  state: [
    {
      name: 'orders',
      status: 'failed',
      depends: ['raw.orders'],
      startedAt: '2026-03-20T01:00:02Z',
      finishedAt: '2026-03-20T01:00:09Z',
      tasks: [
        { type: 'main', status: 'succeeded' },
        {
          type: 'column_test',
          name: 'id.unique',
          column: 'id',
          status: 'failed',
          actual: 9007199254740993n,
          expected: 0,
        },
        { type: 'custom_test', name: 'count', status: 'skipped' },
      ],
      error: 'id.unique failed',
    },
    { name: 'report', status: 'upstream_failed', tasks: [] },
  ],
}

test('OpenLineage re-exports stable event pairs with parent, data and quality facets', () => {
  const events = openLineageEvents(pipeline, result)
  assert.deepEqual(events, openLineageEvents(pipeline, result))
  for (const event of events) assertValidOpenLineageEvent(JSON.parse(JSON.stringify(event)))
  assert.deepEqual(
    events.map((event) => event.eventType),
    ['START', 'START', 'START', 'FAIL', 'FAIL', 'FAIL'],
  )
  const [start, asset, quality, check, assetEnd, end] = events
  assert.equal(start.run.runId, end.run.runId)
  assert.equal(asset.run.runId, assetEnd.run.runId)
  assert.equal(quality.run.runId, check.run.runId)
  assert.equal(asset.run.facets.parent.run.runId, start.run.runId)
  assert.equal(check.run.facets.parent.run.runId, asset.run.runId)
  assert.equal(assetEnd.run.facets.errorMessage.message, 'id.unique failed')
  assert.deepEqual(assetEnd.outputs, [])
  assert.deepEqual(
    asset.inputs.map((input) => input.name),
    ['raw.orders', 'vendor', 'orders.parquet'],
  )
  assert.doesNotMatch(JSON.stringify(events), /private/)
  const { assertions } = check.inputs[0].inputFacets.dataQualityAssertions
  assert.deepEqual(assertions, [
    {
      assertion: 'id.unique',
      column: 'id',
      severity: 'error',
      status: 'fail',
      success: false,
      actual: '9007199254740993',
      expected: '0',
    },
  ])
  assert.throws(() => openLineageEvents(pipeline, { ...result, pipeline: 'other' }), /different pipeline/)
})

test('a checks-only run links warning assertions directly to the pipeline', () => {
  const run_id = '82183613-729b-4172-9956-f19070124682'
  const state = [
    {
      name: 'orders',
      status: 'succeeded',
      tasks: [{ type: 'custom_test', name: 'count', status: 'failed', blocking: false }],
    },
  ]
  const events = openLineageEvents(pipeline, { ...result, state, run_id, ok: true }, 'warehouse')
  assert.equal(events.length, 4)
  assert.equal(events[2].job.namespace, 'warehouse')
  assert.equal(events[2].eventType, 'COMPLETE')
  assert.equal(events[2].run.facets.parent.run.runId, run_id)
  assert.equal(events[2].inputs[0].inputFacets.dataQualityAssertions.assertions[0].severity, 'warn')
})

test('DuckDB output passes through a Deequ gate before downstream execution', async (t) => {
  const { definePipeline, DuckDBExecutor, runPipeline } = await import('bruin-typescript')
  const duckdb = new DuckDBExecutor()
  t.after(() => duckdb.close())
  const flow = definePipeline({
    name: 'store',
    assets: [
      {
        name: 'raw_orders',
        sql: 'SELECT * FROM (VALUES (1), (2)) AS orders(id)',
        materialization: { type: 'table' },
      },
      { name: 'orders', sql: 'SELECT * FROM raw_orders', materialization: { type: 'table' } },
      { name: 'validated_orders', type: 'deequ', depends: ['orders'] },
      { name: 'publish', type: 'notify', depends: ['validated_orders'] },
    ],
  })
  let published = 0
  const verify = (size) =>
    runPipeline(flow, {
      duckdb,
      executors: {
        deequ: deequExecutor(
          () => duckdb.query('SELECT * FROM orders'),
          [
            new Check('error', 'order count').hasSize((n) => n === size),
            new Check('warning', 'review').hasSize((n) => n === 10),
          ],
        ),
        notify: () => {
          published++
        },
      },
    })

  const blocked = await verify(3)
  assert.equal(blocked.ok, false)
  assert.equal(published, 0)
  assert.equal(blocked.state.find((asset) => asset.name === 'publish').status, 'upstream_failed')
  const passed = await verify(2)
  assert.equal(passed.ok, true)
  assert.equal(published, 1)
  const events = openLineageEvents(flow, passed)
  const complete = (name) => events.find((event) => event.job.name === name && event.eventType === 'COMPLETE')
  assert.equal(complete('store.orders').inputs[0].name, 'raw_orders')
  const { assertions } = complete('store.validated_orders#quality').inputs[0].inputFacets
    .dataQualityAssertions
  assert.deepEqual(
    assertions.map((item) => [item.severity, item.success]),
    [
      ['error', true],
      ['warn', false],
    ],
  )
})
