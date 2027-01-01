import { strict as assert } from 'node:assert'
import { existsSync } from 'node:fs'
import { mkdtemp, readFile, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import { definePipeline, DuckDBExecutor, runBackfill } from '../dist/index.js'

const range = { startDate: '2024-01-01', endDate: '2024-01-03' }
const fixture = definePipeline({ name: 'batch', assets: [{ name: 'import', type: 'custom' }] })

async function temporary(t) {
  const root = await mkdtemp(join(tmpdir(), 'bruin-backfill-'))
  t.after(() => rm(root, { recursive: true, force: true }))
  return root
}

test('dry runs plan clipped calendar boundaries without invoking an executor or creating state', async (t) => {
  const root = await temporary(t)
  const stateDir = join(root, 'new-folder')
  const result = await runBackfill(fixture, {
    stateDir,
    startDate: '2024-03-09 19:45:00',
    endDate: '2024-03-11T00:30:00',
    timezone: 'America/New_York',
    partition: 'daily',
    dryRun: true,
    runId: 'march',
    executors: {
      custom() {
        assert.fail('unexpected execution')
      },
    },
  })
  assert.equal(existsSync(stateDir), false)
  assert.equal(result.ok, true)
  assert.equal(result.backfill_id, 'march')
  assert.deepEqual(result.summary, { total: 3, pending: 3, failed: 0, skipped: 0, succeeded: 0 })
  assert.deepEqual(
    result.partitions.map((p) => [p.startDate, p.endDate]),
    [
      ['2024-03-10T00:45:00.000000Z', '2024-03-10T04:59:59.999999Z'],
      ['2024-03-10T05:00:00.000000Z', '2024-03-11T03:59:59.999999Z'],
      ['2024-03-11T04:00:00.000000Z', '2024-03-11T04:29:59.999999Z'],
    ],
  )
  const hourly = await runBackfill(fixture, {
    dryRun: true,
    timezone: 'America/New_York',
    partition: 'hourly',
    startDate: '2024-11-03',
    endDate: '2024-11-03',
  })
  assert.equal(hourly.summary.total, 25)
  assert.equal(new Set(hourly.partitions.map((p) => p.run_id)).size, 25)
  await assert.rejects(
    runBackfill(fixture, { ...range, dryRun: true, selector: 'unmatched', stateDir }),
    /No assets matched/,
  )
  assert.equal(existsSync(stateDir), false)
})

test('child runs share an in-memory table and honor run bounds, with caller-owned executors kept open', async (t) => {
  const pipeline = definePipeline({
    name: 'daily',
    assets: [
      {
        name: 'history',
        sql: "SELECT '{{ start_date }}' AS day, '{{ run_id }}' AS child",
        materialization: { type: 'table', strategy: 'append' },
        custom_checks: [
          { name: 'accumulated', query: "SELECT count(*) - day(DATE '{{ start_date }}') FROM history" },
        ],
      },
    ],
  })
  const automatic = await runBackfill(pipeline, range)
  assert.equal(automatic.ok, true, automatic.partitions.map((p) => p.error).join(', '))
  assert.equal(automatic.summary.succeeded, 3)
  const duckdb = new DuckDBExecutor()
  t.after(() => duckdb.close())
  const actual = await runBackfill(pipeline, { ...range, duckdb })
  assert.equal(actual.ok, true)
  const rows = await duckdb.query('SELECT * FROM history ORDER BY day')
  assert.deepEqual(
    rows,
    actual.partitions.map((p) => ({ day: p.startDate.slice(0, 10), child: p.run_id })),
  )
  for (const part of actual.partitions) {
    assert.equal(part.result.window.start, part.startDate)
    assert.equal(part.result.window.end, part.endDate)
  }
})

test('resume reuses selectors and variables, skips durable successes, and completes the failed child', async (t) => {
  const root = await temporary(t)
  const stateDir = join(root, 'state')
  const database = join(root, 'warehouse.db')
  const pipeline = definePipeline({
    name: 'imports',
    root,
    variables: { region: { type: 'string', default: 'eu' } },
    assets: [
      {
        name: 'history',
        sql: "SELECT '{{start_date}}' AS day, '{{var.region}}' AS region",
        materialization: { type: 'table', strategy: 'append' },
      },
      { name: 'publish', type: 'custom', depends: ['history'] },
      { name: 'excluded', type: 'unexpected' },
    ],
  })
  const calls = []
  let shouldFail = true
  const executors = {
    custom({ window }) {
      calls.push([window.start.slice(0, 10), window.variables.region])
      if (shouldFail && calls.length === 2) throw new Error('publishing failed')
    },
  }
  const first = await runBackfill(pipeline, {
    ...range,
    stateDir,
    database,
    executors,
    selector: '+publish',
    variables: { region: 'apac' },
  })
  assert.equal(first.ok, false)
  assert.deepEqual(first.summary, { total: 3, succeeded: 1, failed: 1, pending: 1, skipped: 0 })
  assert.match(first.partitions[1].error, /publish: publishing failed/)
  assert.equal((await readdir(join(stateDir, 'partitions'))).length, 2)
  const before = await readFile(join(stateDir, 'manifest.json'), 'utf8')
  const inspection = await runBackfill(pipeline, { stateDir, resume: true, dryRun: true })
  assert.deepEqual(inspection.summary, { total: 3, skipped: 1, pending: 1, failed: 1, succeeded: 0 })
  assert.equal(inspection.partitions[1].error, first.partitions[1].error)
  assert.equal(calls.length, 2)
  shouldFail = false
  const resumed = await runBackfill(pipeline, { stateDir, resume: true, executors })
  assert.equal(resumed.ok, true, resumed.partitions.map((p) => p.error).join(', '))
  assert.equal(first.backfill_id, resumed.backfill_id)
  assert.deepEqual(
    resumed.partitions.map((p) => p.run_id),
    first.partitions.map((p) => p.run_id),
  )
  assert.deepEqual(resumed.summary, { total: 3, skipped: 1, pending: 0, failed: 0, succeeded: 2 })
  assert.equal(resumed.partitions[1].result.state.find((a) => a.name === 'history').status, 'skipped')
  assert.deepEqual(calls, [
    ['2024-01-01', 'apac'],
    ['2024-01-02', 'apac'],
    ['2024-01-02', 'apac'],
    ['2024-01-03', 'apac'],
  ])
  assert.equal(await readFile(join(stateDir, 'manifest.json'), 'utf8'), before)
  const db = new DuckDBExecutor()
  t.after(() => db.close())
  assert.deepEqual(await db.query('SELECT * FROM history ORDER BY day', database), [
    { day: '2024-01-01', region: 'apac' },
    { day: '2024-01-02', region: 'apac' },
    { day: '2024-01-03', region: 'apac' },
  ])
  await assert.rejects(runBackfill(pipeline, { stateDir, ...range }), /state already exists/)
  await assert.rejects(
    runBackfill(pipeline, { stateDir, resume: true, partition: 'hourly' }),
    /range changed/,
  )
  await assert.rejects(
    runBackfill({ ...pipeline, environment: 'changed' }, { stateDir, resume: true }),
    /does not match/,
  )
})

test('continue records child failures without stopping later partitions, and cancellation stops dispatch', async (t) => {
  const stateDir = await temporary(t)
  const responses = []
  const first = await runBackfill(fixture, {
    ...range,
    stateDir,
    onFailure: 'continue',
    executors: {
      custom({ window }) {
        responses.push(window.start)
        if (responses.length === 1) throw new Error('temporarily unavailable')
      },
    },
  })
  assert.equal(first.ok, false)
  assert.deepEqual(first.summary, { total: 3, succeeded: 2, failed: 1, pending: 0, skipped: 0 })
  const second = await runBackfill(fixture, {
    stateDir,
    resume: true,
    executors: {
      custom({ window }) {
        responses.push(window.start)
      },
    },
  })
  assert.equal(second.ok, true)
  assert.equal(second.summary.skipped, 2)
  assert.equal(responses.length, 4)
  assert.equal(responses[0], responses[3])
  const controller = new AbortController()
  const interrupted = await runBackfill(fixture, {
    ...range,
    onFailure: 'continue',
    signal: controller.signal,
    executors: {
      custom() {
        controller.abort(new Error('stop here'))
      },
    },
  })
  assert.equal(interrupted.ok, false)
  assert.equal(interrupted.summary.pending, 2)
  assert.match(interrupted.partitions[0].error, /stop here/)
})

test('a concurrent resume cannot execute another copy while a partition is active', async (t) => {
  const stateDir = await temporary(t)
  const started = Promise.withResolvers()
  const unblock = Promise.withResolvers()
  const executors = {
    custom() {
      started.resolve()
      return unblock.promise
    },
  }
  const active = runBackfill(fixture, { ...range, stateDir, executors })
  try {
    await Promise.race([started.promise, active])
    await assert.rejects(
      runBackfill(fixture, { stateDir, resume: true, executors }),
      /Another backfill is running/,
    )
  } finally {
    unblock.resolve()
  }
  assert.equal((await active).ok, true)
  assert.equal(existsSync(join(stateDir, '.lock')), false)
})

test('rejects invalid backfill options before writing state, captures errors raised before a child starts', async (t) => {
  const root = await temporary(t)
  const stateDir = join(root, 'backfill')
  for (const [input, pattern] of [
    [{}, /startDate and endDate/],
    [{ ...range, fullRefresh: true }, /fullRefresh/],
    [{ ...range, partition: '0h' }, /Invalid backfill partition/],
    [{ ...range, onFailure: 'bad' }, /onFailure/],
    [{ ...range, stateFile: 'state.json' }, /stateDir/],
    [{ ...range, endDate: '2023-01-01' }, /positive duration/],
  ])
    await assert.rejects(runBackfill(fixture, { ...input, stateDir }), pattern)
  await assert.rejects(runBackfill(fixture, { resume: true }), /requires stateDir/)
  assert.equal(existsSync(stateDir), false)
  const failed = await runBackfill(fixture, range)
  assert.equal(failed.ok, false)
  assert.match(failed.partitions[0].error, /register an executor/)
  assert.equal(failed.summary.pending, 2)
})

test('resume carries declared defaults into untouched partitions, preserving the original selection', async (t) => {
  const stateDir = await temporary(t)
  const pipeline = definePipeline({
    name: 'daily',
    variables: { region: { type: 'string', default: 'west' } },
    assets: [
      { name: 'a', type: 'custom' },
      { name: 'b', type: 'custom', depends: ['a'] },
    ],
  })
  let stop = true
  const calls = []
  const executors = {
    custom({ asset, window }) {
      if (stop && asset.name === 'b') throw new Error('interrupt')
      calls.push([asset.name, window.variables.region])
    },
  }
  const first = await runBackfill(pipeline, { ...range, stateDir, executors })
  assert.equal(first.ok, false)
  stop = false
  pipeline.variables.region.default = 'east'
  pipeline.target = 'a'
  const resumed = await runBackfill(pipeline, { stateDir, resume: true, executors })
  assert.equal(resumed.ok, true)
  assert.deepEqual(
    calls,
    Array.from({ length: 6 }, (_, i) => [i % 2 === 0 ? 'a' : 'b', 'west']),
  )
})

test('missing successful checkpoints prevent replaying previously committed appends', async (t) => {
  const stateDir = await temporary(t)
  const executions = []
  const executors = {
    custom({ window }) {
      executions.push(window.start)
    },
  }
  const first = await runBackfill(fixture, { stateDir, ...range, executors })
  assert.equal(first.ok, true)
  const directory = join(stateDir, 'partitions')
  const [file] = await readdir(directory)
  await rm(join(directory, file))
  await assert.rejects(
    runBackfill(fixture, { stateDir, resume: true, executors }),
    /Missing checkpoint for completed partition/,
  )
  assert.equal(executions.length, 3)
  assert.equal(existsSync(join(stateDir, '.lock')), false)
})
