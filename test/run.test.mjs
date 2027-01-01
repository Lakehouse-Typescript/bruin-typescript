import assert from 'node:assert/strict'
import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { DuckDBExecutor, definePipeline, loadPipeline, runPipeline } from '../dist/index.js'

async function temp(t) {
  const root = await mkdtemp(join(tmpdir(), 'bruin-run-'))
  t.after(() => rm(root, { recursive: true, force: true }))
  return root
}
const flow = (assets, extra) => definePipeline({ name: 'run', assets, default: { type: 'work' }, ...extra })
const statuses = (run) => Object.fromEntries(run.state.map((a) => [a.name, a.status]))

test('dependencies unblock immediately and parallelism is bounded across retries and independent failures', async () => {
  const pipeline = flow(
    [
      { name: 'a' },
      { name: 'b' },
      { name: 'c', depends: ['a'] },
      { name: 'd', depends: ['c', 'b'] },
      { name: 'fails', retries: 1 },
      { name: 'blocked', depends: ['fails'] },
      { name: 'blocked_twice', depends: ['blocked'] },
      { name: 'advisory' },
      { name: 'ok', depends: ['advisory'] },
      { name: 'disabled', enabled: false },
      { name: 'after_disabled', depends: ['disabled'] },
    ],
    { max_active_steps: 2 },
  )
  const finished = new Set()
  let running = 0,
    maximum = 0
  const work = async ({ asset, attempt }) => {
    if (asset.name !== 'after_disabled') for (const dep of asset.depends ?? []) assert(finished.has(dep))
    maximum = Math.max(maximum, ++running)
    await sleep(2)
    running--
    if (asset.name === 'fails') throw Error('failed ' + attempt)
    finished.add(asset.name)
    if (asset.name === 'advisory')
      return { checks: [{ type: 'custom_test', status: 'failed', blocking: false }] }
  }
  const run = await runPipeline(pipeline, { workers: 4, executors: { work } })
  assert.equal(run.ok, false)
  assert.equal(maximum, 2)
  assert.deepEqual(statuses(run), {
    a: 'succeeded',
    b: 'succeeded',
    c: 'succeeded',
    d: 'succeeded',
    fails: 'failed',
    blocked: 'upstream_failed',
    blocked_twice: 'upstream_failed',
    advisory: 'succeeded',
    ok: 'succeeded',
    disabled: 'skipped',
    after_disabled: 'succeeded',
  })
  assert.equal(run.state.find((a) => a.name === 'fails').error, 'failed 2')
  assert.equal(run.summary.custom_test.failed, 1)
  await assert.rejects(runPipeline(pipeline, { workers: 0 }), /workers/)
})

test('in-memory runs retry a transient source, enforce a SQL gate and retain the previous table on failure', async (t) => {
  const duckdb = new DuckDBExecutor()
  t.after(() => duckdb.close())
  const pipeline = definePipeline({
    name: 'gates',
    variables: { quantity: { type: 'integer', default: 7 } },
    assets: [
      { name: 'trigger', type: 'sync', retries: 1 },
      {
        name: 'orders',
        sql: 'select {{ var.quantity }} as quantity',
        materialization: { type: 'table' },
        depends: ['trigger'],
        columns: [{ name: 'quantity', checks: [{ name: 'positive', retries: 1 }] }],
      },
      { name: 'report', sql: 'select * from orders', materialization: { type: 'view' } },
    ],
  })
  const opts = {
    duckdb,
    executors: {
      sync: ({ attempt }) => {
        if (attempt === 1) throw Error('retry')
      },
    },
  }
  const good = await runPipeline(pipeline, opts)
  assert.equal(good.ok, true)
  assert.equal(good.state[0].tasks[0].attempts, 2)
  const bad = await runPipeline(pipeline, { ...opts, variables: { quantity: 0 } })
  assert.equal(bad.ok, false)
  assert.equal(bad.state[1].tasks[1].attempts, 2)
  assert.equal(bad.state[1].metrics.committed, false)
  assert.equal(bad.state[2].status, 'upstream_failed')
  assert.deepEqual(await duckdb.query('select * from report'), [{ quantity: 7 }])
  const check = await runPipeline(pipeline, {
    duckdb,
    only: 'checks',
    target: 'orders',
    variables: { quantity: -5 },
  })
  assert.equal(check.ok, true)
  assert.deepEqual(check.summary, { main: { skipped: 3 }, column_test: { succeeded: 1 } })
})

test('resume reuses the saved parameters across repeated failures and rejects changed completed definitions', async (t) => {
  const root = await temp(t)
  const stateFile = join(root, 'journal.json')
  const variables = { amount: { type: 'integer', default: 1 } }
  const assets = [
    { name: 'source', parameters: { id: '{{ var.amount }}' } },
    { name: 'sink', depends: ['source'] },
  ]
  const pipeline = flow(assets, { variables })
  const calls = []
  let succeeds = false
  const work = ({ asset, window }) => {
    calls.push([asset.name, window.variables.amount, window.start])
    if (asset.name === 'sink' && !succeeds) throw Error('interrupted')
  }
  const opts = { stateFile, executors: { work } }
  const initial = await runPipeline(pipeline, {
    ...opts,
    variables: { amount: 4 },
    startDate: '2024-01-02',
    endDate: '2024-01-03',
  })
  assert.equal(initial.ok, false)
  assert.equal((await stat(stateFile)).mode & 0o077, 0)
  assert.equal((await runPipeline(pipeline, { ...opts, resume: true })).ok, false)
  succeeds = true
  assert.deepEqual(statuses(await runPipeline(pipeline, { ...opts, resume: true })), {
    source: 'skipped',
    sink: 'succeeded',
  })
  assert.deepEqual(
    calls.map((c) => c[0]),
    ['source', 'sink', 'sink', 'sink'],
  )
  assert(calls.every(([, amount, start]) => amount === 4 && start === '2024-01-02T00:00:00.000000Z'))
  const changed = flow([{ name: 'source', parameters: { id: 'changed' } }, assets[1]], { variables })
  await assert.rejects(runPipeline(changed, { ...opts, resume: true }), /Completed asset source changed/)
  await assert.rejects(runPipeline(flow([assets[0]], { variables }), { ...opts, resume: true }), /structure/)
  assert.deepEqual(JSON.parse(await readFile(stateFile, 'utf8')).completed, ['source', 'sink'])
})

test('a process restart recreates in-memory inputs and reuses persistent ones', async (t) => {
  const dir = await temp(t)
  for (const database of [':memory:', join(dir, 'durable.db')]) {
    const pipeline = definePipeline({
      name: 'retry',
      assets: [
        { name: 'fact', sql: 'select 42 as id', materialization: { type: 'table', strategy: 'append' } },
        {
          name: 'rebuild',
          sql: 'select * from fact',
          materialization: { type: 'table' },
          custom_checks: [{ name: 'fail', query: 'select 1' }],
        },
      ],
    })
    const stateFile = join(dir, 'state')
    const first = await runPipeline(pipeline, { database, stateFile })
    assert.equal(first.ok, false)
    pipeline.assets[1].custom_checks[0].value = 1
    const db = new DuckDBExecutor()
    try {
      const second = await runPipeline(pipeline, { resume: true, stateFile, duckdb: db })
      assert.equal(second.ok, true)
      assert.equal(second.state[0].status, database === ':memory:' ? 'succeeded' : 'skipped')
      assert.deepEqual(await db.query('select * from rebuild', database), [{ id: 42 }])
    } finally {
      await db.close()
    }
  }
})

test('timeouts stop dispatch, prevent retries and drain in-flight tasks', async () => {
  const pipeline = flow([{ name: 'a', retries: 999 }, { name: 'b' }])
  let attempts = 0
  const work = async ({ signal }) => {
    attempts++
    await sleep(500, undefined, { signal })
  }
  const run = await runPipeline(pipeline, { workers: 1, timeoutMs: 40, executors: { work } })
  assert.equal(run.ok, false)
  assert.equal(attempts, 1)
  assert.deepEqual(statuses(run), { a: 'failed', b: 'pending' })
  const controller = new AbortController()
  controller.abort()
  const cancelled = await runPipeline(pipeline, { signal: controller.signal, executors: { work } })
  assert.deepEqual(statuses(cancelled), { a: 'pending', b: 'pending' })
  assert.equal(attempts, 1)
})

test('preflight rejects missing executors before earlier side effects and selection isolates branches', async () => {
  const pipeline = flow([{ name: 'a' }, { name: 'b', type: 'missing', depends: ['a'] }])
  let called = 0
  const executors = {
    work: () => {
      called++
    },
  }
  await assert.rejects(runPipeline(pipeline, { executors }), /register an executor/)
  assert.equal(called, 0)
  const run = await runPipeline(pipeline, { executors, target: 'a' })
  assert.equal(run.ok, true)
  assert.equal(called, 1)
})

test('a script receives projected environment, UTC boundaries and variables in the project directory', async (t) => {
  const root = await temp(t)
  await writeFile(
    join(root, 'pipeline.yml'),
    'name: script\nvariables:\n  price: {type: integer, default: 300}\n',
  )
  await mkdir(join(root, 'assets'))
  await writeFile(
    join(root, 'assets', 'task.mts'),
    `/* @bruin
name: step
secrets:
  - key: BRUIN_TEST_VALUE
    inject_as: STEP_VALUE
@bruin */
import {writeFileSync} from 'node:fs'
const value: number = JSON.parse(process.env.BRUIN_VARS).price
writeFileSync('report', JSON.stringify([process.env.BRUIN_ASSET,process.env.BRUIN_END_TIMESTAMP,value,process.env.STEP_VALUE]))
`,
  )
  const previous = process.env.BRUIN_TEST_VALUE
  process.env.BRUIN_TEST_VALUE = 'injected'
  t.after(() => {
    if (previous === undefined) delete process.env.BRUIN_TEST_VALUE
    else process.env.BRUIN_TEST_VALUE = previous
  })
  const pipeline = await loadPipeline(root)
  const result = await runPipeline(pipeline, { startDate: '2024-01-01', endDate: '2024-01-01' })
  assert.equal(result.ok, true)
  assert.deepEqual(JSON.parse(await readFile(join(root, 'report'), 'utf8')), [
    'step',
    '2024-01-01T23:59:59.999999Z',
    300,
    'injected',
  ])
  assert(!JSON.stringify(result).includes('injected'))
})

test('checkpoint locks prevent overlapping writes, cancellation preserves the last completed run', async (t) => {
  const dir = await temp(t)
  const stateFile = join(dir, 'latest.json')
  const pipeline = flow([{ name: 'work' }])
  const started = Promise.withResolvers(),
    complete = Promise.withResolvers()
  const opts = {
    stateFile,
    executors: {
      work: async () => {
        started.resolve()
        await complete.promise
      },
    },
  }
  const run = runPipeline(pipeline, opts)
  await started.promise
  try {
    await assert.rejects(runPipeline(pipeline, opts), /Another run is running/)
  } finally {
    complete.resolve()
  }
  const first = await run
  const checkpoint = await readFile(stateFile, 'utf8')
  assert.equal((await runPipeline(pipeline, { ...opts, signal: AbortSignal.abort() })).ok, false)
  assert.equal(await readFile(stateFile, 'utf8'), checkpoint)
  const resume = await runPipeline(pipeline, { ...opts, resume: true })
  assert.equal(resume.run_id, first.run_id)
  assert.equal(resume.state[0].status, 'skipped')
})

test('asset interval modifiers shift templates and context together and leave a full refresh intact', async () => {
  const pipeline = flow([
    {
      name: 'shifted',
      interval_modifiers: {
        start: "{% if start_date == '2024-03-01' %}-1d{% else %}0{% endif %}",
        end: '-1h',
      },
      parameters: { lower: '{{ start_timestamp }}', upper: '{{ end_timestamp }}' },
    },
  ])
  const seen = []
  const opts = {
    startDate: '2024-03-01',
    endDate: '2024-03-01',
    executors: {
      work: ({ asset, window }) => {
        assert.equal(window.start, asset.parameters.lower)
        assert.equal(window.end, asset.parameters.upper)
        seen.push([window.start, window.end])
      },
    },
  }
  for (const flags of [
    {},
    { applyIntervalModifiers: true },
    { applyIntervalModifiers: true, fullRefresh: true },
  ]) {
    const run = await runPipeline(pipeline, { ...opts, ...flags })
    assert.equal(run.ok, true, JSON.stringify(run.state))
  }
  assert.deepEqual(seen[0], ['2024-03-01T00:00:00.000000Z', '2024-03-01T23:59:59.999999Z'])
  assert.deepEqual(seen[1], ['2024-02-29T00:00:00.000000Z', '2024-03-01T22:59:59.999999Z'])
  assert.deepEqual(seen[0], seen[2])
  pipeline.assets[0].interval_modifiers.start = '1h30m'
  await assert.rejects(runPipeline(pipeline, { ...opts, applyIntervalModifiers: true }), /interval modifier/)
})
