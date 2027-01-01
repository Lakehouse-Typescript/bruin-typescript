import assert from 'node:assert/strict'
import { existsSync } from 'node:fs'
import { readFile, rm, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import test from 'node:test'
import { DuckDBInstance } from '@duckdb/node-api'
import { definePipeline, DuckDBExecutor, runBackfill, runPipeline } from 'bruin-typescript'
import { workspace } from './optional.mjs'

const history = (root, change = {}) =>
  definePipeline({
    name: 'store',
    root,
    assets: [
      {
        name: 'history',
        sql: "SELECT '{{ start_date }}' AS day",
        materialization: { type: 'table', strategy: 'append' },
        ...change,
      },
    ],
  })

test('resume protects completed partitions if their shared database was removed', async (t) => {
  const root = await workspace(t)
  const database = join(root, 'store.db')
  const stateDir = join(root, 'backfill')
  const pipeline = history(root)
  const first = await runBackfill(pipeline, {
    database,
    stateDir,
    startDate: '2025-01-01',
    endDate: '2025-01-03',
  })
  assert.equal(first.summary.succeeded, 3)
  await rm(database)
  const resumed = await runBackfill(pipeline, { stateDir, resume: true })
  assert.equal(resumed.ok, false)
  assert.match(resumed.partitions[0].error, /Missing saved output for history/)
  assert.equal(resumed.summary.pending, 2)
  assert.equal(existsSync(database), false)
})

test('resuming a backfill skips in-memory appends until the shared executor is closed', async (t) => {
  const root = await workspace(t)
  const stateDir = join(root, 'backfill')
  const pipeline = history(root)
  const duckdb = new DuckDBExecutor()
  t.after(() => duckdb.close())
  const options = { stateDir, duckdb }
  const first = await runBackfill(pipeline, { ...options, startDate: '2025-01-01', endDate: '2025-01-03' })
  assert.equal(first.summary.succeeded, 3)
  const resume = () => runBackfill(pipeline, { ...options, resume: true })
  assert.equal((await resume()).summary.skipped, 3)
  const count = () => duckdb.query('select count(*) as n from history')
  assert.deepEqual(await count(), [{ n: 3n }])
  await duckdb.close()
  assert.equal((await resume()).summary.succeeded, 3)
  assert.deepEqual(await count(), [{ n: 3n }])
})

test('checkpoint paths cannot replace a live database or a rendered seed file', async (t) => {
  const root = await workspace(t)
  const database = join(root, 'warehouse.db')
  const pipeline = history(root)
  assert.equal((await runPipeline(pipeline, { database })).ok, true)
  const original = await readFile(database)
  await assert.rejects(runPipeline(pipeline, { database, stateFile: database }), /conflicts with DuckDB/)
  assert.deepEqual(await readFile(database), original)
  await assert.rejects(
    runBackfill(pipeline, {
      database: join(root, 'manifest.json'),
      stateDir: root,
      startDate: '2025-01-01',
      endDate: '2025-01-02',
    }),
    /conflicts with DuckDB/,
  )
  assert.equal(existsSync(join(root, 'manifest.json')), false)
  const seed = definePipeline({
    name: 'seed',
    root,
    assets: [{ name: 'orders', type: 'duckdb.seed', parameters: { path: '{{ this }}.csv' } }],
  })
  const stateFile = join(root, 'orders.csv')
  await writeFile(stateFile, 'id\n1\n')
  await assert.rejects(runPipeline(seed, { stateFile }), /conflicts with seed file/)
  assert.equal(await readFile(stateFile, 'utf8'), 'id\n1\n')
})

test('resume verifies persisted relations and fingerprints rendered SQL includes', async (t) => {
  const root = await workspace(t)
  const database = join(root, 'store.db')
  const stateFile = join(root, 'checkpoint')
  const file = join(root, 'part.sql')
  await writeFile(file, 'select 1 as id')
  const pipeline = history(root, { sql: "{% include 'part.sql' %}" })
  assert.equal((await runPipeline(pipeline, { database, stateFile })).ok, true)
  const previous = await readFile(stateFile, 'utf8')
  await writeFile(file, 'select 2 as id')
  await assert.rejects(runPipeline(pipeline, { stateFile, resume: true }), /Completed asset history changed/)
  await writeFile(file, 'select 1 as id')
  const db = new DuckDBExecutor()
  try {
    await db.query('drop table history', database)
  } finally {
    await db.close()
  }
  await assert.rejects(runPipeline(pipeline, { stateFile, resume: true }), /Missing saved output/)
  assert.equal(await readFile(stateFile, 'utf8'), previous)
})

test('observer errors stop dispatch and keep successful concurrent work in the checkpoint', async (t) => {
  const root = await workspace(t)
  const stateFile = join(root, 'checkpoint')
  const pipeline = definePipeline({
    name: 'work',
    assets: ['a', 'b', 'c'].map((name) => ({ name, type: 'job' })),
  })
  const calls = []
  const executors = {
    job: ({ asset }) => {
      calls.push(asset.name)
    },
  }
  await assert.rejects(
    runPipeline(pipeline, {
      workers: 2,
      stateFile,
      executors,
      onAsset: () => {
        throw Error('observer disconnected')
      },
    }),
    /observer disconnected/,
  )
  assert.deepEqual(calls, ['a', 'b'])
  const result = await runPipeline(pipeline, { resume: true, stateFile, executors })
  assert.equal(result.ok, true)
  assert.deepEqual(calls, ['a', 'b', 'c'])
})

test('cancellation immediately after COMMIT never repeats the append on resume', async (t) => {
  const root = await workspace(t)
  const stateFile = join(root, 'checkpoint')
  const database = join(root, 'store.db')
  const controller = new AbortController()
  const duckdb = new DuckDBExecutor(async (path) => {
    const db = await DuckDBInstance.create(path)
    return {
      async connect() {
        const session = await db.connect()
        const run = session.run.bind(session)
        session.run = async (sql, ...args) => {
          const result = await run(sql, ...args)
          if (sql === 'COMMIT') controller.abort(new Error('stopped after commit'))
          return result
        }
        return session
      },
      closeSync: () => db.closeSync(),
    }
  })
  t.after(() => duckdb.close())
  const pipeline = history(root, { custom_checks: [{ name: 'warn', query: 'select 1', blocking: false }] })
  const first = await runPipeline(pipeline, { stateFile, duckdb, database, signal: controller.signal })
  assert.equal(first.ok, false)
  assert.equal(first.state[0].metrics.committed, true)
  assert.equal(first.state[0].tasks[1].status, 'skipped')
  assert.deepEqual(JSON.parse(await readFile(stateFile, 'utf8')).completed, ['history'])
  const resumed = await runPipeline(pipeline, { stateFile, duckdb, resume: true })
  assert.equal(resumed.ok, true)
  assert.equal(resumed.state[0].status, 'skipped')
  assert.deepEqual(await duckdb.query('select count(*) as n from history', database), [{ n: 1n }])
})

test('query cancellation releases its session and leaves the executor available', async (t) => {
  const db = new DuckDBExecutor()
  t.after(() => db.close())
  const reason = new Error('cancel query')
  await assert.rejects(db.query('select 1', undefined, AbortSignal.abort(reason)), /cancel query/)
  const controller = new AbortController()
  await db.query('select 1')
  const pending = db.query('select sum(sin(i)) from range(1000000000) t(i)', undefined, controller.signal)
  const timer = setTimeout(() => controller.abort(reason), 30)
  try {
    await assert.rejects(pending, /cancel query/)
  } finally {
    clearTimeout(timer)
  }
  assert.deepEqual(await db.query('select 2 as n'), [{ n: 2 }])
})
