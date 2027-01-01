import assert from 'node:assert/strict'
import { spawn, spawnSync } from 'node:child_process'
import { once } from 'node:events'
import { existsSync } from 'node:fs'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import test from 'node:test'
import { assertValidOpenLineageEvent } from 'openlineage'
import { definePipeline, planPipeline } from '../dist/index.js'
import { workspace } from './optional.mjs'

const cli = fileURLToPath(new URL('../dist/cli.js', import.meta.url))
function invoke(args, status = 0, env = {}) {
  const clean = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith('BRUIN_')))
  const result = spawnSync(process.execPath, [cli, ...args, '-o', 'json'], {
    encoding: 'utf8',
    timeout: 30000,
    env: { ...clean, ...env },
  })
  assert.equal(
    result.status,
    status,
    JSON.stringify({ args, stderr: result.stderr, stdout: result.stdout, error: result.error }),
  )
  return JSON.parse(result.stdout)
}

test('init, render, dry-run, selected runs, queries, typed overrides, lineage and resume work from another directory', async (t) => {
  const root = await workspace(t)
  const project = join(root, 'shop')
  invoke(['init', 'duckdb', project])
  assert.match(invoke(['init', 'duckdb', project], 1).error, /empty folder/)
  const path = join(project, 'assets', 'revenue.sql')
  assert.equal(invoke(['validate', project]).checked.length, 3)
  const sql = invoke(['render', path, '--var', 'minimum_cents=500', '--raw-query'])[0].sql
  assert.match(sql, /cents >= 500/)
  assert.doesNotMatch(sql, /CREATE OR REPLACE/)
  const dry = invoke(['run', project, '--dry-run', '--selector', '+analytics.report'])
  assert.deepEqual(
    dry.steps.map((s) => s.name),
    ['raw.orders', 'analytics.revenue', 'analytics.report'],
  )
  assert.equal(existsSync(join(project, 'orders.duckdb')), false)
  assert.equal(existsSync(join(project, 'logs')), false)
  const events = join(root, 'events.jsonl')
  const result = invoke(['run', project, '--openlineage', events], 0, {
    BRUIN_VARS: '{"minimum_cents":400}',
    BRUIN_RUN_ID: 'latest',
  })
  assert.equal(result.ok, true)
  assert.equal(result.summary.column_test.succeeded, 7)
  const lines = (await readFile(events, 'utf8'))
    .trim()
    .split('\n')
    .map((line) => JSON.parse(line))
  for (const event of lines) assertValidOpenLineageEvent(event)
  assert.equal(lines.at(-1).eventType, 'COMPLETE')
  assert.deepEqual(invoke(['query', project, '-q', 'select city,revenue_cents from analytics.report']), [
    { city: 'Berlin', revenue_cents: '1250' },
  ])
  const resumed = invoke(['run', project, '--continue'])
  assert.equal(resumed.run_id, 'latest')
  assert.equal(resumed.summary.main.skipped, 3)
  const line = invoke(['lineage', path, '--full'])[0]
  assert.deepEqual(line, {
    name: 'analytics.revenue',
    upstream: ['raw.orders'],
    downstream: ['analytics.report'],
  })
  assert.match(invoke(['run', project, '--var', 'minimum_cents=-5'], 1).error, /minimum_cents/)
  assert.match(invoke(['run', project, '--workers', '0'], 1).error, /positive integer/)
  assert.match(invoke(['run', project, '--partition', 'daily'], 1).error, /backfill/)
  assert.match(invoke(['run', project, '--target', 'missing'], 1).error, /Unknown target/)
  assert.match(invoke(['run', project, '--foo'], 1).error, /Unknown option/)
})

test('empty shell arguments and incompatible dry runs fail before writing anything', async (t) => {
  const project = join(await workspace(t), 'shop')
  assert.match(invoke(['init', project, '--dry-run'], 1).error, /dry-run/)
  assert.equal(existsSync(project), false)
  invoke(['init', project])
  assert.match(invoke(['run', project, '--target', ''], 1).error, /non-empty --target/)
  assert.match(invoke(['run', '--asset', '  '], 1).error, /non-empty path/)
  assert.match(invoke(['run', project, '--continue', '--dry-run'], 1).error, /--continue with --dry-run/)
  assert.match(invoke(['backfill', project, '--continue='], 1).error, /non-empty backfill ID/)
  assert.equal(existsSync(join(project, 'orders.duckdb')), false)
  assert.equal(existsSync(join(project, 'logs')), false)
  const pipeline = definePipeline({ name: 'test', assets: [{ name: 'single', type: 'noop' }] })
  await assert.rejects(planPipeline(pipeline, { target: '' }), /non-empty/)
})

test('unit tests honor graph and tag selection and fail on unknown selectors', async (t) => {
  const root = await workspace(t)
  invoke(['init', root])
  const suite = (...args) => invoke(['unit-test', root, ...args]).tests.map((item) => item.asset)
  assert.deepEqual(suite('--selector', 'analytics.report'), [])
  assert.deepEqual(suite('--selector', '+analytics.report'), ['analytics.revenue'])
  assert.deepEqual(suite('--target', 'raw.orders', '--downstream'), ['analytics.revenue'])
  assert.deepEqual(suite('--exclude-tag', 'finance'), [])
  assert.match(invoke(['unit-test', root, '--selector', 'missing'], 1).error, /No assets matched/)
  assert.match(invoke(['query', root, '-q', 'SELECT 1', '--tag', 'finance'], 1).error, /--tag applies/)
})

test('SIGINT interrupts an active DuckDB query', { skip: process.platform === 'win32' }, async (t) => {
  const root = await workspace(t)
  invoke(['init', root])
  const database = join(root, 'query.db')
  const sql = 'SELECT sum(hash(i)) FROM range(1000000000000) t(i)'
  const child = spawn(process.execPath, [cli, 'query', root, '--database', database, '-q', sql, '--json'], {
    timeout: 15000,
    killSignal: 'SIGKILL',
    env: { ...process.env, BRUIN_VARS: '{}' },
  })
  const closed = once(child, 'close')
  let output = ''
  child.stdout.setEncoding('utf8').on('data', (data) => (output += data))
  // Wait for DuckDB to open the file so startup time does not affect signal delivery.
  while (!existsSync(database) && child.exitCode === null && child.signalCode === null) await delay(20)
  child.kill('SIGINT')
  assert.deepEqual(await closed, [1, null], output)
  assert.match(JSON.parse(output).error, /SIGINT/)
})

test('lineage and report files cannot overwrite the database, checkpoints or each other', async (t) => {
  const root = await workspace(t)
  invoke(['init', root])
  const dir = join(root, 'logs', 'runs', 'orders')
  const database = join(root, 'orders.duckdb')
  for (const output of [database, join(dir, '.latest.json'), join(dir, 'sales.json')]) {
    const response = invoke(['run', root, '--openlineage', output], 1, { BRUIN_RUN_ID: 'sales' })
    assert.match(response.error, /Output path.*conflicts/)
  }
  assert.equal(existsSync(database), false)
  assert.equal(existsSync(join(dir, '.latest.json')), false)
  const override = join(root, 'custom.db')
  invoke(['run', root, '--database', override])
  const previous = await readFile(override)
  const resumed = invoke(['run', root, '--continue', '--openlineage', override], 1)
  assert.match(resumed.error, /conflicts with DuckDB/)
  assert.deepEqual(await readFile(override), previous)
})

test('repository discovery validates and runs unit tests for multiple pipelines', async (t) => {
  const root = await workspace(t)
  for (const name of ['shop1', 'shop2']) invoke(['init', join(root, name)])
  assert.equal(invoke(['validate', root]).pipelines.length, 2)
  assert.equal(invoke(['unit-test', root, '--engine', 'duckdb']).tests.length, 2)
  const file = join(root, 'shop2', 'assets', 'report.sql')
  await writeFile(file, (await readFile(file, 'utf8')).replace('SELECT city', 'SELECT misspelled'))
  assert.match(invoke(['validate', root], 1).error, /misspelled/)
  assert.equal(invoke(['validate', root, '--fast']).valid, true)
})

test('backfill covers every date once and dry-run inspection preserves results', async (t) => {
  const root = await workspace(t)
  await mkdir(join(root, 'assets'))
  await writeFile(join(root, 'pipeline.yml'), 'name: history\ndefault:\n  type: duckdb.sql\n')
  await writeFile(
    join(root, 'assets', 'days.sql'),
    `/* @bruin
materialization: {type: table, strategy: append}
@bruin */
select '{{ start_date }}' as dt`,
  )
  const db = join(root, 'orders.db')
  const result = invoke([
    'backfill',
    root,
    '--database',
    db,
    '--start-date',
    '2024-02-28',
    '--end-date',
    '2024-03-01',
  ])
  assert.equal(result.summary.succeeded, 3)
  for (const flags of [['--dry-run'], []])
    assert.equal(invoke(['backfill', root, '--continue', result.backfill_id, ...flags]).summary.skipped, 3)
  assert.equal(
    invoke(['--json', 'backfill', root, '--continue', result.backfill_id, '--dry-run']).summary.skipped,
    3,
  )
  assert.deepEqual(
    invoke(['query', root, '--database', db, '-q', 'select * from days order by dt']).map((r) => r.dt),
    ['2024-02-28', '2024-02-29', '2024-03-01'],
  )
})

test('executor module receives rendered parameters and the CLI returns nonzero on blocked publication', async (t) => {
  const root = await workspace(t)
  await mkdir(join(root, 'assets'))
  await writeFile(join(root, 'pipeline.yml'), 'name: input\n')
  await writeFile(
    join(root, 'assets', 'import.asset.yml'),
    "name: raw\ntype: connector\nparameters: {file: '{{ start_date }}'}\n",
  )
  await writeFile(join(root, 'assets', 'end.asset.yml'), 'name: publish\ntype: noop\ndepends: [raw]\n')
  const file = join(root, 'connector.mjs')
  await writeFile(
    file,
    'export default {connector: ({asset})=>{throw Error("Read failed on "+asset.parameters.file)}}',
  )
  const result = invoke(
    ['run', root, '--executors', file, '--start-date', '2024-04-04', '--end-date', '2024-04-04'],
    1,
  )
  assert.equal(result.state[0].error, 'Read failed on 2024-04-04')
  assert.equal(result.state[1].status, 'upstream_failed')
})
