import assert from 'node:assert/strict'
import { mkdtemp, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { explainPipeline } from '../dist/explain.js'
import { planPipeline } from '../dist/plan.js'
import { definePipeline, loadPipeline } from '../dist/project.js'

async function inspect(assets, options) {
  const pipeline = definePipeline({ name: 'shop', assets })
  return explainPipeline(pipeline, await planPipeline(pipeline, options))
}

const orders = { name: 'raw.orders', sql: 'SELECT 1 AS id, 42 AS cents', materialization: { type: 'table' } }

test('binds the real example and infers schemas across reordered SQL assets and selected CTEs', async () => {
  const example = await loadPipeline('examples/orders')
  assert.deepEqual(await explainPipeline(example, await planPipeline(example)), {
    checked: ['raw.orders', 'analytics.revenue', 'analytics.report'],
    warnings: [],
  })
  const source = {
    name: 'sales',
    sql: 'WITH a AS (SELECT id, cents::decimal(10,2) AS total FROM raw.orders) SELECT * FROM a',
  }
  const report = { name: 'report', sql: 'SELECT sum(total) AS amount FROM sales' }
  const result = await inspect(
    [report, source, orders, { name: 'unrelated', sql: 'SELECT bad_column FROM raw.orders' }],
    { target: 'report' },
  )
  assert.deepEqual(result, { checked: ['report'], warnings: [] })
  await assert.rejects(
    inspect([{ ...report, sql: 'SELECT sum(price) FROM sales' }, source, orders]),
    /report: .*price/,
  )
  await assert.rejects(
    inspect([{ ...report, sql: 'SELECT id FROM raw.ordres' }, orders]),
    /raw\.ordres.*raw\.orders/,
  )
  await assert.rejects(inspect([{ ...orders, columns: [{ name: 'typo' }] }]), /raw\.orders.*typo/)
})

test('custom checks and foreign keys bind against inferred table fields without running checks', async () => {
  const bad = {
    ...orders,
    custom_checks: [{ name: 'units positive', query: 'SELECT min(units) FROM raw.orders' }],
  }
  await assert.rejects(inspect([bad]), /raw\.orders \/ units positive.*units/)
  await assert.rejects(
    inspect([{ ...orders, custom_checks: [{ name: 'scalar', query: 'SELECT * FROM raw.orders' }] }]),
    /scalar.*single result column/,
  )
  const key = {
    name: 'customer',
    foreign_key: { table: 'customers', column: 'missing' },
    checks: [{ name: 'relationships' }],
  }
  await assert.rejects(
    inspect([
      { name: 'events', sql: 'SELECT 1 AS customer', columns: [key] },
      { name: 'customers', sql: 'SELECT 2 AS id' },
    ]),
    /relationships.*missing/,
  )
  const ok = await inspect([
    { ...orders, custom_checks: [{ name: 'count rows', query: 'SELECT * FROM raw.orders', count: 10 }] },
  ])
  assert.deepEqual(ok, { checked: ['raw.orders'], warnings: [] })
})

test('reports external inputs and binds downstreams from declarations, with separate databases', async () => {
  const external = {
    name: 'landing',
    sql: 'SELECT * FROM warehouse.source',
    columns: [{ name: 'id', type: 'BIGINT' }],
  }
  const result = await inspect([external, { name: 'report', sql: 'SELECT sum(id) FROM landing' }])
  assert.deepEqual(result.checked, ['report'])
  assert.match(result.warnings.join(' '), /landing.*warehouse\.source/)
  await assert.rejects(
    inspect([external, { name: 'report', sql: 'SELECT sum(quantity) FROM landing' }]),
    /quantity/,
  )
  const pipeline = definePipeline({
    name: 'apart',
    databases: { one: 'a.duckdb', two: 'b.duckdb' },
    assets: [
      { ...orders, connection: 'one' },
      { name: 'summary', connection: 'two', sql: 'SELECT * FROM raw.orders' },
    ],
  })
  const apart = await explainPipeline(pipeline, await planPipeline(pipeline))
  assert.deepEqual(apart.checked, ['raw.orders'])
  assert.match(apart.warnings.join(' '), /summary.*raw\.orders/)
})

test('binds initial and incremental branches using a typed empty target', async () => {
  const items = {
    name: 'items',
    materialization: { type: 'table', strategy: 'append' },
    sql: '{% if full_refresh %}SELECT 1 AS id{% else %}SELECT max(id)+1 AS id FROM items{% endif %}',
  }
  assert.deepEqual(await inspect([items]), { checked: ['items'], warnings: [] })
  await assert.rejects(
    inspect([{ ...items, sql: items.sql.replace('max(id)', 'max(not_a_column)') }]),
    /not_a_column/,
  )
})

test('never opens the configured warehouse, reads data files, runs a hook, or evaluates a query', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'bruin-explain-'))
  t.after(() => rm(root, { recursive: true, force: true }))
  const copy = `COPY (SELECT 1) TO '${join(root, 'danger.csv')}'`
  const pipeline = definePipeline({
    name: 'demo',
    root,
    databases: { 'duckdb-default': 'warehouse.duckdb' },
    assets: [
      { name: 'raw.script', sql: copy },
      {
        name: 'raw.seed',
        type: 'duckdb.seed',
        parameters: { path: 'missing.csv' },
        columns: [{ name: 'id', type: 'INTEGER' }],
      },
      { name: 'raw.scan', sql: "SELECT * FROM read_csv_auto('missing.csv')" },
      {
        name: 'raw.projection',
        sql: "SELECT error('must not evaluate') AS value",
        hooks: { pre: [{ query: copy }], post: [{ query: copy }] },
        custom_checks: [{ name: 'never run', query: "SELECT error('must not run')" }],
      },
    ],
  })
  const result = await explainPipeline(pipeline, await planPipeline(pipeline))
  assert.deepEqual(result.checked, ['raw.seed', 'raw.projection'])
  assert.match(result.warnings.join(' '), /raw\.script/)
  assert.match(result.warnings.join(' '), /raw\.scan.*external/)
  assert.deepEqual(await readdir(root), [])
})

test('a misspelled function fails binding and an unselected relation can still be suggested', async () => {
  await assert.rejects(inspect([{ name: 'summary', sql: 'SELECT * FROM ragne(3)' }]), /ragne/)
  await assert.rejects(
    inspect([{ name: 'summary', sql: 'SELECT * FROM raw.ordrs' }, orders], { target: 'summary' }),
    /raw\.ordrs.*raw\.orders/,
  )
})
