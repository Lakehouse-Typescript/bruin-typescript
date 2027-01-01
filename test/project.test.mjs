import { strict as assert } from 'node:assert'
import { mkdir, mkdtemp, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import test from 'node:test'
import { definePipeline, loadPipeline } from '../dist/index.js'

async function fixture(t, files) {
  const root = await mkdtemp(join(tmpdir(), 'bruin-project-'))
  t.after(() => rm(root, { recursive: true, force: true }))
  for (const [path, content] of Object.entries(files)) {
    const file = join(root, path)
    await mkdir(dirname(file), { recursive: true })
    await writeFile(file, content)
  }
  return root
}

test('loads a project from a nested asset, applying its environment and pipeline defaults', async (t) => {
  const root = await fixture(t, {
    '.bruin.yml': `
default_environment: local
environments:
  local:
    connections:
      duckdb:
        - name: analytics
          path: ./data/local.duckdb
  ci:
    connections:
      duckdb: [{name: analytics, path: ':memory:'}]
`,
    'flows/sales/pipeline.yaml': `
name: sales
schedule: daily
start_date: 2024-02-29
default_connections: {duckdb: analytics}
default:
  type: duckdb.sql
  tags: [inherited, sales]
  parameters: {locale: en, precision: 4}
  meta: {owner: team}
  retries: 2
  hooks:
    pre: [{query: SELECT 1}]
    post: [{query: SELECT 2}]
variables:
  start_month: {type: integer, default: 10}
`,
    'flows/sales/assets/a/orders.asset.yml': 'type: duckdb.seed\nparameters: {path: orders.csv}',
    'flows/sales/assets/a/orders.csv': 'id\n1\n',
    'flows/sales/assets/z/revenue.sql': `\uFEFF\r\n/*@bruin\r\n
description: Order revenue
materialization: {type: TABLE, strategy: APPEND}
depends: a.orders
tags: [finance, sales]
parameters: {precision: 2}
retries: 0
hooks:
  pre: [{query: SELECT 3}]
@bruin*/
SELECT {{ total('id') }} FROM a.orders
`,
    'flows/sales/assets/helpers.sql': 'SELECT 1',
    'flows/sales/assets/conf.yml': 'ignored: yes',
    'flows/sales/assets/.scratch/x.sql': '-- @bruin.name: shadow\nSELECT 1',
    'flows/sales/macros/finance/helpers.sql': '{% macro total(col) %}SUM({{ col }}){% endmacro %}',
    'flows/sales/macros/README.md': 'ignored',
  })
  const folder = join(root, 'flows/sales')
  const file = join(folder, 'assets/z/revenue.sql')
  await symlink(folder, join(folder, 'assets/cycle'), 'dir')
  const pipeline = await loadPipeline(file)
  assert.equal(pipeline.target, 'z.revenue')
  assert.equal(pipeline.root, folder)
  assert.equal(pipeline.environment, 'local')
  assert.deepEqual(pipeline.databases, { analytics: join(root, 'data/local.duckdb') })
  assert.equal(pipeline.variables.start_month.default, 10)
  assert.equal(pipeline.macros, '{% macro total(col) %}SUM({{ col }}){% endmacro %}')
  assert.deepEqual(
    pipeline.assets.map((a) => a.name),
    ['a.orders', 'z.revenue'],
  )
  const [seed, revenue] = pipeline.assets
  assert.equal(seed.type, 'duckdb.seed')
  assert.equal(seed.parameters.path, 'orders.csv')
  assert.equal(seed.hooks, undefined)
  assert.equal(seed.retries, 2)
  assert.equal(revenue.description, 'Order revenue')
  assert.equal(revenue.file, file)
  assert.equal(revenue.type, 'duckdb.sql')
  assert.equal(revenue.connection, 'analytics')
  assert.deepEqual(revenue.materialization, { type: 'table', strategy: 'append' })
  assert.equal(revenue.sql, "SELECT {{ total('id') }} FROM a.orders")
  assert.equal(revenue.retries, 0)
  assert.deepEqual(revenue.tags, ['finance', 'sales', 'inherited'])
  assert.deepEqual(revenue.parameters, { locale: 'en', precision: 2 })
  assert.deepEqual(revenue.meta, { owner: 'team' })
  assert.deepEqual(revenue.hooks, { pre: [{ query: 'SELECT 3' }], post: [{ query: 'SELECT 2' }] })
  assert.deepEqual(revenue.depends, ['a.orders'])
  const ci = await loadPipeline(join(folder, 'pipeline.yaml'), { environment: 'ci' })
  assert.equal(ci.target, undefined)
  assert.deepEqual(ci.databases, { analytics: ':memory:' })
  await assert.rejects(loadPipeline(folder, { environment: 'missing' }), /Unknown environment "missing"/)
  await assert.rejects(loadPipeline(join(folder, 'assets/helpers.sql')), /not a Bruin asset/)
})

test('loads annotated script files and inline keys while ignoring helper modules', async (t) => {
  const root = await fixture(t, {
    'pipeline.yml': 'id: legacy\ndefault: {type: duckdb.sql}',
    'assets/a.py': '""" @bruin\nname: ingest\n@bruin """\nprint(1)',
    'assets/b.ts': '/* @bruin\ndepends: {asset: ingest, mode: full}\n@bruin */\nexport {}',
    'assets/c.mjs': '// @bruin.depends: b\nconsole.log(1)',
    'assets/d.sh': '#!/bin/sh\n# @bruin.name: report\n# @bruin.secrets: X:Y, Z\necho hello',
    'assets/e.R': '# @bruin.enabled: false\nprint(1)',
    'assets/lib.py': 'def helper():\n    return 1',
    'assets/f.sql': `-- @bruin.name: report.daily
-- @bruin.depends: b, c
-- @bruin.columns.id.type: INTEGER
-- @bruin.columns.id.primary_key: true
-- @bruin.columns.id.checks: not_null, unique
-- @bruin.materialization.type: table
-- @bruin.parameters.note: a:b
-- Keep this comment
select 1 as id
`,
    'tasks/g.task.yaml': 'type: pg.sql\nsql: SELECT 2',
  })
  const { name, assets } = await loadPipeline(root)
  assert.equal(name, 'legacy')
  assert.deepEqual(
    assets.map((a) => a.type),
    ['python', 'typescript', 'javascript', 'bash', 'r', 'duckdb.sql', 'pg.sql'],
  )
  assert.deepEqual(assets[1].depends, ['ingest'])
  assert.deepEqual(assets[2].depends, ['b'])
  assert.deepEqual(assets[3].secrets, [
    { key: 'X', inject_as: 'Y' },
    { key: 'Z', inject_as: undefined },
  ])
  assert.equal(assets[4].enabled, false)
  const sql = assets[5]
  assert.equal(sql.name, 'report.daily')
  assert.equal(sql.sql, '-- Keep this comment\nselect 1 as id')
  assert.deepEqual(sql.depends, ['b', 'c'])
  assert.deepEqual(sql.columns, [
    { name: 'id', type: 'INTEGER', primary_key: true, checks: [{ name: 'not_null' }, { name: 'unique' }] },
  ])
  assert.deepEqual(sql.materialization, { type: 'table' })
  assert.deepEqual(sql.parameters, { note: 'a:b' })
  assert.equal(assets[6].connection, 'postgres-default')
})

test('normalizes dependency modes and preserves explicit opt-out from SQL inference', () => {
  const input = {
    name: 'flow',
    root: 'data',
    retries: 5,
    databases: { memory: ':memory:', local: 'local.db' },
    assets: [
      { name: 'seed', type: 'duckdb.seed', parameters: { path: 'orders.csv' } },
      { name: 'upstream', sql: 'SELECT 1', depends: [] },
      {
        name: 'rollup',
        sql: 'SELECT 1',
        connection: 'local',
        depends: [
          'seed',
          { asset: 'seed', mode: 'last' },
          { asset: 'upstream', mode: 'symbolic' },
          { uri: 'warehouse://data/region' },
        ],
      },
    ],
  }
  const original = structuredClone(input)
  const pipeline = definePipeline(input)
  assert.deepEqual(pipeline.databases, { memory: ':memory:', local: resolve('data/local.db') })
  const [seed, upstream, rollup] = pipeline.assets
  assert.equal(seed.depends, undefined)
  assert.deepEqual(upstream.depends, [])
  assert.equal(upstream.type, 'duckdb.sql')
  assert.equal(upstream.connection, 'duckdb-default')
  assert.equal(rollup.retries, 5)
  assert.equal(rollup.connection, 'local')
  assert.deepEqual(rollup.depends, ['seed'])
  assert.deepEqual(rollup.symbolic, ['upstream'])
  assert.deepEqual(rollup.uris, ['warehouse://data/region'])
  seed.parameters.path = 'changed'
  assert.deepEqual(input, original)
})

test('merges defaults by column and check name while preserving explicit zero and false', () => {
  const {
    assets: [asset],
  } = definePipeline({
    name: 'flow',
    default: {
      columns: [
        { name: 'id', type: 'integer', checks: [{ name: 'unique', retries: 3 }, { name: 'not_null' }] },
        { name: 'units' },
      ],
      custom_checks: [{ name: 'enough', query: 'SELECT 0', blocking: true, value: 3 }],
      depends: ['seed'],
      full_refresh_restricted: true,
    },
    assets: [
      {
        name: 'result',
        sql: 'SELECT 1 as id, 2 as units',
        depends: [],
        full_refresh_restricted: false,
        columns: [{ name: 'ID', checks: [{ name: 'unique', retries: 0 }] }],
        custom_checks: [{ name: 'enough', value: 0, blocking: false }],
      },
    ],
  })
  assert.deepEqual(asset.depends, ['seed'])
  assert.deepEqual(asset.columns, [
    { name: 'ID', type: 'integer', checks: [{ name: 'unique', retries: 0 }, { name: 'not_null' }] },
    { name: 'units', checks: [] },
  ])
  assert.equal(asset.full_refresh_restricted, false)
  assert.deepEqual(asset.custom_checks, [{ name: 'enough', query: 'SELECT 0', blocking: false, value: 0 }])
})

test('reports malformed declarations with precise field names', () => {
  const source = { name: 'orders', sql: 'SELECT 1' }
  const from = (values) => definePipeline({ name: 'flow', assets: [{ ...source, ...values }] })
  for (const [values, message] of [
    [{ depends: [{ asset: 'x', uri: 'y' }] }, /either asset or uri/],
    [{ depends: [{ asset: 'x', mode: 'later' }] }, /Invalid depends mode/],
    [{ depends: [null] }, /depends entry/],
    [{ retries: -2 }, /orders: retries/],
    [{ hooks: { pre: [{ query: false }] } }, /hooks.pre.query/],
    [{ tags: 'sales' }, /tags must be an array/],
    [{ parameters: 'abc' }, /parameters must be a mapping/],
    [{ enabled: 'maybe' }, /enabled must be a boolean/],
    [{ sql: '  ' }, /require a query/],
    [{ columns: [{ name: 'id' }, { name: 'ID' }] }, /duplicate name/],
    [{ columns: [{ name: 'id', checks: [{ name: 'unique', blocking: 'false' }] }] }, /unique.blocking/],
    [{ columns: [{ name: 'id', checks: [''] }] }, /checks\[0\].name/],
    [{ columns: [{ name: 'id', foreign_key: { table: 'external' } }] }, /foreign_key.column/],
    [{ custom_checks: [{ name: 'custom' }] }, /custom_checks.custom.query/],
  ])
    assert.throws(() => from(values), message)
  for (const [values, message] of [
    [{ variables: { x: { type: 'string' } } }, /variables.x requires a default/],
    [{ max_active_steps: 0 }, /max_active_steps/],
    [{ default_connections: { duckdb: false } }, /default_connections.duckdb/],
    [{ start_date: '2023-02-29' }, /valid YYYY-MM-DD/],
    [{ default: { file: 'wrong.sql' } }, /default.file/],
    [{ databases: { bad: true } }, /databases.bad/],
  ])
    assert.throws(() => definePipeline({ name: 'flow', assets: [source], ...values }), message)
})

test('points to source coordinates for invalid embedded YAML and unterminated blocks', async (t) => {
  const root = await fixture(t, {
    'pipeline.yml': 'name: broken',
    'assets/x.sql': '\n/* @bruin\nname: one\nname: two\n@bruin */\nSELECT 1',
  })
  await assert.rejects(loadPipeline(root), /x\.sql:4:1: Map keys must be unique/)
  await writeFile(join(root, 'assets/x.sql'), '/* @bruin\nname: unfinished')
  await assert.rejects(loadPipeline(root), /x\.sql:1: Missing closing @bruin/)
})

test('resolves connection paths against explicit config files and rejects ambiguous destinations', async (t) => {
  const root = await fixture(t, {
    'pipeline.yml': 'name: sales',
    'assets/x.sql': '-- @bruin.name: revenue\nSELECT 1',
    'config/local.yml':
      'environments: {default: {connections: {duckdb: [{name: duckdb-default, path: warehouse.db}]}}}',
  })
  const configFile = join(root, 'config/local.yml')
  const pipeline = await loadPipeline(root, { configFile })
  assert.deepEqual(pipeline.databases, { 'duckdb-default': join(root, 'config/warehouse.db') })
  for (const [entry, message] of [
    ['[{name: db, path: one}, {name: db, path: two}]', /Duplicate connection/],
    ['[{name: db}]', /duckdb\[0\].path/],
    ['[{name: db, path: foo.db, read_only: true}]', /read_only/],
    ['broken', /connections.duckdb must be an array/],
  ]) {
    await writeFile(configFile, `environments: {default: {connections: {duckdb: ${entry}}}}`)
    await assert.rejects(loadPipeline(root, { configFile }), message)
  }
  await writeFile(configFile, 'environments: {default: {schema_prefix: shadow_}}')
  await assert.rejects(loadPipeline(root, { configFile }), /schema_prefix/)
  await writeFile(configFile, 'environments:\n  default: {password: [example-sensitive-value}\n')
  await assert.rejects(
    loadPipeline(root, { configFile }),
    (error) => !error.message.includes('example-sensitive-value') && error.message.includes('local.yml:'),
  )
})

test('rejects duplicate names before planning or execution', () => {
  assert.throws(
    () =>
      definePipeline({
        name: 'flow',
        assets: [
          { name: 'raw.orders', sql: 'SELECT 1' },
          { name: 'Raw.ORDERS', sql: 'SELECT 2' },
        ],
      }),
    /Duplicate asset name: Raw.ORDERS/,
  )
})
