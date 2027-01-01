import { strict as assert } from 'node:assert'
import { mkdtemp, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import {
  createRunWindow,
  definePipeline,
  lineage,
  nextRun,
  partitions,
  planPipeline,
  renderAsset,
  validatePipeline,
} from '../dist/index.js'

const now = () => new Date('2024-03-01T04:05:06.078Z')
const flow = (assets, extra) => definePipeline({ name: 'daily', assets, ...extra })
const foo = { name: 'foo', sql: 'select 1' }
const table = { type: 'table' }

test('windows default to yesterday UTC, preserve microseconds and reject invalid calendar values', () => {
  const pipeline = flow([foo])
  assert.deepEqual(createRunWindow(pipeline, { now, runId: 'abc' }), {
    start: '2024-02-29T00:00:00.000000Z',
    end: '2024-02-29T23:59:59.999999Z',
    execution: '2024-03-01T04:05:06.078000Z',
    runId: 'abc',
    variables: {},
    fullRefresh: false,
  })
  const window = createRunWindow(pipeline, {
    startDate: '2024-03-01 02:00:00.012345+02:00',
    endDate: '2024-03-01',
  })
  assert.equal(window.start, '2024-03-01T00:00:00.012345Z')
  assert.equal(window.end, '2024-03-01T23:59:59.999999Z')
  for (const startDate of ['2024-02-31', '2024-01-03T08:00:00.0000001Z', 'bad-date', '2024-03-02']) {
    assert.throws(() => createRunWindow(pipeline, { startDate, endDate: '2024-03-01' }))
  }
  assert.equal(nextRun('daily', now()).toISOString(), '2024-03-02T00:00:00.000Z')
  assert.equal(nextRun('15 4 * * *', now()).toISOString(), '2024-03-01T04:15:00.000Z')
})

test('calendar backfills align boundaries, handle DST and clip inclusive end dates', () => {
  const range = { startDate: '2024-03-30', endDate: '2024-04-01', timezone: 'Europe/Berlin' }
  const days = [...partitions(range)]
  assert.equal(days.length, 3)
  assert.deepEqual(days[1], {
    startDate: '2024-03-30T23:00:00.000000Z',
    endDate: '2024-03-31T21:59:59.999999Z',
  })
  assert.equal([...partitions({ ...range, partition: 'hourly' })].length, 71)
  assert.equal(
    [...partitions({ ...range, startDate: '2024-10-27', endDate: '2024-10-27', partition: 'hourly' })].length,
    25,
  )
  assert.equal(
    [...partitions({ startDate: '2024-01-01', endDate: '2024-01-02T00:00:00Z', partition: '90m' })].length,
    16,
  )
  assert.equal(
    [...partitions({ startDate: '2024-01-31', endDate: '2024-02-03', partition: 'monthly' })][1].startDate,
    '2024-02-01T00:00:00.000000Z',
  )
  for (const partition of ['0m', '-1h', 'bad']) assert.throws(() => [...partitions({ ...range, partition })])
})

test('strict Jinja renders macros, built-ins, date filters, variables and nested metadata', async () => {
  const a = {
    name: 'report',
    type: 'custom',
    enabled: '{{ var.active }}',
    parameters: {
      x: [
        '{{ start_timestamp | add_seconds(-1) }}',
        "{{ start_date | truncate_month | date_format('%Y%m%d') }}",
      ],
    },
    sql: '{{ pipeline }} {{ this }} {{ run_id }} {{ execution_date_nodash }} {{ tags(var.list) }}',
    hooks: { pre: [{ query: 'select {{ var.list | length }}' }] },
    custom_checks: [{ name: 'zero', query: 'select count(*) from {{ this }}' }],
  }
  const pipeline = flow([a], {
    macros: '{% macro tags(xs) %}{% for x in xs %}{{ x }}{% endfor %}{% endmacro %}',
    variables: {
      active: { type: 'boolean', default: false },
      list: { type: 'array', items: { type: 'integer', minimum: 1 }, default: [1, 2] },
    },
  })
  const opts = { now, runId: 'abc', variables: { active: true, list: [4, 7] } }
  const {
    steps: [{ asset }],
  } = await planPipeline(pipeline, opts)
  assert.equal(asset.sql, 'daily report abc 20240301 47')
  assert.equal(asset.enabled, true)
  assert.deepEqual(asset.parameters.x, ['2024-02-28T23:59:59.000000Z', '20240201'])
  assert.equal(asset.hooks.pre[0].query, 'select 2')
  assert.equal(asset.custom_checks[0].query, 'select count(*) from report')
  assert.equal(pipeline.assets[0].enabled, '{{ var.active }}')
  for (const variables of [{ active: 1 }, { list: [0] }, { x: true }])
    await assert.rejects(planPipeline(pipeline, { variables }), /variable/)
  assert.throws(
    () => renderAsset(pipeline, { ...asset, sql: '{{ missing }}' }, createRunWindow(pipeline)),
    /template error/,
  )
})

test('template includes are scoped to regular files beneath the project root', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'bruin-templates-'))
  t.after(() => rm(root, { recursive: true, force: true }))
  await writeFile(join(root, 'part.sql'), 'select 1')
  await symlink('part.sql', join(root, 'link.sql'))
  const render = async (path) =>
    (await planPipeline(flow([{ ...foo, sql: "{% include '" + path + "' %}" }], { root }))).steps[0].asset.sql
  assert.equal(await render('part.sql'), 'select 1')
  await assert.rejects(render('link.sql'), /template error/)
  await assert.rejects(render('../part.sql'), /template error/)
})

test('DuckDB parser infers dependencies from scoped joins, subqueries and first-run branches', async () => {
  const pipeline = flow(
    [
      {
        name: 'out',
        sql: 'WITH foo AS (SELECT * FROM "Raw"."USERS") SELECT * FROM foo JOIN items USING(id) WHERE id IN (SELECT id FROM filter_ids)',
      },
      {
        name: 'delta',
        sql: 'SELECT * FROM {% if full_refresh %}items{% else %}out{% endif %}',
        materialization: { ...table, strategy: 'append' },
      },
      foo,
      { name: 'items', sql: 'select 1 id' },
      { name: 'raw.users', sql: 'select 2 id' },
      { name: 'filter_ids', sql: 'select 3 id' },
      { name: 'optout', sql: 'select * from out', depends: [] },
      { name: 'unrelated', sql: 'select * from out', connection: 'other' },
      {
        name: 'rec',
        sql: 'with recursive foo(k) as (select 1 union all select k+1 from foo where k<2) select * from foo',
      },
    ],
    { databases: { 'duckdb-default': ':memory:', other: ':memory:' } },
  )
  const plan = await planPipeline(pipeline)
  const deps = Object.fromEntries(plan.steps.map((s) => [s.asset.name, s.depends]))
  assert.deepEqual(deps.out.sort(), ['filter_ids', 'items', 'raw.users'])
  assert.deepEqual(deps.delta, ['out', 'items'])
  for (const name of ['optout', 'unrelated', 'rec']) assert.deepEqual(deps[name], [])
  assert.deepEqual(
    (await planPipeline(pipeline, { inferDependencies: false })).steps.flatMap((s) => s.depends),
    [],
  )
})

test('ordered graph supports bounded expansion, lineage, unions, intersections and exclusions', async () => {
  const pipeline = flow([
    {
      name: 'sink',
      type: 'noop',
      tags: ['mart'],
      depends: ['b', 'c', { asset: 'note', mode: 'symbolic' }, { uri: 's3://lake/files' }],
    },
    { name: 'note', type: 'noop' },
    { name: 'b', type: 'noop', depends: ['a'], file: 'assets/clean/b.sql', tags: ['clean'] },
    { name: 'c', type: 'noop', tags: ['clean'] },
    { name: 'a', type: 'noop', tags: ['raw'] },
  ])
  const selected = async (options) =>
    (await planPipeline(pipeline, options)).steps
      .filter((s) => s.selected)
      .map((s) => s.asset.name)
      .sort()
  assert.deepEqual(await selected({ selector: '1+sink' }), ['b', 'c', 'sink'])
  assert.deepEqual(await selected({ selector: '+sink' }), ['a', 'b', 'c', 'sink'])
  assert.deepEqual(await selected({ selector: 'a+1' }), ['a', 'b'])
  assert.deepEqual(await selected({ selector: '@b' }), ['a', 'b', 'c', 'sink'])
  assert.deepEqual(await selected({ selector: 'tag:clean,path:assets/clean fqn:n*' }), ['b', 'note'])
  assert.deepEqual(await selected({ selector: 'file:b.sql' }), ['b'])
  assert.deepEqual(await selected({ tags: ['raw'], downstream: true, excludeTags: ['clean'] }), ['a', 'sink'])
  const plan = await planPipeline(pipeline)
  assert.deepEqual(lineage(plan, 'sink', true).upstream.sort(), ['a', 'b', 'c', 'note', 's3://lake/files'])
  assert.deepEqual(lineage(plan, 'note').downstream, ['sink'])
  for (const selector of ['missing', 'other:b', '', 'a,,b']) await assert.rejects(selected({ selector }))
  await assert.rejects(selected({ selector: 'b', target: 'c' }), /syntax/)
})

test('validation catches cycles, broken references and bad SQL before execution', async () => {
  const validate = (...assets) => validatePipeline(flow(assets))
  await assert.rejects(validate({ ...foo, depends: ['missing'] }), /missing dependency/)
  await assert.rejects(
    validate({ ...foo, depends: ['bar'] }, { ...foo, name: 'bar', depends: ['foo'] }),
    /foo -> bar -> foo/,
  )
  await assert.rejects(validate({ ...foo, sql: 'SELECT * FROM' }), /Parser Error/)
  await assert.rejects(validate({ ...foo, sql: 'SELECT 1; SELECT 2', materialization: table }), /single SQL/)
  await assert.rejects(validate({ ...foo, connection: 'missing' }), /Unknown DuckDB connection/)
  await assert.rejects(
    validate({
      ...foo,
      columns: [
        { name: 'id', foreign_key: { table: 'missing', column: 'id' }, checks: [{ name: 'relationships' }] },
      ],
    }),
    /another pipeline asset/,
  )
})

test('a same-connection ingestion waits for its table and validation checks the source', async () => {
  const ingestr = {
    name: 'copied',
    type: 'ingestr',
    parameters: { source_connection: 'duckdb-default', source_table: 'foo', destination: 'duckdb' },
  }
  const pipeline = flow([ingestr, { ...foo, materialization: table }])
  assert.deepEqual(
    (await planPipeline(pipeline)).steps.map((s) => s.asset.name),
    ['foo', 'copied'],
  )
  pipeline.assets[0].parameters.source_connection = 'unknown'
  await assert.rejects(validatePipeline(pipeline), /Unknown local ingestr source/)
})
