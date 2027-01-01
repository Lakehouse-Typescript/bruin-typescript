import assert from 'node:assert/strict'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { DuckDBExecutor, materializeSQL, validateSQLAsset } from '../dist/duckdb.js'
import { definePipeline } from '../dist/project.js'
import { renderAsset } from '../dist/render.js'

const window = {
  start: '2025-01-01T00:00:00.000000Z',
  end: '2025-01-02T23:59:59.999999Z',
  execution: '2025-01-03T00:00:00.000000Z',
  fullRefresh: false,
  runId: 'demo',
  variables: {},
}

function sqlAsset(overrides = {}, options = {}) {
  const pipeline = definePipeline({
    name: 'shop',
    assets: [
      {
        type: 'duckdb.sql',
        name: 'raw.items',
        sql: 'SELECT 1 AS id',
        materialization: { type: 'table' },
        ...overrides,
      },
    ],
  })
  const render = (fullRefresh) => renderAsset(pipeline, pipeline.assets[0], { ...window, fullRefresh })
  return {
    pipeline,
    window,
    asset: render(options.window?.fullRefresh ?? false),
    render,
    database: ':memory:',
    signal: new AbortController().signal,
    attempt: 1,
    ...options,
  }
}

function executor(t) {
  const db = new DuckDBExecutor()
  t.after(() => db.close())
  return db
}

test('SQL hooks, raw scripts and views share durable tables but keep temporary state local', async (t) => {
  const db = executor(t)
  const dir = await mkdtemp(join(tmpdir(), 'bruin-seed-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const database = join(dir, 'shop.duckdb')
  await writeFile(join(dir, "it's.csv"), 'id,city\n001,Paris\n002,Oslo\n')
  await db.execute(
    sqlAsset(
      {
        type: 'duckdb.seed',
        parameters: { path: "it's.csv" },
        file: join(dir, 'cities.asset.yml'),
        sql: undefined,
        materialization: undefined,
        columns: [{ name: 'id', type: 'varchar' }],
      },
      { database },
    ),
  )
  const view = sqlAsset(
    {
      name: 'analytics.top',
      materialization: { type: 'view' },
      sql: "SELECT city FROM raw.items WHERE id = '001'; -- trailing statement comment",
      hooks: {
        pre: [
          { query: "CREATE TEMP TABLE scratch AS SELECT ';' AS s; CREATE TABLE audit AS SELECT 1 AS id" },
        ],
        post: [{ query: 'INSERT INTO audit SELECT 2 FROM scratch' }],
      },
    },
    { database },
  )
  const preview = materializeSQL(view.asset, window)
  assert.match(preview, /CREATE OR REPLACE VIEW "analytics"\."top"/)
  assert.ok(
    preview.indexOf('scratch') < preview.indexOf('VIEW') &&
      preview.indexOf('VIEW') < preview.indexOf('INSERT INTO audit'),
  )
  await db.execute(view)
  await db.execute(
    sqlAsset(
      {
        materialization: undefined,
        sql: "UPDATE raw.items SET city='Rome' WHERE id='001'; INSERT INTO audit VALUES (3)",
      },
      { database },
    ),
  )
  await db.close()
  assert.deepEqual(await db.query('SELECT * FROM analytics.top', database), [{ city: 'Rome' }])
  assert.deepEqual(await db.query('SELECT * FROM audit ORDER BY id', database), [
    { id: 1 },
    { id: 2 },
    { id: 3 },
  ])
  await assert.rejects(db.query('SELECT * FROM scratch', database), /scratch/)
  await assert.rejects(db.query('SELECT * FROM audit'), /audit/)
})

test('all ten built-in checks, custom scalars, row counts, nulls and quoting', async (t) => {
  const db = executor(t)
  await db.execute(sqlAsset({ name: 'raw.parent', sql: 'SELECT 1 AS id UNION ALL SELECT NULL' }))
  const input = {
    sql: `SELECT * FROM (VALUES (1, 0, -1, 'O''R', 1), (2, 10, -2, 'OK', NULL)) AS x(id, price, fee, "a""b", parent)`,
    columns: [
      { name: 'id', checks: [{ name: 'not_null' }, { name: 'unique' }, { name: 'positive' }] },
      {
        name: 'price',
        checks: [{ name: 'non_negative' }, { name: 'min', value: 0 }, { name: 'max', value: 10 }],
      },
      { name: 'fee', checks: [{ name: 'negative' }] },
      {
        name: 'a"b',
        checks: [
          { name: 'pattern', value: "O('?R|K)" },
          { name: 'accepted_values', value: ["O'R", 'OK'] },
        ],
      },
      {
        name: 'parent',
        foreign_key: { table: 'raw.parent', column: 'id' },
        checks: [{ name: 'relationships' }],
      },
    ],
    custom_checks: [
      { name: 'minimum', query: 'SELECT min(id) FROM raw.items;', value: 1 },
      { name: 'enough', query: 'SELECT count(*)>1 FROM raw.items', value: 1 },
      { name: 'all rows', query: 'SELECT * FROM raw.items; -- end', count: 2 },
      { name: 'no errors', query: 'SELECT 0' },
      { name: 'large', query: 'SELECT 9007199254740993::BIGINT', value: '9007199254740993' },
    ],
  }
  const { checks } = await db.execute(sqlAsset(input))
  assert.equal(checks.length, 15)
  assert.deepEqual(
    checks.filter((c) => c.status !== 'succeeded'),
    [],
  )
  assert.equal(checks.at(-1).actual, '9007199254740993')
  assert.doesNotThrow(() => JSON.stringify(checks))
  const bad = await db.execute(
    sqlAsset({
      ...input,
      sql: `SELECT * FROM (VALUES (0,11,0,'X',2), (0,-1,1,'X',2), (NULL,0,-1,NULL,NULL)) AS x(id,price,fee,"a""b",parent)`,
    }),
  )
  assert.deepEqual(
    bad.checks.slice(0, 10).map((c) => c.actual),
    [1, 1, 2, 1, 1, 1, 2, 2, 2, 2],
  )
  assert.deepEqual(await db.query('SELECT id FROM raw.items ORDER BY id'), [{ id: 1 }, { id: 2 }])
})

test('failed blocking checks roll back main and hooks, with check retries independent of writes', async (t) => {
  const db = executor(t)
  await db.execute(sqlAsset())
  const failing = {
    sql: 'SELECT 2 AS id',
    retries: 2,
    hooks: { post: [{ query: 'CREATE TABLE should_rollback AS SELECT 1' }] },
    custom_checks: [
      { name: 'default', query: 'SELECT count(*) FROM raw.items' },
      { name: 'explicit zero', query: 'SELECT * FROM raw.items UNION ALL SELECT 3', retries: 0 },
      { name: 'wrong shape', query: 'SELECT 1, 2', retries: 1 },
    ],
  }
  const { checks, metrics } = await db.execute(sqlAsset(failing))
  assert.deepEqual(
    checks.map((c) => c.attempts),
    [3, 1, 2],
  )
  assert.match(checks[1].error, /one row and one column/)
  assert.equal(metrics.committed, false)
  assert.deepEqual(await db.query('SELECT * FROM raw.items'), [{ id: 1 }])
  await assert.rejects(db.query('SELECT * FROM should_rollback'), /should_rollback/)
  assert.deepEqual((await db.execute(sqlAsset(failing, { only: 'main' }))).checks, [])
  const checkOnly = await db.execute(sqlAsset({ ...failing, sql: 'SELECT 3 AS id' }, { only: 'checks' }))
  assert.equal(checkOnly.checks.length, 3)
  assert.deepEqual(await db.query('SELECT * FROM raw.items'), [{ id: 2 }])
  const advisory = await db.execute(
    sqlAsset({
      sql: 'SELECT 3 AS id',
      custom_checks: [
        { name: 'advisory', query: "SELECT error('query failed')", blocking: false },
        { name: 'unexpected result', query: 'SELECT 1', blocking: false },
      ],
    }),
  )
  assert.equal(advisory.metrics.committed, true)
  assert.deepEqual(
    advisory.checks.map((c) => c.status),
    ['failed', 'failed'],
  )
  assert.deepEqual(await db.query('SELECT * FROM raw.items'), [{ id: 3 }])
})

test('append detects missing targets before rendering, preserves restrictions, refreshes on request', async (t) => {
  const db = executor(t)
  const input = {
    materialization: { type: 'table', strategy: 'append' },
    sql: '{% if full_refresh %}SELECT 1 AS id{% else %}SELECT max(id)+1 AS id FROM raw.items{% endif %}',
  }
  const query = () => db.query('SELECT id FROM raw.items ORDER BY id')
  assert.match(materializeSQL(sqlAsset(input).asset, window), /INSERT INTO/)
  await db.execute(sqlAsset(input))
  await db.execute(sqlAsset(input))
  assert.deepEqual(await query(), [{ id: 1 }, { id: 2 }])
  const full = { window: { ...window, fullRefresh: true } }
  const restricted = sqlAsset({ ...input, full_refresh_restricted: true }, full)
  restricted.asset = restricted.render(false)
  await db.execute(restricted)
  assert.deepEqual(await query(), [{ id: 1 }, { id: 2 }, { id: 3 }])
  await db.execute(sqlAsset(input, full))
  assert.deepEqual(await query(), [{ id: 1 }])
})

test('truncate and delete+insert work by name and leave the prior table intact on failed inserts', async (t) => {
  const db = executor(t)
  await db.execute(sqlAsset({ sql: `SELECT * FROM (VALUES (1,'a'),(1,'b'),(2,'z')) t(id, label)` }))
  const batch = {
    materialization: { type: 'table', strategy: 'delete+insert', incremental_key: 'id' },
    sql: "SELECT 'c' AS label, 1 AS id",
  }
  await db.execute(sqlAsset(batch))
  await db.execute(sqlAsset(batch))
  const query = () => db.query('SELECT * FROM raw.items ORDER BY id')
  assert.deepEqual(await query(), [
    { id: 1, label: 'c' },
    { id: 2, label: 'z' },
  ])
  const truncate = { type: 'table', strategy: 'truncate+insert' }
  await assert.rejects(
    db.execute(sqlAsset({ materialization: truncate, sql: 'SELECT 88 AS unknown_column' })),
    /unknown_column/,
  )
  assert.equal((await query()).length, 2)
  await db.execute(sqlAsset({ ...batch, materialization: truncate }))
  assert.deepEqual(await query(), [{ id: 1, label: 'c' }])
})

test('merge matches nullable composite keys, applies only declared updates and supports an insert-only merge', async (t) => {
  const db = executor(t)
  const input = {
    materialization: { type: 'table', strategy: 'merge' },
    columns: [
      { name: 'a', primary_key: true },
      { name: 'b', primary_key: true },
      { name: 'label' },
      { name: 'price', update_on_merge: true },
      { name: 'peak', merge_sql: 'greatest(source.peak,target.peak)' },
    ],
    sql: "SELECT 1 AS a, NULL::INTEGER AS b, 'A' AS label, 1 AS price, 12 AS peak",
  }
  await db.execute(sqlAsset(input))
  const next = `SELECT * FROM (VALUES (1,NULL,'AA',3,2),(1,1,'B',2,3)) t(a,b,label,price,peak)`
  await db.execute(sqlAsset({ ...input, sql: next }))
  await db.execute(
    sqlAsset({
      ...input,
      columns: input.columns.map(({ name, primary_key }) => ({ name, primary_key })),
      sql: "SELECT 1 AS a, NULL::INTEGER AS b, 'A' AS label, 9 AS price, 14 AS peak",
    }),
  )
  assert.deepEqual(await db.query('SELECT * FROM raw.items ORDER BY b NULLS FIRST'), [
    { a: 1, b: null, label: 'A', price: 3, peak: 12 },
    { a: 1, b: 1, label: 'B', price: 2, peak: 3 },
  ])
})

for (const granularity of ['timestamp', 'date']) {
  test(`time_interval replaces the inclusive ${granularity} window and preserves surrounding rows`, async (t) => {
    const db = executor(t)
    const input = {
      materialization: {
        type: 'table',
        strategy: 'time_interval',
        incremental_key: 'day',
        time_granularity: granularity,
      },
      sql: `SELECT value::${granularity} AS day FROM (VALUES ('2024-12-31'), ('2025-01-01'),('2025-01-02 23:59:59.999999'),('2025-01-03')) t(value)`,
    }
    await db.execute(sqlAsset(input))
    await db.execute(sqlAsset({ ...input, sql: `SELECT '2025-01-02'::${granularity} AS day` }))
    assert.deepEqual(await db.query('SELECT day::date::varchar AS d FROM raw.items ORDER BY d'), [
      { d: '2024-12-31' },
      { d: '2025-01-02' },
      { d: '2025-01-03' },
    ])
  })
}

for (const strategy of ['scd2_by_time', 'scd2_by_column']) {
  test(`${strategy} tracks changes, closes missing keys and preserves history across replays`, async (t) => {
    const db = executor(t)
    const input = {
      materialization: { type: 'table', strategy, incremental_key: 'updated_at' },
      columns: [
        { name: 'id', primary_key: true },
        { name: 'label' },
        { name: 'updated_at', type: 'timestamp' },
      ],
      sql: `SELECT * FROM (VALUES (1,'a',TIMESTAMP '2024-01-01'),(2,'b',TIMESTAMP '2024-01-01')) t(id,label,updated_at)`,
    }
    await db.execute(sqlAsset(input))
    const next = {
      ...input,
      sql: "SELECT 1 AS id, NULL::varchar AS label, TIMESTAMP '2024-02-01' AS updated_at",
    }
    await db.execute(sqlAsset(next))
    const expired = () =>
      db.query(
        'SELECT id, label, _valid_until::varchar AS until_date FROM raw.items WHERE NOT _is_current ORDER BY id',
      )
    const before = await expired()
    assert.equal(before.length, 2)
    assert.match(before[0].until_date, /2024-02-01/)
    await db.execute(sqlAsset(next))
    assert.deepEqual(await expired(), before)
    assert.deepEqual(await db.query('SELECT id,label FROM raw.items WHERE _is_current'), [
      { id: 1, label: null },
    ])
    await assert.rejects(
      db.execute(sqlAsset({ ...next, sql: next.sql + ' UNION ALL ' + next.sql })),
      /one row per primary key/,
    )
    assert.deepEqual(await expired(), before)
  })
}

test('ddl creates a typed table once with composite uniqueness, non-null and defaults', async (t) => {
  const db = executor(t)
  const ddl = sqlAsset({
    sql: undefined,
    materialization: { type: 'table', strategy: 'ddl' },
    columns: [
      { name: 'id', type: 'INTEGER', primary_key: true },
      { name: 'batch', type: 'INTEGER', primary_key: true },
      { name: 'v', type: 'decimal', precision: 10, scale: 2, nullable: false, default: '1.50' },
    ],
  })
  await db.execute(ddl)
  await db.query('INSERT INTO raw.items (id,batch) VALUES (1,2)')
  await db.execute(ddl)
  await assert.rejects(db.query('INSERT INTO raw.items (id,batch) VALUES (1,2)'), /duplicate key/i)
  assert.deepEqual(await db.query('SELECT v::varchar AS v FROM raw.items'), [{ v: '1.50' }])
})

test('invalid strategies, checks and transaction boundaries fail explicitly', async (t) => {
  const db = executor(t)
  const invalid = [
    [{ materialization: { type: 'view', strategy: 'append' } }, /views/],
    [{ materialization: { type: 'table', strategy: 'typo' } }, /Unsupported/],
    [{ materialization: { type: 'table', strategy: 'merge' } }, /primary_key/],
    [
      { materialization: { type: 'table', strategy: 'time_interval', incremental_key: 'id' } },
      /time_granularity/,
    ],
    [{ materialization: { type: 'table', strategy: 'delete+insert' } }, /incremental_key/],
    [{ columns: [{ name: 'id', checks: [{ name: 'relationships' }] }] }, /foreign_key/],
    [{ columns: [{ name: 'id', checks: [{ name: 'accepted_values', value: [] }] }] }, /accepted_values/],
    [{ columns: [{ name: 'id', checks: [{ name: 'typo' }] }] }, /Unknown column check/],
    [{ custom_checks: [{ name: 'bad', query: 'SELECT 1', count: 1, value: 1 }] }, /count or value/],
  ]
  for (const [input, pattern] of invalid)
    assert.throws(() => validateSQLAsset(sqlAsset(input).asset), pattern)
  await assert.rejects(db.execute(sqlAsset({ sql: 'SELECT 1; SELECT 2' })), /single SQL query/)
  await assert.rejects(
    db.execute(sqlAsset({ hooks: { post: [{ query: '-- invalid\nCOMMIT;' }] } })),
    /transaction/,
  )
  await assert.rejects(db.query('SELECT * FROM raw.items'), /items/)
  const controller = new AbortController()
  controller.abort(new Error('cancelled'))
  await assert.rejects(db.execute(sqlAsset({}, { signal: controller.signal })), /cancelled/)
})

test('concurrent independent assets can create a shared schema in separate sessions', async (t) => {
  const db = executor(t)
  await Promise.all(
    Array.from({ length: 8 }, (_, id) =>
      db.execute(
        sqlAsset({
          name: `raw.t${id}`,
          sql: 'SELECT * FROM scratch',
          hooks: { pre: [{ query: `CREATE TEMP TABLE scratch AS SELECT ${id} AS id` }] },
        }),
      ),
    ),
  )
  assert.deepEqual(await db.query('SELECT id FROM raw.t7'), [{ id: 7 }])
})
