import assert from 'node:assert/strict'
import { mkdtemp, mkdir, writeFile, rm, readdir } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { definePipeline, loadPipeline } from '../dist/project.js'
import { runUnitTests } from '../dist/unit.js'

function suite(sql, tests, pipeline = {}) {
  return definePipeline({
    name: 'shop',
    ...pipeline,
    assets: [{ name: 'report', sql, unit_tests: tests }, ...(pipeline.assets ?? [])],
  })
}

test('the SQL asset and its variables run against sparse inputs, shared fixtures and declared empty dimensions', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'bruin-unit-'))
  t.after(() => rm(root, { recursive: true, force: true }))
  await mkdir(join(root, 'assets'))
  await writeFile(
    join(root, 'pipeline.yml'),
    `name: shop
variables:
  min_amount:
    type: integer
    default: 10
fixtures:
  - name: orders
    asset: raw.orders
    rows:
      - {id: 1, total: '12.30', city: Oslo}
      - {id: 2, total: '2.00'}
`,
  )
  await writeFile(
    join(root, 'assets', 'orders.sql'),
    `/* @bruin
name: raw.orders
columns:
  - name: total
    type: DECIMAL(20, 2)
@bruin */
SELECT error('real source should stay untouched')`,
  )
  await writeFile(
    join(root, 'assets', 'users.sql'),
    `/* @bruin
name: raw.users
columns:
  - name: id
    type: INTEGER
  - name: label
    type: VARCHAR
@bruin */
SELECT error('external dimension should stay untouched')`,
  )
  const file = join(root, 'assets', 'report.sql')
  await writeFile(
    file,
    `/* @bruin
name: report
type: duckdb.sql
connection: production
unit_tests:
  - name: excludes_small
    fixtures: [orders]
    expected:
      rows: [{TOTAL: 12.30, label: null}]
      count: 1
      match: exact
      ctes:
        filtered: {count: 1}
        locality: {rows: [{city: Oslo}]}
  - name: include_small
    variables: {min_amount: 0}
    fixtures: [orders]
    expected:
      rows:
        - {city: Oslo}
        - {city: null}
      order: strict
      match: exact
  - name: explicit_rows_override_the_fixture
    fixtures: [orders]
    inputs:
      - asset: raw.orders
        rows: [{id: 3, total: 99, city: LA}]
      - asset: raw.users
        rows: [{id: 3, label: Max}]
    expected:
      rows: [{city: LA, label: Max}]
@bruin */
WITH filtered AS (
  SELECT * FROM raw.orders WHERE total >= {{ var.min_amount }}
), locality AS (SELECT id, city, total FROM filtered)
SELECT id, city, total, label FROM locality LEFT JOIN raw.users USING(id) ORDER BY id`,
  )
  const pipeline = await loadPipeline(file)
  const result = await runUnitTests(pipeline)
  assert.deepEqual(result.tests.map((t) => t.error).filter(Boolean), [])
  assert.deepEqual(
    result.tests.map((t) => t.rows),
    [1, 2, 1],
  )
  assert.equal(result.ok, true)
  assert.deepEqual(await readdir(root), ['assets', 'pipeline.yml'])
  assert.deepEqual(
    (await runUnitTests(pipeline, { name: 'include_small' })).tests.map((t) => t.rows),
    [2],
  )
})

test('row matching preserves duplicate multiplicity, partial columns, ordering, numeric precision and explicit nulls', async () => {
  const pipeline = suite(`SELECT * FROM (VALUES (7,'A'),(7,'B'),(8,NULL)) t(id,kind) ORDER BY id,kind`, [
    { name: 'reassign', expected: { rows: [{ id: 7 }, { kind: 'A' }, { kind: null }], match: 'exact' } },
    { name: 'ordered subset', expected: { rows: [{ kind: 'A' }, { kind: null }], order: 'strict' } },
    { name: 'wrong order', expected: { rows: [{ kind: 'B' }, { kind: 'A' }], order: 'strict' } },
    { name: 'missing column', expected: { rows: [{ missing: null }] } },
    { name: 'duplicate', expected: { rows: [{ kind: 'A' }, { kind: 'A' }] } },
    { name: 'wrong count', expected: { count: 2 } },
    { name: 'wrong length', expected: { rows: [{ kind: null }], match: 'exact' } },
  ])
  const { ok, tests } = await runUnitTests(pipeline)
  assert.equal(ok, false)
  assert.deepEqual(
    tests.map((t) => t.status),
    ['succeeded', 'succeeded', 'failed', 'failed', 'failed', 'failed', 'failed'],
  )
  assert.match(tests[5].error, /expected 2 rows, got 3/)
  const precise = suite('SELECT 9007199254740993.00::DECIMAL(22,2) AS n', [
    { name: 'exact', expected: { rows: [{ n: '9007199254740993' }] } },
    { name: 'rounded', expected: { rows: [{ n: '9007199254740992' }] } },
  ])
  const result = await runUnitTests(precise)
  assert.deepEqual(
    result.tests.map((t) => t.status),
    ['succeeded', 'failed'],
  )
})

test('freezing time affects parsed SQL expressions and templates while preserving strings and CTEs', async () => {
  const pipeline = suite(
    `WITH x AS (
  SELECT NOW() AS stamped, current_date AS day, CURRENT_TIMESTAMP AS utc,
         LOCALTIME AS hour, LOCALTIMESTAMP AS local_stamp, 'CURRENT_DATE' AS lit,
         '{{ execution_date }}' AS rendered
)
SELECT *, CURRENT_DATE + INTERVAL 1 DAY AS tomorrow FROM x`,
    [
      {
        name: 'clock',
        execution_time: '2024-01-03T01:02:03+01:00',
        expected: {
          ctes: { x: { rows: [{ stamped: '2024-01-03T00:02:03Z', lit: 'CURRENT_DATE' }] } },
          rows: [
            {
              stamped: '2024-01-03T00:02:03Z',
              utc: '2024-01-03T01:02:03+01:00',
              day: '2024-01-03',
              hour: '00:02:03',
              local_stamp: '2024-01-03 00:02:03',
              rendered: '2024-01-03',
              tomorrow: '2024-01-04',
            },
          ],
        },
      },
      { name: 'CTE only', execution_time: '2024-01-01', expected: { ctes: { x: { count: 1 } } } },
    ],
  )
  const result = await runUnitTests(pipeline)
  assert.deepEqual(result.tests.map((t) => t.error).filter(Boolean), [])
})

test('typed fixtures preserve nested JSON, offsets, all-null columns and self references', async () => {
  const pipeline = suite(
    `SELECT json_extract_string(meta, '$.city') AS city, ts, typeof(n) AS n_type FROM {{ this }}`,
    [
      {
        name: 'one',
        inputs: [
          {
            asset: 'report',
            rows: [{ meta: { city: "O'Fallon" }, ts: '2026-03-01T10:00:00+02:00', n: null }],
          },
        ],
        expected: { rows: [{ city: "O'Fallon", ts: '2026-03-01 08:00:00', n_type: 'VARCHAR' }] },
      },
      { name: 'empty', expected: { count: 0 } },
    ],
  )
  pipeline.assets[0].columns = [
    { name: 'meta', type: 'JSON' },
    { name: 'ts', type: 'TIMESTAMPTZ' },
    { name: 'n', type: 'VARCHAR' },
  ]
  const result = await runUnitTests(pipeline)
  assert.deepEqual(result.tests.map((t) => t.error).filter(Boolean), [])
})

test('only read queries run, external access stays disabled, and unknown fixtures produce useful failures', async () => {
  for (const sql of [
    'DROP TABLE t',
    'SELECT 1; SELECT 2',
    'UPDATE t SET i=2',
    "SELECT * FROM read_csv_auto('fixture.csv')",
    'SELECT * FROM missing',
  ]) {
    const { tests } = await runUnitTests(suite(sql, [{ name: 'blocked', expected: { count: 1 } }]))
    assert.equal(tests[0].status, 'failed', sql)
    assert.match(tests[0].error, /SELECT|disabled|access|fixture/i)
  }
  for (const sql of [
    'CREATE OR REPLACE VIEW report AS SELECT 1 AS n',
    'CREATE TABLE report AS SELECT 1 AS n',
    'INSERT INTO report (n) SELECT 1 AS n',
  ]) {
    const result = await runUnitTests(suite(sql, [{ name: 'query only', expected: { rows: [{ n: 1 }] } }]))
    assert.equal(result.ok, true, result.tests[0].error)
  }
  const fixture = suite('SELECT 1', [
    { name: 'bad fixture', fixtures: ['unknown'], expected: { count: 1 } },
    { name: 'bad CTE', expected: { ctes: { missing: { count: 1 } } } },
    { name: 'bad expectation', expected: {} },
  ])
  const { tests } = await runUnitTests(fixture)
  assert.match(tests[0].error, /Unknown fixture/)
  assert.match(tests[1].error, /Unknown CTE/)
  assert.match(tests[2].error, /expected rows or count/)
  await assert.rejects(runUnitTests(fixture, { assets: ['absent'] }), /Unknown unit test asset/)
  await assert.rejects(runUnitTests(fixture, { name: 'absent' }), /Unknown unit test/)
  const controller = new AbortController()
  controller.abort(new Error('stopped'))
  await assert.rejects(runUnitTests(fixture, { signal: controller.signal }), /stopped/)
})

test('recursive CTEs remain local and typed fixtures retain declared precision', async () => {
  const pipeline = suite(
    `
WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<3)
SELECT i, amount FROM n CROSS JOIN raw.input ORDER BY i`,
    [
      {
        name: 'typed',
        inputs: [{ asset: 'raw.input', rows: [{ amount: '1.234567890123' }] }],
        expected: { ctes: { n: { count: 3 } }, count: 3, rows: [{ i: 2, amount: '1.234567890123' }] },
      },
    ],
    {
      assets: [
        {
          name: 'raw.input',
          sql: 'SELECT 1',
          columns: [{ name: 'amount', type: 'decimal', precision: 22, scale: 12 }],
        },
      ],
    },
  )
  const result = await runUnitTests(pipeline)
  assert.equal(result.ok, true, result.tests[0].error)
})

test('count-only verification streams every batch and surfaces expression errors', async () => {
  const many = await runUnitTests(
    suite('SELECT * FROM range(100000)', [{ name: 'all', expected: { count: 100000 } }]),
  )
  assert.equal(many.tests[0].rows, 100000)
  const failure = await runUnitTests(
    suite("SELECT error('invalid input') AS x", [{ name: 'bad', expected: { count: 1 } }]),
  )
  assert.match(failure.tests[0].error, /invalid input/)
})
