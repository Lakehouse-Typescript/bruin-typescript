import { strict as assert } from 'node:assert'
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import { definePipeline, DuckDBExecutor, loadPipeline, runPipeline } from '../dist/index.js'

async function local(t) {
  const root = await mkdtemp(join(tmpdir(), 'bruin-ingest-'))
  const duckdb = new DuckDBExecutor()
  t.after(async () => {
    await duckdb.close()
    await rm(root, { recursive: true, force: true })
  })
  return { root, duckdb }
}

test('loads a local CSV connection and runs a downstream SQL asset in its configured database', async (t) => {
  const { root, duckdb } = await local(t)
  await mkdir(join(root, 'assets'))
  await writeFile(join(root, 'pipeline.yml'), 'name: commerce\ndefault_connections: {duckdb: warehouse}')
  await writeFile(
    join(root, '.bruin.yml'),
    `
environments:
  default:
    connections:
      csv:
        - name: customers
          path: "company's customers.csv"
      duckdb:
        - name: warehouse
          path: "commerce.db"`,
  )
  const file = join(root, "company's customers.csv")
  await writeFile(file, 'id,name\n1,"Café, Central"\n2,Joy\n')
  await writeFile(
    join(root, 'assets/customers.asset.yml'),
    `
name: raw.customers
type: ingestr
parameters:
  source_connection: customers
  source_table: sample
  destination: duckdb
  file_type: csv
columns:
  - name: id
    checks: [not_null, unique]
`,
  )
  await writeFile(
    join(root, 'assets/summary.sql'),
    `/* @bruin
name: summary
type: duckdb.sql
materialization: {type: table}
@bruin */
SELECT count(*)::INTEGER AS customers FROM raw.customers`,
  )
  const pipeline = await loadPipeline(root)
  const db = join(root, 'commerce.db')
  assert.equal(pipeline.sources.customers.path, file)
  const first = await runPipeline(pipeline, { duckdb })
  assert.equal(first.ok, true, first.state.map((x) => x.error).join(', '))
  assert.deepEqual(first.state[1].depends, ['raw.customers'])
  assert.deepEqual(await duckdb.query('SELECT * FROM summary', db), [{ customers: 2 }])
  assert.deepEqual(await duckdb.query('SELECT name FROM raw.customers WHERE id = 1', db), [
    { name: 'Café, Central' },
  ])
  await writeFile(file, 'id,name\n1,broken\n1,duplicate\n')
  const invalid = await runPipeline(pipeline, { duckdb })
  assert.equal(invalid.ok, false)
  assert.equal(invalid.state[0].tasks.find((task) => task.name === 'id.unique').status, 'failed')
  assert.equal(invalid.state[1].tasks[0].status, 'upstream_failed')
  assert.deepEqual(await duckdb.query('SELECT name FROM raw.customers ORDER BY id', db), [
    { name: 'Café, Central' },
    { name: 'Joy' },
  ])
})

function ingest(name, source, extras = {}) {
  return {
    name,
    type: 'ingestr',
    parameters: { source_connection: source, source_table: 'sample', destination: 'duckdb', ...extras },
  }
}

test('loads JSON, NDJSON, Parquet, Latin-1 and UTF-16 files and copies a same-database table', async (t) => {
  const { root, duckdb } = await local(t)
  await writeFile(join(root, 'rows.json'), '[{"id": 1, "label": "a"}]')
  await writeFile(join(root, 'rows.jsonl'), '{"id": 2, "label": "b"}\n{"id": 3, "label": "c"}\n')
  await writeFile(join(root, 'utf16.csv'), Buffer.from('\uFEFFid,label\n4,€uro\n', 'utf16le'))
  await writeFile(join(root, 'latin1.csv'), Buffer.from('id,label\n5,café\n', 'latin1'))
  await duckdb.query(
    `COPY (SELECT 6 AS id, 'f' AS label) TO '${join(root, 'items.parquet').replaceAll("'", "''")}' (FORMAT PARQUET)`,
  )
  const sources = {
    js: { type: 'json', path: 'rows.json' },
    lines: { type: 'ndjson', path: 'rows.jsonl' },
    pq: { type: 'parquet', path: 'items.parquet' },
    utf: { type: 'csv', path: 'utf16.csv' },
    latin: { type: 'csv', path: 'latin1.csv', encoding: 'latin1' },
  }
  const copies = [
    ingest('table1', 'js'),
    ingest('table2', 'lines', { file_type: 'jsonl' }),
    ingest('table3', 'utf'),
    ingest('table4', 'latin'),
    ingest('table5', 'pq'),
    { ...ingest('table6', 'duckdb-default', { source_table: 'table5' }), depends: ['table5'] },
  ]
  const pipeline = definePipeline({ name: 'file_formats', root, sources, assets: copies })
  const result = await runPipeline(pipeline, { duckdb })
  assert.equal(result.ok, true, result.state.map((x) => x.error).join(', '))
  const union = copies.map(({ name }) => 'SELECT label FROM ' + name).join(' UNION ALL ')
  assert.deepEqual((await duckdb.query(union)).map((row) => row.label).sort(), [
    'a',
    'b',
    'c',
    'café',
    'f',
    'f',
    '€uro',
  ])
})

test('applies each local write strategy across runs and rejects ambiguous merge input', async (t) => {
  const { root, duckdb } = await local(t)
  const path = join(root, 'items.csv')
  const sources = { src: { type: 'csv', path } }
  const pipeline = definePipeline({
    name: 'strategies',
    root,
    sources,
    assets: [
      ingest('rebuild', 'src', { incremental_strategy: 'replace' }),
      ingest('history', 'src', { incremental_strategy: 'append' }),
      { ...ingest('fresh', 'src'), materialization: { type: 'table', strategy: 'truncate+insert' } },
      {
        ...ingest('merged', 'src'),
        materialization: { type: 'table', strategy: 'merge' },
        columns: [{ name: 'item id', primary_key: true }, { name: 'price' }],
      },
    ],
  })
  for (const data of ['1,100\n2,200\n', '2,250\n3,300\n']) {
    await writeFile(path, 'item id,price\n' + data)
    const result = await runPipeline(pipeline, { duckdb })
    assert.equal(result.ok, true, result.state.map((x) => x.error).join(', '))
  }
  const prices = async (name) =>
    (await duckdb.query('SELECT price::INTEGER AS price FROM ' + name + ' ORDER BY price')).map(
      (r) => r.price,
    )
  assert.deepEqual(await prices('rebuild'), [250, 300])
  assert.deepEqual(await prices('fresh'), [250, 300])
  assert.deepEqual(await prices('history'), [100, 200, 250, 300])
  assert.deepEqual(await prices('merged'), [100, 250, 300])
  await writeFile(path, 'item id,price\n2,20\n2,30\n')
  const failed = await runPipeline(pipeline, { duckdb, target: 'merged' })
  assert.equal(failed.ok, false)
  assert.match(failed.state.find((s) => s.name === 'merged').error, /Duplicate ingestr merge key/)
  assert.deepEqual(await prices('merged'), [100, 250, 300])
  await writeFile(path, 'item id,price\n4,420\n')
  assert.equal((await runPipeline(pipeline, { duckdb, fullRefresh: true })).ok, true)
  assert.deepEqual(await prices('merged'), [420])
  assert.deepEqual(await prices('history'), [420])
})

test('rejects unsupported ingestr behavior before dispatching any independent assets', async () => {
  const sources = { src: { type: 'csv', path: 'file.csv' } }
  for (const [parameters, pattern] of [
    [{ destination: 'sqlite' }, /DuckDB destination/],
    [{ source_connection: 'no-such-source' }, /Unknown local ingestr source/],
    [{ source_table: 'query:SELECT 1' }, /custom source queries/],
    [{ source_table: '' }, /source_table/],
    [{ file_type: 'parquet' }, /conflicts with csv/],
    [{ incremental_strategy: 'unknown' }, /Unsupported local ingestr strategy/],
    [{ incremental_strategy: 'merge' }, /primary_key/],
    [{ incremental_key: 'timestamp' }, /Unsupported local ingestr parameter: incremental_key/],
    [{ stream: true }, /Unsupported local ingestr parameter: stream/],
    [{ destination_table: 'unrelated' }, /destination table name/],
  ]) {
    const assets = [{ name: 'unrelated', type: 'custom' }, ingest('x', 'src', parameters)]
    const pipeline = definePipeline({ name: 'invalid', sources, assets })
    let entered = false
    await assert.rejects(
      runPipeline(pipeline, {
        executors: {
          custom() {
            entered = true
          },
        },
      }),
      pattern,
    )
    assert.equal(entered, false)
  }
})
