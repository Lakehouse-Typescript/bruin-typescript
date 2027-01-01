import assert from 'node:assert/strict'
import { appendFile, mkdir, readFile, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import test from 'node:test'
import { DuckDBInstance } from '@duckdb/node-api'
import { airbyteExecutor, dbtExecutor } from '../dist/integrations.js'
import { optional, workspace } from './optional.mjs'

const context = { signal: new AbortController().signal, attempt: 1 }

test('Airbyte restarts from a durable JSONL checkpoint', optional('airbyte-typescript'), async (t) => {
  const { runLocalSync, JsonlFileSource, JsonlFileDestination, FileStateStore } =
    await import('airbyte-typescript')
  const root = await workspace(t)
  const input = join(root, 'orders.jsonl')
  const output = join(root, 'archive.jsonl')
  await writeFile(input, '{"id":1}\n{"id":2}\n')
  const execute = airbyteExecutor(runLocalSync, async () => {
    const source = new JsonlFileSource()
    const sourceConfig = { path: input, checkpoint_interval: 1 }
    const [stream] = (await source.discover(sourceConfig)).streams
    return {
      source,
      sourceConfig,
      destination: new JsonlFileDestination(),
      destinationConfig: { path: output },
      stateStore: new FileStateStore(join(root, 'state.json')),
      catalog: { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] },
    }
  })

  assert.equal((await execute(context)).metrics.recordsCommitted, 2)
  await appendFile(input, '{"id":3}\n')
  assert.equal((await execute(context)).metrics.recordsCommitted, 1)
  assert.equal((await execute(context)).metrics.recordsCommitted, 0)
  const records = (await readFile(output, 'utf8'))
    .trim()
    .split('\n')
    .map((line) => JSON.parse(line).data.id)
  assert.deepEqual(records, [1, 2, 3])
})

test('dbt builds a model queryable from DuckDB', optional('dbt-typescript'), async (t) => {
  const { DbtRunner } = await import('dbt-typescript')
  const root = await workspace(t)
  const database = join(root, 'shop.duckdb')
  await mkdir(join(root, 'models'))
  await writeFile(
    join(root, 'dbt_project.yml'),
    'name: shop\nversion: "1.0.0"\nconfig-version: 2\nprofile: shop\n',
  )
  await writeFile(
    join(root, 'profiles.yml'),
    `shop:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: ${JSON.stringify(database)}
      schema: main
      threads: 1
`,
  )
  await writeFile(join(root, 'models', 'orders.sql'), 'select 42 as id')
  const execute = dbtExecutor(DbtRunner, () => ['run', '--project-dir', root, '--profiles-dir', root])
  assert.deepEqual((await execute(context)).metrics, { exitCode: 0, results: 1 })
  const db = await DuckDBInstance.create(database)
  t.after(() => db.closeSync())
  const connection = await db.connect()
  t.after(() => connection.closeSync())
  const reader = await connection.runAndReadAll('SELECT * FROM orders')
  t.after(() => reader.closeSync())
  assert.deepEqual(reader.getRowObjectsJson(), [{ id: 42 }])
})
