import assert from 'node:assert/strict'
import { appendFile, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { definePipeline, olakeExecutor, runPipeline, slingExecutor } from 'bruin-typescript'
import { databaseSource, sync } from 'olake-typescript'
import { runReplication } from 'sling-typescript'

const root = await mkdtemp(join(tmpdir(), 'bruin-orders-'))
const database = join(root, 'shop.sqlite')
const warehouse = join(root, 'warehouse')
const input = join(root, 'orders.jsonl')
const pipeline = definePipeline({
  name: 'shop',
  root,
  assets: [
    { name: 'staging', type: 'sling' },
    { name: 'warehouse', type: 'olake', depends: ['staging'] },
    { name: 'report', type: 'sling', depends: ['warehouse'] },
  ],
})

const copies = {
  staging: {
    source: 'local',
    target: { type: 'sqlite', path: database },
    streams: {
      'orders.jsonl': { object: 'orders', mode: 'incremental', primary_key: 'id', update_key: 'revision' },
    },
  },
  report: {
    source: { type: 'iceberg', path: warehouse },
    target: 'local',
    streams: { 'main.orders': { object: 'report.jsonl', select: ['id', 'status'] } },
  },
}
const executors = {
  sling: slingExecutor(runReplication, ({ asset }) => ({
    replication: copies[asset.name],
    options: { cwd: root },
  })),
  olake: olakeExecutor(sync, () => ({
    job: {
      source: databaseSource({ type: 'sqlite', database }),
      warehouse,
      selected: {
        selected_streams: {
          main: [{ stream_name: 'orders', sync_mode: 'incremental', cursor_field: 'revision' }],
        },
      },
    },
  })),
}

async function run() {
  const result = await runPipeline(pipeline, { executors })
  if (!result.ok) throw Error(result.state.find((asset) => asset.error).error)
  return result.state.find((asset) => asset.name === 'warehouse').metrics
}

try {
  await writeFile(input, '{"id":1,"status":"new","revision":1}\n{"id":2,"status":"new","revision":1}\n')
  const initial = await run()
  await appendFile(input, '{"id":2,"status":"paid","revision":2}\n')
  const update = await run()
  const replay = await run()
  const rows = (await readFile(join(root, 'report.jsonl'), 'utf8'))
    .trim()
    .split('\n')
    .map((line) => JSON.parse(line))
  rows.sort((a, b) => a.id - b.id)
  assert.deepEqual(rows, [
    { id: 1, status: 'new' },
    { id: 2, status: 'paid' },
  ])
  const writes = [initial, update, replay].map((metrics) => metrics.rowsWritten)
  assert.deepEqual(writes, [2, 1, 0])
  console.log({ orders: rows, icebergWrites: writes })
} finally {
  await rm(root, { recursive: true, force: true })
}
