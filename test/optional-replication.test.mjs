import assert from 'node:assert/strict'
import { readFile, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import test from 'node:test'
import {
  definePipeline,
  olakeExecutor,
  runPipeline,
  slingExecutor,
  transferiaExecutor,
} from 'bruin-typescript'
import { optional, workspace } from './optional.mjs'

async function replicate(type, executor, root) {
  const pipeline = definePipeline({ name: 'shop', root, assets: [{ name: 'orders', type }] })
  const result = await runPipeline(pipeline, { executors: { [type]: executor } })
  assert.equal(result.ok, true, result.state[0].error)
  return result.state[0].metrics
}

test('Sling copies one JSONL stream to a fresh archive', optional('sling-typescript'), async (t) => {
  const { runReplication } = await import('sling-typescript')
  const root = await workspace(t)
  const rows = [{ id: 1 }, { id: 2 }]
  await writeFile(join(root, 'orders.jsonl'), rows.map((row) => JSON.stringify(row) + '\n').join(''))
  const replication = {
    source: 'local',
    target: 'local',
    streams: { 'orders.jsonl': { object: 'archive.jsonl', mode: 'full-refresh' } },
  }
  const execute = slingExecutor(runReplication, ({ pipeline }) => ({
    replication,
    options: { cwd: pipeline.root },
  }))
  assert.deepEqual(await replicate('sling', execute, root), { streams: 1, rowsRead: 2, rowsWritten: 2 })
  const output = await readFile(join(root, 'archive.jsonl'), 'utf8')
  assert.deepEqual(
    output
      .trim()
      .split('\n')
      .map((line) => JSON.parse(line)),
    rows,
  )
})

test('OLake advances a SQLite cursor after each Iceberg commit', optional('olake-typescript'), async (t) => {
  const { databaseSource, discover, sync } = await import('olake-typescript')
  const { DatabaseSync } = await import('node:sqlite')
  const root = await workspace(t)
  const database = join(root, 'shop.sqlite')
  const db = new DatabaseSync(database)
  try {
    db.exec('CREATE TABLE orders(id INTEGER PRIMARY KEY); INSERT INTO orders VALUES (1), (2)')
    const source = databaseSource({ type: 'sqlite', database })
    const { selected } = await discover(source)
    const [orders] = selected.selected_streams.main
    orders.sync_mode = 'incremental'
    orders.cursor_field = 'id'
    const job = { source, selected, warehouse: join(root, 'warehouse') }
    const execute = olakeExecutor(sync, () => ({ job }))
    for (const count of [2, 0, 1]) {
      if (count === 1) db.exec('INSERT INTO orders VALUES (3)')
      assert.deepEqual(await replicate('olake', execute, root), {
        streams: 1,
        rowsRead: count,
        rowsWritten: count,
        commits: count ? 1 : 0,
      })
    }
  } finally {
    db.close()
  }
})

test(
  'Transferia applies each change at a shared offset once across runs',
  optional('transferia-typescript'),
  async () => {
    const { runTransfer, MemoryStore } = await import('transferia-typescript')
    const store = new MemoryStore()
    const rows = []
    const source = {
      id: 'orders/v1',
      partitions: [0],
      *snapshot() {
        yield {
          offset: 0n,
          changes: [42n, 43n].map((id) => ({ table: 'orders', kind: 'insert', row: { id } })),
        }
      },
    }
    const sink = {
      id: 'warehouse',
      write({ token, changes }) {
        rows.push(...changes.map((change) => change.row.id))
        return token
      },
    }
    const job = { id: 'copy', source, sinks: [sink], chunkSize: 1 }
    const execute = transferiaExecutor(runTransfer, () => ({ job, store }))
    assert.equal((await replicate('transferia', execute)).deliveries, 2)
    assert.equal((await replicate('transferia', execute)).deliveries, 0)
    assert.deepEqual(rows, [42n, 43n])
  },
)
