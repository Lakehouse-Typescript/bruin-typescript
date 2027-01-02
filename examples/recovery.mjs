import assert from 'node:assert/strict'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { definePipeline, DuckDBExecutor, runPipeline } from 'bruin-typescript'
import { openWriter, publishFile, publishSqlite, readCheckpoint } from 'lakeflow/checkpoints'
import { SqliteStore } from 'lakeflow/checkpoints/sqlite'
import { checkHistory, createPlan, runCheckpointReplay } from 'lakeflow/replay'

const orders = [
  { id: 1, revision: 1, city: 'Berlin', cents: 500 },
  { id: 2, revision: 1, city: 'Berlin', cents: 200 },
  { id: 1, revision: 2, city: 'Berlin', cents: 1000 },
  { id: 3, revision: 1, city: 'Oslo', cents: 225 },
]

function checkpointedOrders(root, events) {
  // Seed 17 delivers the correction for order 1 before its original revision.
  const plan = createPlan(events, {
    seed: 17,
    shuffleWindow: 4,
    duplicateRate: 1,
    lostAckRate: 1,
    restartRate: 1,
  })
  const start = new Map([[0, 9007199254740993n]])
  return async ({ signal, pipeline }) => {
    const db = new DatabaseSync(join(root, 'orders.sqlite'))
    let store
    let archived = 0
    let reused = 0
    try {
      db.exec(
        'CREATE TABLE IF NOT EXISTS orders (id INTEGER PRIMARY KEY, revision INTEGER, city TEXT, cents INTEGER)',
      )
      const upsert = db.prepare(`INSERT INTO orders VALUES (?, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET revision=excluded.revision, city=excluded.city, cents=excluded.cents
        WHERE excluded.revision > orders.revision`)
      const report = await runCheckpointReplay(
        plan,
        {
          start,
          version: 'orders/v1',
          loseAckAt: 'orders',
          open(source) {
            store?.close()
            store = new SqliteStore(join(root, 'cursor.sqlite'))
            return openWriter(store, { pipeline: pipeline.name, source, start, sinks: ['archive', 'orders'] })
          },
          async publish(row, delivery) {
            if (delivery.sink === 'archive') {
              archived++
              return publishFile(
                join(root, delivery.batch.ranges[0].from + '.json'),
                delivery,
                JSON.stringify(row),
              )
            }
            // The row and receipt commit together. Recovery reuses the saved receipt and keeps the write count unchanged.
            const effect = await publishSqlite(db, delivery, () =>
              upsert.run(row.id, row.revision, row.city, row.cents),
            )
            if (!effect.written) reused++
            return effect
          },
          read: () =>
            db
              .prepare('SELECT * FROM orders')
              .all()
              .map((row) => ({ ...row })),
        },
        { key: (row) => row.id, revision: (row) => row.revision },
        { signal },
      )
      assert.ok(report.ok, JSON.stringify(report.issues))
      assert.ok(checkHistory(plan, report.history, report.skippedSteps).ok)
      const progress = await readCheckpoint(store, pipeline.name)
      assert.equal(progress.pending, null)
      await writeFile(join(root, 'latest.json'), JSON.stringify(report.rows))
      const { lostAcks, restarts, publications } = report
      return {
        metrics: {
          lostAcks,
          restarts,
          publications,
          archived,
          reused,
          nextOffset: String(progress.offsets.get(0)),
        },
      }
    } finally {
      store?.close()
      db.close()
    }
  }
}

export async function recover(events = orders) {
  const root = await mkdtemp(join(tmpdir(), 'bruin-recovery-'))
  const duckdb = new DuckDBExecutor()
  try {
    const pipeline = definePipeline({
      name: 'shop',
      root,
      sources: { snapshot: { type: 'json', path: 'latest.json' } },
      assets: [
        { name: 'replay', type: 'checkpointed' },
        {
          name: 'orders',
          type: 'ingestr',
          depends: ['replay'],
          parameters: { source_connection: 'snapshot', source_table: 'sample', destination: 'duckdb' },
          columns: [
            { name: 'id', checks: [{ name: 'unique' }, { name: 'not_null' }] },
            { name: 'cents', checks: [{ name: 'non_negative' }] },
          ],
        },
        {
          name: 'revenue',
          materialization: { type: 'table' },
          sql: 'SELECT city, sum(cents)::BIGINT AS cents FROM orders GROUP BY city',
        },
      ],
    })
    const executors = { checkpointed: checkpointedOrders(root, events) }
    async function run() {
      const result = await runPipeline(pipeline, { duckdb, executors })
      if (!result.ok) throw new Error(result.state.find((a) => a.error)?.error, { cause: result })
      const rows = await duckdb.query('SELECT * FROM revenue ORDER BY city')
      return { metrics: result.state[0].metrics, rows }
    }
    const first = await run()
    const repeated = await run()
    assert.deepEqual(repeated.rows, first.rows)
    assert.equal(repeated.metrics.publications, 0)
    return { first, repeated }
  } finally {
    await duckdb.close()
    await rm(root, { recursive: true, force: true })
  }
}

if (import.meta.main) {
  const { first, repeated } = await recover()
  console.table({ first: first.metrics, repeated: repeated.metrics })
  console.table(first.rows)
}
