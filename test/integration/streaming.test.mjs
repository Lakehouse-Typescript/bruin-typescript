import assert from 'node:assert/strict'
import { join } from 'node:path'
import test from 'node:test'
import {
  definePipeline,
  DuckDBExecutor,
  olakeExecutor,
  runPipeline,
  slingExecutor,
  transferiaExecutor,
} from 'bruin-typescript'
import { Fluss } from '../../../fluss-typescript/dist/index.js'
import { discover, flussSource, sync } from '../../../olake-typescript/dist/index.js'
import { createPulsarServer } from '../../../pulsar-typescript/dist/index.js'
import { fromKafka } from '../../../pulsar-typescript/dist/integrations/kafka.js'
import { createRedpandaServer } from '../../../redpanda-typescript/dist/index.js'
import { fluss, runReplication } from '../../../sling-typescript/dist/index.js'
import {
  flussSink,
  MemoryStore,
  pulsarSource,
  redpandaSource,
  runTransfer,
} from '../../../transferia-typescript/dist/index.js'
import { workspace } from '../optional.mjs'

test('Bruin reconciles live Fluss orders with Iceberg after a lost reply and a CDC replay', async (t) => {
  const root = await workspace(t)
  const warehouse = join(root, 'warehouse')
  const server = createRedpandaServer()
  t.after(() => server.close())
  await server.start()
  const topic = 'orders'
  await server.createTopic(topic, { partitions: 1 })
  const pulsar = createPulsarServer({ dataDirectory: ':memory:', deduplication: true })
  t.after(() => pulsar.close())
  const client = pulsar.createClient()
  const producer = await client.createProducer({ topic, producerName: 'orders-v1-0' })
  const db = new Fluss()
  t.after(() => db.close())
  const table = db.createTable(topic, { id: 'bigint', status: 'string' }, { primaryKey: ['id'] })
  const duckdb = new DuckDBExecutor()
  t.after(() => duckdb.close())
  const store = new MemoryStore()
  const mirror = {
    id: 'mirror',
    source: await redpandaSource({
      id: 'input',
      topic,
      server,
      pageSize: 1,
      decode: (row) => [{ kind: 'insert', table: topic, row }],
    }),
    sinks: [
      {
        id: 'publish',
        async write({ offset, changes, token }) {
          await producer.send({ ...fromKafka(changes[0].row), sequenceId: offset })
          return token
        },
      },
    ],
  }
  const apply = {
    id: 'apply',
    source: await pulsarSource({
      id: 'events',
      topic,
      subscription: 'warehouse',
      client,
      format: 'debezium',
      timeoutMs: 30,
    }),
    sinks: [await flussSink({ id: 'current', table })],
  }
  const source = flussSource({ table, pageSize: 1, pollMs: 5 })
  const { selected } = await discover(source)
  selected.selected_streams.default[0].sync_mode = 'cdc'
  let lost = false
  const executors = {
    transferia: transferiaExecutor(runTransfer, ({ asset }) => ({
      job: asset.name === 'mirror' ? mirror : apply,
      store,
    })),
    olake: olakeExecutor(sync, () => ({
      job: { source, warehouse, selected, batchSize: 1, idleMs: 15 },
      options: {
        onCommit(report) {
          if (!lost && report.written) {
            lost = true
            throw Error('lost Iceberg reply')
          }
        },
      },
    })),
    sling: slingExecutor(runReplication, ({ asset }) => {
      const current = asset.name === 'live'
      return {
        replication: {
          source: current ? 'current' : { type: 'iceberg', path: warehouse },
          target: 'local',
          streams: {
            [current ? 'orders' : 'default.orders']: {
              object: asset.name + '.parquet',
              select: ['id', 'status'],
            },
          },
        },
        options: { cwd: root, connectors: { current: fluss({ orders: table }) } },
      }
    }),
  }
  const file = (name) => "read_parquet('" + join(root, name + '.parquet').replaceAll("'", "''") + "')"
  const pipeline = definePipeline({
    name: 'shop',
    root,
    assets: [
      { name: 'mirror', type: 'transferia' },
      { name: 'apply', type: 'transferia', depends: ['mirror'] },
      { name: 'warehouse', type: 'olake', depends: ['apply'], retries: 1 },
      { name: 'live', type: 'sling', depends: ['apply'] },
      { name: 'archive', type: 'sling', depends: ['warehouse'] },
      {
        name: 'orders',
        depends: ['live', 'archive'],
        sql: 'SELECT * FROM ' + file('archive'),
        materialization: { type: 'table' },
        columns: [{ name: 'id', checks: [{ name: 'unique' }, { name: 'not_null' }] }],
        custom_checks: [
          {
            name: 'current and archived rows agree',
            count: 0,
            query:
              '(SELECT * FROM orders EXCEPT ALL SELECT * FROM ' +
              file('live') +
              ') UNION ALL (SELECT * FROM ' +
              file('live') +
              ' EXCEPT ALL SELECT * FROM orders)',
          },
        ],
      },
    ],
  })
  async function pass(...values) {
    if (values.length) await server.produce({ topic, messages: values.map((value) => ({ value })) })
    const result = await runPipeline(pipeline, { executors, duckdb })
    assert.equal(result.ok, true, JSON.stringify(result.state))
    return Object.fromEntries(result.state.map((asset) => [asset.name, asset]))
  }
  const first = await pass(
    '{"op":"c","after":{"id":9007199254740993,"status":"new"}}',
    '{"op":"c","after":{"id":2,"status":"draft"}}',
  )
  assert.equal(first.warehouse.tasks[0].attempts, 2)
  assert.equal(first.live.metrics.rowsWritten, 2)
  assert.equal(first.archive.metrics.rowsWritten, 2)
  const second = await pass(
    '{"op":"u","before":{"id":9007199254740993,"status":"new"},"after":{"id":9007199254740993,"status":"paid"}}',
    '{"op":"d","before":{"id":2,"status":"draft"},"after":null}',
  )
  assert.equal(second.warehouse.metrics.rowsRead, 2)
  assert.equal(second.archive.metrics.rowsWritten, 1)
  const last = await pass()
  assert.equal(last.mirror.metrics.deliveries, 0)
  assert.equal(last.apply.metrics.deliveries, 0)
  assert.equal(last.warehouse.metrics.commits, 0)
  assert.deepEqual(await duckdb.query('SELECT * FROM orders'), [{ id: 9007199254740993n, status: 'paid' }])
})
