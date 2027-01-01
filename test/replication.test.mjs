import assert from 'node:assert/strict'
import test from 'node:test'
import { olakeExecutor, slingExecutor, transferiaExecutor } from '../dist/replication.js'

const context = { signal: new AbortController().signal, attempt: 1 }
const result = { claimed: 2, busy: 0, records: 5, changes: 4, deliveries: 3, retries: 1 }

test('Sling uses fresh rendered settings for each attempt and keeps stream data out of metrics', async () => {
  const calls = []
  const options = Object.freeze({ threads: 2 })
  const execute = slingExecutor(
    async (input, config) => {
      assert.deepEqual(config, { ...options, signal: context.signal })
      calls.push(input)
      if (calls.length === 1) throw Error('interrupted')
      return { rowsRead: 4, rowsWritten: 3, streams: [{ watermark: 9007199254740993n }] }
    },
    async ({ attempt }) => ({ replication: { attempt }, options }),
  )
  await assert.rejects(execute(context), /interrupted/)
  assert.deepEqual(await execute({ ...context, attempt: 2 }), {
    metrics: { streams: 1, rowsRead: 4, rowsWritten: 3 },
  })
  assert.deepEqual(calls, [{ attempt: 1 }, { attempt: 2 }])
})

test('OLake forwards callbacks and reports totals across streams without persisting receipts', async () => {
  const job = {}
  const committed = []
  const execute = olakeExecutor(
    async (input, options) => {
      assert.equal(input, job)
      assert.equal(options.signal, context.signal)
      const streams = [{ receipt: { token: 'example' } }, { receipt: null }]
      await options.onCommit(streams[0])
      return { streams, read: 8, written: 7, commits: 2 }
    },
    () => ({ job, options: { onCommit: (stream) => committed.push(stream.receipt.token) } }),
  )
  assert.deepEqual(await execute(context), {
    metrics: { streams: 2, rowsRead: 8, rowsWritten: 7, commits: 2 },
  })
  assert.deepEqual(committed, ['example'])
})

test('Transferia requires a complete pass before downstream tasks can start', async () => {
  const store = {}
  let busy = 1
  const execute = transferiaExecutor(
    async (input, actualStore, options) => {
      assert.equal(input.id, 'apply')
      assert.equal(actualStore, store)
      assert.equal(options.signal, context.signal)
      return { ...result, busy }
    },
    () => ({ job: { id: 'apply' }, store }),
  )
  await assert.rejects(execute(context), /busy partitions/)
  busy = 0
  assert.deepEqual(await execute({ ...context, attempt: 2 }), {
    metrics: { claimed: 2, records: 5, changes: 4, deliveries: 3, retries: 1 },
  })
})

test('checks-only runs and cancelled attempts leave replication jobs unopened', async () => {
  for (const create of [slingExecutor, olakeExecutor, transferiaExecutor]) {
    const controller = new AbortController()
    const stop = new Error('stop')
    const execute = create(assert.fail, () => {
      controller.abort(stop)
      return {}
    })
    assert.equal(await execute({ ...context, only: 'checks' }), undefined)
    assert.equal(controller.signal.aborted, false)
    await assert.rejects(execute({ ...context, signal: controller.signal }), (error) => error === stop)
    await assert.rejects(
      create(assert.fail, assert.fail)({ ...context, signal: controller.signal }),
      (error) => error === stop,
    )
  }
})

test('either the caller or pipeline can cancel an active sync even if its runner returns success', async () => {
  for (const cancelLocal of [true, false]) {
    const pipeline = new AbortController()
    const local = new AbortController()
    const reason = new Error('stopping sync')
    const execute = olakeExecutor(
      async (_, { signal }) => {
        assert.equal(signal.aborted, false)
        ;(cancelLocal ? local : pipeline).abort(reason)
        assert.equal(signal.reason, reason)
        return { streams: [], read: 0, written: 0, commits: 0 }
      },
      () => ({ job: {}, options: { signal: local.signal } }),
    )
    await assert.rejects(execute({ ...context, signal: pipeline.signal }), (error) => error === reason)
  }
})

test('invalid replication counters cannot produce a successful result', async () => {
  for (const rowsWritten of [-1, 0.1, NaN, 9007199254740992, undefined]) {
    const execute = slingExecutor(
      async () => ({ streams: [], rowsRead: 0, rowsWritten }),
      () => ({ replication: {} }),
    )
    await assert.rejects(execute(context), /rowsWritten/)
  }
})
