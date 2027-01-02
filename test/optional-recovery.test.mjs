import assert from 'node:assert/strict'
import test from 'node:test'
import { optional } from './optional.mjs'

const dependencies = { ...optional('lakeflow/checkpoints'), ...optional('lakeflow/replay') }

test(
  'lost order acknowledgements reuse receipts and preserve the corrected DuckDB rollup',
  dependencies,
  async () => {
    const { recover } = await import('../examples/recovery.mjs')
    const { first, repeated } = await recover()
    assert.deepEqual(first.metrics, {
      lostAcks: 4,
      restarts: 4,
      publications: 12,
      archived: 4,
      reused: 4,
      nextOffset: '9007199254740997',
    })
    assert.deepEqual(first.rows, [
      { city: 'Berlin', cents: 1200n },
      { city: 'Oslo', cents: 225n },
    ])
    assert.deepEqual(repeated.rows, first.rows)
    assert.deepEqual(repeated.metrics, {
      lostAcks: 0,
      restarts: 0,
      publications: 0,
      archived: 0,
      reused: 0,
      nextOffset: first.metrics.nextOffset,
    })
  },
)

test('a bad recovered order fails its quality gate before revenue runs', dependencies, async () => {
  const { recover } = await import('../examples/recovery.mjs')
  await assert.rejects(recover([{ id: 1, revision: 1, city: 'Berlin', cents: -100 }]), (error) => {
    assert.match(error.message, /non_negative/)
    assert.deepEqual(
      error.cause.state.map((asset) => asset.status),
      ['succeeded', 'failed', 'upstream_failed'],
    )
    return true
  })
})
