import assert from 'node:assert/strict'
import { readFile, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import test from 'node:test'
import { definePipeline, runPipeline, slingExecutor, transferiaExecutor } from 'bruin-typescript'
import { workspace } from './optional.mjs'

test('invalid run IDs fail before any asset or checkpoint write', async (t) => {
  const root = await workspace(t)
  const stateFile = join(root, 'state.json')
  const pipeline = definePipeline({ name: 'shop', root, assets: [{ name: 'export', type: 'sling' }] })
  for (const runId of ['', '  ', 42, null]) {
    await assert.rejects(
      runPipeline(pipeline, { stateFile, runId, executors: { sling: assert.fail } }),
      /runId must be a non-empty string/,
    )
  }
  await assert.rejects(readFile(stateFile), { code: 'ENOENT' })
})

test('resuming a downstream replication uses the same rendered path and skips the completed producer', async (t) => {
  const root = await workspace(t)
  const stateFile = join(root, 'state.json')
  const parameters = { file: '{{ run_id }}.parquet' }
  const pipeline = definePipeline({
    name: 'shop',
    root,
    assets: [
      { name: 'export', type: 'sling', parameters },
      { name: 'read', type: 'consumer', depends: ['export'], parameters },
    ],
  })
  let writes = 0,
    reads = 0
  const executors = {
    sling: slingExecutor(
      async (path) => {
        writes++
        await writeFile(path, 'orders', { flag: 'wx' })
        return { streams: [{}], rowsRead: 1, rowsWritten: 1 }
      },
      ({ asset }) => ({ replication: join(root, asset.parameters.file) }),
    ),
    consumer: async ({ asset }) => {
      if (++reads === 1) throw Error('interrupted')
      assert.equal(await readFile(join(root, asset.parameters.file), 'utf8'), 'orders')
    },
  }
  const options = { stateFile, executors }
  const first = await runPipeline(pipeline, options)
  assert.equal(first.ok, false)
  const state = await readFile(stateFile, 'utf8')
  await assert.rejects(
    runPipeline(pipeline, { ...options, resume: true, runId: 'different' }),
    /original run ID/,
  )
  assert.equal(await readFile(stateFile, 'utf8'), state)
  const resumed = await runPipeline(pipeline, { ...options, resume: true })
  assert.equal(resumed.ok, true, JSON.stringify(resumed.state))
  assert.equal(resumed.run_id, first.run_id)
  assert.equal(writes, 1)
  assert.equal(reads, 2)
})

test('incomplete transfer passes block consumers and malformed resume data stays intact', async (t) => {
  const root = await workspace(t)
  const stateFile = join(root, 'run.json')
  const pipeline = definePipeline({
    name: 'events',
    root,
    assets: [
      { name: 'transfer', type: 'transferia' },
      { name: 'report', type: 'report', depends: ['transfer'] },
    ],
  })
  const options = {
    stateFile,
    executors: {
      transferia: transferiaExecutor(
        async () => ({ busy: 1 }),
        () => ({ job: {}, store: {} }),
      ),
      report: assert.fail,
    },
  }
  const result = await runPipeline(pipeline, options)
  assert.equal(result.ok, false)
  assert.deepEqual(
    result.state.map((s) => s.status),
    ['failed', 'upstream_failed'],
  )
  assert.match(result.state[0].error, /busy partitions/)
  const state = JSON.parse(await readFile(stateFile, 'utf8'))
  for (const invalid of [null, false, { ...state, parameters: {} }]) {
    const bytes = JSON.stringify(invalid)
    await writeFile(stateFile, bytes)
    await assert.rejects(runPipeline(pipeline, { ...options, resume: true }), /Run state/)
    assert.equal(await readFile(stateFile, 'utf8'), bytes)
  }
})
