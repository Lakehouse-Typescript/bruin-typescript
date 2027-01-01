import assert from 'node:assert/strict'
import { link, mkdir, mkdtemp, readFile, readdir, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, relative } from 'node:path'
import { test } from 'node:test'
import { assertOutputPaths } from '../dist/output-path.js'
import { definePipeline } from '../dist/project.js'

async function scenario(t) {
  const parent = await mkdtemp(join(tmpdir(), 'bruin-paths-'))
  t.after(() => rm(parent, { recursive: true, force: true }))
  const root = join(parent, 'shop')
  await mkdir(join(root, 'assets', 'nested'), { recursive: true })
  await mkdir(join(root, 'macros', 'sales'), { recursive: true })
  await writeFile(join(parent, '.bruin.yml'), 'credentials')
  await writeFile(join(root, 'macros', 'sales', 'city.sql'), 'macro')
  await writeFile(join(root, 'source.csv'), 'input')
  const pipeline = definePipeline({
    name: 'shop',
    root,
    databases: { warehouse: 'warehouse.duckdb', local: ':memory:' },
    sources: { csv: { type: 'csv', path: 'source.csv' } },
    assets: [
      {
        name: 'orders',
        type: 'duckdb.seed',
        file: 'assets/nested/orders.asset.yml',
        parameters: { path: '../input.csv' },
      },
      { name: 'report', sql: 'SELECT * FROM orders', file: 'assets/report.sql' },
    ],
  })
  return {
    parent,
    root,
    pipeline,
    guard: (paths, options = {}) => assertOutputPaths(pipeline, options, paths),
  }
}

test('protects databases, seed paths, declared sources, project inputs and CLI overrides', async (t) => {
  const { root, guard } = await scenario(t)
  for (const input of [
    'warehouse.duckdb',
    'warehouse.duckdb.wal',
    'source.csv',
    'assets/input.csv',
    'assets/nested/orders.asset.yml',
    'assets/report.sql',
    'pipeline.yml',
    'pipeline.yaml',
    '../.bruin.yml',
    'macros/sales/city.sql',
  ]) {
    assert.throws(() => guard([join(root, input)]), /Output path.*conflicts/, input)
  }
  const override = join(root, 'new.duckdb')
  for (const key of ['database', 'executorFile', 'configFile']) {
    assert.throws(() => guard([override], { [key]: relative(process.cwd(), override) }), /conflicts/)
  }
  assert.throws(
    () => guard([undefined, join(root, 'result.json'), join(root, 'a', '..', 'result.json')]),
    /another output/,
  )
  assert.throws(() => guard(['']), /non-empty/)
  assert.doesNotThrow(() =>
    guard([undefined, join(root, 'state', 'checkpoint.json'), join(root, 'state', 'events.json')]),
  )
  assert.deepEqual(await readdir(root), ['assets', 'macros', 'source.csv'])
})

test('canonicalizes linked parent directories, dangling links and hardlinks before any output exists', async (t) => {
  const { root, parent, guard } = await scenario(t)
  const alias = join(parent, 'alias')
  await symlink(root, alias, 'dir')
  const missing = join(alias, 'state', 'new', 'result.json')
  assert.throws(() => guard([missing, join(root, 'state', 'new', 'result.json')]), /another output/)
  assert.throws(() => guard([join(alias, 'warehouse.duckdb')]), /DuckDB database/)
  await symlink('warehouse.duckdb', join(root, 'report.json'))
  assert.throws(() => guard([join(root, 'report.json')]), /DuckDB database/)
  await link(join(root, 'source.csv'), join(root, 'report-hardlink'))
  assert.throws(() => guard([join(root, 'report-hardlink')]), /source file/)
  assert.equal(await readFile(join(root, 'source.csv'), 'utf8'), 'input')
  assert.equal(await readFile(join(parent, '.bruin.yml'), 'utf8'), 'credentials')
})

test('ignores absent outputs and remote seeds, with local source paths relative to the pipeline', async (t) => {
  const { root, pipeline } = await scenario(t)
  pipeline.assets[0].file = undefined
  pipeline.assets[0].parameters.path = 'local.csv'
  assert.throws(() => assertOutputPaths(pipeline, {}, [join(root, 'local.csv')]), /seed file/)
  pipeline.assets[0].parameters.path = 'https://example.org/orders.csv'
  assert.doesNotThrow(() =>
    assertOutputPaths(pipeline, { database: ':memory:' }, [undefined, join(root, 'orders.csv')]),
  )
  assert.doesNotThrow(() => assertOutputPaths(pipeline, {}, []))
})
