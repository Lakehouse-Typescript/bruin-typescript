import { strict as assert } from 'node:assert'
import { mkdir, mkdtemp, readdir, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { dirname, join, relative } from 'node:path'
import test from 'node:test'
import { discoverPipelines } from '../dist/discover.js'

async function repository(t, names) {
  const root = await mkdtemp(join(tmpdir(), 'bruin-discover-'))
  t.after(() => rm(root, { recursive: true, force: true }))
  for (const name of names) {
    const file = join(root, name)
    await mkdir(dirname(file), { recursive: true })
    await writeFile(file, '')
  }
  return root
}

test('repository discovery is read-only, deterministic and stops below a pipeline root', async (t) => {
  const root = await repository(t, [
    'z/sales/pipeline.yaml',
    'z/sales/assets/fixture/pipeline.yml',
    'a/pipeline.yaml',
    'a/pipeline.yml',
    'unrelated/README.md',
    'nested/.venv/project/pipeline.yml',
    'dist/pipeline.yaml',
    'nested/node_modules/demo/pipeline.yml',
    '.cache/pipeline.yml',
    'nested/coverage/project/pipeline.yml',
  ])
  await symlink(root, join(root, 'z', 'loop'), 'dir')
  await symlink(join(root, 'a', 'pipeline.yml'), join(root, 'unrelated', 'pipeline.yml'), 'file')
  const tree = async () =>
    (await readdir(root, { recursive: true, withFileTypes: true }))
      .map((entry) => join(entry.parentPath, entry.name))
      .sort()
  const before = await tree()
  const expected = [join(root, 'a/pipeline.yml'), join(root, 'z/sales/pipeline.yaml')]
  assert.deepEqual(await discoverPipelines(relative(process.cwd(), root)), expected)
  assert.deepEqual(await discoverPipelines(root), expected)
  assert.deepEqual(await tree(), before)
})

test('asset and explicit pipeline file paths stay intact and subdirectories resolve to their enclosing pipeline', async (t) => {
  const root = await repository(t, [
    'sales/pipeline.yml',
    'sales/pipeline.yaml',
    'sales/assets/sub/orders.sql',
    'other/pipeline.yml',
  ])
  const asset = join(root, 'sales/assets/sub/orders.sql')
  const explicit = join(root, 'sales/pipeline.yaml')
  assert.deepEqual(await discoverPipelines(relative(process.cwd(), asset)), [asset])
  assert.deepEqual(await discoverPipelines(explicit), [explicit])
  assert.deepEqual(await discoverPipelines(dirname(asset)), [join(root, 'sales/pipeline.yml')])
  assert.deepEqual(await discoverPipelines(join(root, 'other')), [join(root, 'other/pipeline.yml')])
})

test('empty directories, missing paths and direct symlinks report their location', async (t) => {
  const root = await repository(t, ['nested/readme.txt'])
  await assert.rejects(
    discoverPipelines(root),
    (error) => error.message.includes(root) && /No pipeline/.test(error.message),
  )
  await assert.rejects(discoverPipelines(join(root, 'missing')), { code: 'ENOENT' })
  const link = join(root, 'alias')
  await symlink(join(root, 'nested'), link, 'dir')
  await assert.rejects(discoverPipelines(link), /regular file or directory/)
})
