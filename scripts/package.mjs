import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { existsSync } from 'node:fs'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'

const root = fileURLToPath(new URL('../', import.meta.url))
const dir = await mkdtemp(join(tmpdir(), 'bruin-consumer-'))
const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith('BRUIN_')))

function command(file, args, cwd = dir) {
  return execFileSync(file, args, {
    cwd,
    env,
    encoding: 'utf8',
    timeout: 120_000,
    stdio: ['ignore', 'pipe', 'inherit'],
  }).trim()
}

function checkContents(files) {
  const paths = new Set(files.map(({ path }) => path))
  for (const required of [
    'package.json',
    'LICENSE',
    'NOTICE',
    'dist/index.js',
    'dist/index.d.ts',
    'dist/cli.js',
    'examples/orders.mjs',
    'examples/integrations.mjs',
    'examples/replication.mjs',
    'examples/recovery.mjs',
    'README.md',
    'GUIDE.md',
    'FEATURES.md',
    'REPLICATION.md',
  ]) {
    assert(paths.has(required), `Missing ${required} in the package`)
  }
  for (const path of paths) {
    if (
      [
        'package.json',
        'LICENSE',
        'NOTICE',
        'README.md',
        'GUIDE.md',
        'FEATURES.md',
        'REPLICATION.md',
      ].includes(path)
    )
      continue
    const source = /^dist\/(.+?)\.(?:js|d\.ts)$/.exec(path)
    if (source && existsSync(join(root, 'src', source[1] + '.ts'))) continue
    if (/^examples\/(?:[\w-]+\/)*[\w.-]+\.(?:mjs|sql|ya?ml|csv)$/.test(path) && !path.includes('/.')) continue
    assert.fail(`Unexpected file in package: ${path}`)
  }
}

const consumer = `import assert from 'node:assert/strict'
import { Check } from 'deequ-typescript'
import {
  definePipeline, runPipeline, DuckDBExecutor, deequExecutor, openLineageEvents,
  type AssetExecutor, type RunResult,
} from 'bruin-typescript'

const pipeline = definePipeline({
  name: 'store',
  assets: [
    { name: 'orders', sql: 'SELECT 42 AS id', materialization: { type: 'table' } },
    { name: 'verified', type: 'deequ', depends: ['orders'] },
  ],
})
const duckdb = new DuckDBExecutor()
try {
  const deequ: AssetExecutor = deequExecutor(
    () => duckdb.query('SELECT id FROM orders'),
    [new Check('error', 'order IDs').isUnique('id')],
  )
  const result: RunResult = await runPipeline(pipeline, { duckdb, executors: { deequ } })
  assert.ok(result.ok, JSON.stringify(result.state))
  assert.equal(result.summary.column_test?.succeeded, 1)
  assert.equal((await duckdb.query('SELECT id FROM orders'))[0]?.id, 42)
  const events = openLineageEvents(pipeline, result)
  assert.equal(events.at(-1)?.eventType, 'COMPLETE')
  assert.ok(events.some(event => event.inputs?.[0]?.inputFacets?.dataQualityAssertions?.assertions[0]?.success))
} finally {
  await duckdb.close()
}
`

try {
  const [archive] = JSON.parse(
    command('npm', ['pack', '--silent', '--json', '--pack-destination', dir], root),
  )
  checkContents(archive.files)
  const { devDependencies } = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'))
  await writeFile(
    join(dir, 'package.json'),
    JSON.stringify({
      private: true,
      type: 'module',
      dependencies: { [archive.name]: 'file:./' + archive.filename },
      devDependencies: {
        typescript: devDependencies.typescript,
        '@types/node': devDependencies['@types/node'],
      },
    }),
  )
  command('npm', [
    'install',
    '--registry=https://registry.npmjs.org/',
    '--ignore-scripts',
    '--no-audit',
    '--no-fund',
    '--prefer-offline',
    '--package-lock',
    '--include=dev',
    '--include=optional',
  ])

  const { packages } = JSON.parse(await readFile(join(dir, 'package-lock.json'), 'utf8'))
  for (const [path, dependency] of Object.entries(packages)) {
    if (!path || path === 'node_modules/' + archive.name) continue
    assert.match(dependency.resolved, /^https:\/\/registry\.npmjs\.org\//, `Unexpected source for ${path}`)
  }

  const bin = (name) => join(dir, 'node_modules', '.bin', name)
  const installed = join(dir, 'node_modules', archive.name)
  for (const { path } of archive.files) {
    if (path.startsWith('dist/') || path.startsWith('examples/')) {
      const contents = await readFile(join(installed, path), 'utf8')
      assert(!contents.includes(root), `Local workspace path in ${path}`)
    }
  }
  await writeFile(join(dir, 'consumer.mts'), consumer)
  command(bin('tsc'), [
    '--strict',
    '--exactOptionalPropertyTypes',
    '--noUncheckedIndexedAccess',
    '--target',
    'ES2023',
    '--module',
    'NodeNext',
    '--moduleResolution',
    'NodeNext',
    '--types',
    'node',
    'consumer.mts',
  ])
  command(process.execPath, ['consumer.mjs'])
  const demo = (name) => command(process.execPath, [join(installed, 'examples', name + '.mjs')])
  assert.match(demo('orders'), /Berlin/)
  assert.match(demo('integrations'), /Revenue: 500 cents/)

  const cli = (...args) => command(bin('bruin-ts'), args)
  const json = (...args) => JSON.parse(cli(...args, '-o', 'json'))
  assert.equal(cli('--version'), archive.version)
  assert.equal(cli('-h'), cli('--help'))
  assert.match(cli('--help'), /^Usage: bruin-ts[\s\S]+validate[\s\S]+run[\s\S]+query/)
  const project = join(dir, 'orders project')
  cli('init', 'duckdb', project)
  assert.equal(json('validate', project).valid, true)
  assert.equal(json('unit-test', project).tests[0]?.status, 'succeeded')
  assert.equal(json('run', project).ok, true)
  const report = json('query', project, '-q', 'select * from analytics.report')
  assert.deepEqual(report.map((row) => [row.city, String(row.revenue_cents)]).sort(), [
    ['Berlin', '1600'],
    ['Oslo', '225'],
  ])
  console.log(`Verified ${archive.filename}, strict TypeScript consumer, packaged demos and CLI report.`)
} finally {
  await rm(dir, { recursive: true, force: true })
}
