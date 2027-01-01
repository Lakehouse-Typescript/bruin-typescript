#!/usr/bin/env node
import { randomUUID } from 'node:crypto'
import { cp, mkdir, readFile, readdir, writeFile } from 'node:fs/promises'
import { join, resolve } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import { discoverPipelines } from './discover.js'
import { help, parseCLI } from './cli-options.js'
import { DuckDBExecutor, materializeSQL } from './duckdb.js'
import { asDuckDBAsset } from './ingest.js'
import { openLineageEvents } from './integrations.js'
import { databaseFor, lineage, planPipeline, validatePipeline } from './plan.js'
import { loadPipeline } from './project.js'
import { runWithFiles } from './run.js'
import { body } from './sql.js'
import { json, saveState } from './state.js'
import type { RunResult } from './types.js'
import { runUnitTests } from './unit.js'
import { runBackfill } from './backfill.js'
import type { BackfillRange } from './window.js'

function safeId(id: string) {
  if (!/^[\w][\w.-]*$/.test(id))
    throw new Error('Use letters, digits, dots, underscores or dashes for the run ID')
  return id
}

async function init(args: string[]) {
  const [first, second] = args
  if (args.length > 2 || (second && first !== 'duckdb'))
    throw new Error('Usage: bruin-ts init duckdb <folder>')
  const folder = resolve(second ?? (first === 'duckdb' ? 'duckdb' : first) ?? 'orders')
  await mkdir(folder, { recursive: true })
  if ((await readdir(folder)).length) throw new Error(`Choose an empty folder: ${folder}`)
  const example = fileURLToPath(new URL('../examples/orders/', import.meta.url))
  for (const file of ['pipeline.yml', 'assets', 'macros']) {
    await cp(join(example, file), join(folder, file), { recursive: true, force: false, errorOnExist: true })
  }
  await writeFile(
    join(folder, '.bruin.yml'),
    `default_environment: local
environments:
  local:
    connections:
      duckdb:
        - name: duckdb-default
          path: orders.duckdb
`,
    { flag: 'wx' },
  )
  await writeFile(join(folder, '.gitignore'), '.bruin.yml\n*.duckdb\n*.duckdb.wal\nlogs/\n', { flag: 'wx' })
  return folder
}

function runText(run: RunResult) {
  const lines = [`${run.pipeline}  ${run.run_id}`]
  for (const asset of run.state) {
    lines.push(`  ${asset.status.padEnd(16)} ${asset.name}`)
    for (const task of asset.tasks) {
      if (task.status === 'failed')
        lines.push(`    ${task.blocking === false ? 'warning' : 'error'}  ${task.error ?? task.name}`)
    }
  }
  lines.push(run.ok ? 'Run succeeded' : 'Run failed or interrupted')
  return lines.join('\n')
}

async function main(args: string[]) {
  const { command, paths, output, options, config, values, limit } = parseCLI(args)
  const print = (value: unknown, plain: string) => console.log(output === 'json' ? json(value) : plain)
  if (values.version || command === 'version') {
    const { version } = JSON.parse(await readFile(new URL('../package.json', import.meta.url), 'utf8'))
    return print({ version }, version)
  }
  if (values.help || !command || command === 'help') return console.log(help)
  if (command === 'init') {
    const root = await init(paths)
    return print({ root }, `Created ${root}\nRun bruin-ts run "${root}"`)
  }
  if (!['validate', 'plan', 'lineage', 'render', 'run', 'query', 'unit-test', 'backfill'].includes(command)) {
    throw new Error(`Unknown command: ${command}. Use bruin-ts --help.`)
  }
  if (paths.length > 1 || (paths.length && values.asset)) throw new Error('Supply one pipeline or asset path')
  const path = values.asset ?? paths[0] ?? '.'
  const controller = new AbortController()
  for (const signal of ['SIGINT', 'SIGTERM'] as const) {
    process.once(signal, () => controller.abort(new Error(`Received ${signal}`)))
  }
  options.signal = controller.signal
  if (command === 'validate' || command === 'unit-test') {
    const reports = []
    const tests = []
    for (const project of await discoverPipelines(path)) {
      const pipeline = await loadPipeline(project, config)
      if (command === 'validate') {
        reports.push(await validatePipeline(pipeline, { ...options, fast: values.fast }))
      } else {
        let assets = options.target ? [options.target] : undefined
        if (
          options.selector !== undefined ||
          options.tags ||
          options.excludeTags ||
          options.upstream ||
          options.downstream
        ) {
          const plan = await planPipeline(pipeline, options)
          assets = plan.steps.filter((step) => step.selected).map((step) => step.asset.name)
        }
        const result = await runUnitTests(pipeline, {
          ...options,
          assets,
          name: values.name,
          engine: values.engine === 'duckdb' ? 'duckdb' : undefined,
        })
        for (const test of result.tests) tests.push({ ...test, pipeline: pipeline.name })
      }
    }
    if (command === 'validate') {
      const messages = reports.flatMap((r) => [
        `${r.name} is valid (${r.assets.length} assets)`,
        ...r.warnings.map((w) => '  warning  ' + w),
      ])
      return print(
        reports.length === 1 ? reports[0] : { valid: true, pipelines: reports },
        messages.join('\n'),
      )
    }
    const ok = tests.every((t) => t.status === 'succeeded')
    if (!ok) process.exitCode = 1
    return print(
      { ok, tests },
      tests
        .map((t) => `${t.status}  ${t.pipeline} / ${t.asset} / ${t.name}${t.error ? ': ' + t.error : ''}`)
        .join('\n') || 'No unit tests found',
    )
  }
  const pipeline = await loadPipeline(path, config)
  if (command === 'query') {
    const target = options.target ?? pipeline.target
    const asset = target
      ? (await planPipeline(pipeline, options)).steps.find((s) => s.asset.name === target)?.asset
      : undefined
    let query = values.query ?? asset?.sql
    if (!query) throw new Error('Supply -q SQL or the path to a SQL asset')
    if (limit) query = `SELECT * FROM (\n${body(query)}\n) AS results LIMIT ${limit}`
    const database = databaseFor(
      pipeline,
      values.connection ?? asset?.connection ?? pipeline.default_connections?.duckdb,
      options.database,
    )
    const db = new DuckDBExecutor()
    try {
      const rows = await db.query(query, database, controller.signal)
      if (output === 'json') console.log(json(rows))
      else console.table(rows)
    } finally {
      await db.close()
    }
    return
  }
  const logs = join(pipeline.root, 'logs')
  if (command === 'backfill' || (command === 'run' && !values['dry-run'])) {
    if (values.executors && !values['dry-run']) {
      const mod = await import(pathToFileURL(resolve(values.executors)).href)
      const handlers = mod.default ?? mod.executors
      if (
        !handlers ||
        typeof handlers !== 'object' ||
        Object.values(handlers).some((fn) => typeof fn !== 'function')
      ) {
        throw new Error('Export an object of executor functions from the module')
      }
      options.executors = handlers
    }
    if (command === 'backfill') {
      const id = safeId(
        typeof values.continue === 'string' ? values.continue : (options.runId ?? randomUUID()),
      )
      const stateDir = join(values['state-dir'] ?? join(logs, 'backfills'), id)
      if (!values['dry-run'] && output !== 'json') console.error(`Backfill ${id}`)
      const result = await runBackfill(pipeline, {
        ...options,
        runId: id,
        stateDir,
        partition: values.partition as BackfillRange['partition'],
        timezone: values.timezone,
        dryRun: values['dry-run'],
        onFailure: values['on-failure'] as 'stop' | 'continue' | undefined,
      })
      if (!result.ok) process.exitCode = 1
      return print(
        result,
        [
          `Backfill ${result.backfill_id}`,
          ...result.partitions.map(
            (p) => `${p.startDate}  ${p.endDate}  ${p.status}${p.error ? ': ' + p.error : ''}`,
          ),
        ].join('\n'),
      )
    }
    const dir =
      values['state-dir'] ?? join(logs, 'runs', encodeURIComponent(pipeline.name).replaceAll('.', '%2E'))
    if (values['no-log-file'] && options.resume) throw new Error('--continue needs the stored run log')
    if (!values['no-log-file']) options.stateFile = join(dir, '.latest.json')
    if (options.runId !== undefined) safeId(options.runId)
    const report = (runId: string) => join(dir, safeId(runId) + '.json')
    const result = await runWithFiles(pipeline, options, {
      configFile: config.configFile,
      executorFile: values.executors,
      outputs: (id) => [values['no-log-file'] ? undefined : report(id), values.openlineage],
    })
    if (!result.ok) process.exitCode = 1
    if (!values['no-log-file']) await saveState(report(result.run_id), result)
    if (values.openlineage) {
      const lines = openLineageEvents(pipeline, result)
        .map((event) => json(event))
        .join('\n')
      await writeFile(values.openlineage, lines + '\n', { mode: 0o600 })
    }
    return print(result, runText(result))
  }
  const plan = await planPipeline(pipeline, options)
  const selected = plan.steps.filter((s) => s.selected)
  if (command === 'render') {
    const rendered = selected.map(({ asset, window }) => {
      const logical = asset.type === 'ingestr' ? asDuckDBAsset(pipeline, asset) : asset
      const sql =
        logical.type === 'duckdb.sql' || logical.type === 'duckdb.seed'
          ? values['raw-query']
            ? logical.sql
            : materializeSQL(logical, window)
          : logical.sql
      return { name: asset.name, sql, parameters: logical.parameters }
    })
    return print(
      rendered,
      rendered
        .map((r) => (rendered.length > 1 ? '-- ' + r.name + '\n' : '') + (r.sql ?? json(r.parameters, true)))
        .join('\n\n'),
    )
  }
  if (command === 'lineage') {
    const rows = selected.map(({ asset }) => lineage(plan, asset.name, values.full))
    return print(
      rows,
      rows
        .map(
          (row) =>
            `${row.name}\n  upstream    ${row.upstream.join(', ') || '(none)'}\n  downstream  ${row.downstream.join(', ') || '(none)'}`,
        )
        .join('\n'),
    )
  }
  const rows = selected.map(({ asset, depends }) => ({
    name: asset.name,
    type: asset.type,
    depends,
    enabled: asset.enabled ?? true,
  }))
  print(
    { pipeline: pipeline.name, steps: rows },
    rows
      .map(
        (r) =>
          `${r.name}  ${r.type}${r.enabled ? '' : ' (disabled)'}${r.depends.length ? '  after ' + r.depends.join(', ') : ''}`,
      )
      .join('\n'),
  )
}

const args = process.argv.slice(2)
main(args).catch((error) => {
  const message = error instanceof Error ? error.message : String(error)
  if (
    args.some(
      (arg, i) =>
        ['--json', '--output=json', '-o=json'].includes(arg) ||
        (['-o', '--output'].includes(arg) && args[i + 1] === 'json'),
    )
  )
    console.log(json({ error: message }))
  else console.error(message)
  process.exitCode = 1
})
