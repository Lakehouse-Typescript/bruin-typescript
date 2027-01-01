import { parseArgs } from 'node:util'
import { resolve } from 'node:path'
import type { RunOptions } from './run.js'
import type { Variables } from './types.js'

export const help = `Usage: bruin-ts <command> [path] [options]

  init [duckdb] <path>    Create a runnable orders pipeline in an empty folder
  validate [path]         Check definitions and bind SQL locally (--fast for syntax only)
  plan [path]             Print the selected execution order
  lineage [path]          Show upstream and downstream assets, optionally --full
  render [path]           Print materialized SQL, or use --raw-query
  run [path]              Execute a pipeline or an asset
  backfill [path]         Run calendar partitions in order
  unit-test [path]        Run SQL transformations on isolated fixtures
  query [path] -q SQL     Query the configured DuckDB database
  version                 Print the installed version
  -h, --help              Show command help
  -v, --version           Print the installed version

Path defaults to the current directory. Paths can point to an asset or pipeline file.
  -e, --environment NAME    --config-file FILE        --database FILE
  -o, --output plain|json   --var KEY=JSON            --full-refresh
  --start-date DATE         --end-date DATE           --target NAME
  --apply-interval-modifiers
  --selector EXPR           --upstream                --downstream
  --tag TAG                 --exclude-tag TAG         --no-infer

Run options
  --workers N               --only main|checks        --timeout SECONDS
  --continue                --state-dir DIR           --dry-run
  --no-log-file             --openlineage FILE        --executors MODULE

Backfills
  --partition daily|hourly|weekly|monthly|yearly|6h|90m
  --timezone ZONE           --on-failure stop|continue
  --continue ID             --dry-run

Examples
  bruin-ts init duckdb shop
  bruin-ts run shop --selector '+analytics.report' --var minimum_cents=200
  bruin-ts query shop -q 'SELECT * FROM analytics.report ORDER BY position'`

const str = { type: 'string' } as const
const bool = { type: 'boolean' } as const
const list = { type: 'string', multiple: true } as const
const flags = {
  fast: bool,
  help: { ...bool, short: 'h' },
  version: { ...bool, short: 'v' },
  output: { ...str, short: 'o' },
  json: bool,
  environment: { ...str, short: 'e' },
  env: str,
  'config-file': str,
  'start-date': str,
  'end-date': str,
  database: str,
  var: list,
  'full-refresh': bool,
  tag: list,
  'exclude-tag': list,
  selector: str,
  upstream: bool,
  downstream: bool,
  target: str,
  'no-infer': bool,
  'raw-query': bool,
  'apply-interval-modifiers': bool,
  full: bool,
  workers: str,
  only: str,
  'dry-run': bool,
  'no-log-file': bool,
  'state-dir': str,
  timeout: { ...str, short: 't' },
  openlineage: str,
  executors: str,
  partition: str,
  timezone: str,
  'on-failure': str,
  connection: { ...str, short: 'c' },
  query: { ...str, short: 'q' },
  asset: str,
  limit: { ...str, short: 'l' },
  name: str,
  engine: str,
  'no-color': bool,
} as const

function positive(value: string | undefined, flag: string) {
  if (value === undefined) return undefined
  if (!/^[1-9]\d*$/.test(value) || !Number.isSafeInteger(Number(value)))
    throw new Error(`--${flag} requires a positive integer`)
  return Number(value)
}

function object(text: string): Variables {
  const values: unknown = JSON.parse(text)
  if (typeof values !== 'object' || !values || Array.isArray(values))
    throw new Error('Expected a JSON object of variables')
  return values as Variables
}

function variables(entries: string[] = []) {
  let vars = object(process.env.BRUIN_VARS ?? '{}')
  for (const entry of entries) {
    if (entry.trimStart().startsWith('{')) {
      vars = { ...vars, ...object(entry) }
      continue
    }
    const at = entry.indexOf('=')
    if (at < 1) throw new Error('Use --var KEY=JSON or --var with a JSON object')
    const key = entry.slice(0, at).trim()
    const value = entry.slice(at + 1)
    let parsed: unknown
    try {
      parsed = JSON.parse(value)
    } catch {
      parsed = value
    }
    vars = { ...vars, [key]: parsed }
  }
  return vars
}

export function parseCLI(args: string[]) {
  // --continue takes an ID only on backfills. Allow global options before the command.
  const first = args[0]?.startsWith('-')
    ? parseArgs({ args, options: flags, allowPositionals: true, strict: false }).positionals[0]
    : args[0]
  const { values, positionals } = parseArgs({
    args,
    allowPositionals: true,
    options: { ...flags, continue: first === 'backfill' ? str : bool },
  })
  const [command, ...paths] = positionals
  if (paths.some((path) => !path.trim()) || (values.asset !== undefined && !values.asset.trim()))
    throw new Error('Supply a non-empty path')
  if (values.target !== undefined && !values.target.trim()) throw new Error('Supply a non-empty --target')
  if (typeof values.continue === 'string' && !values.continue.trim())
    throw new Error('Supply a non-empty backfill ID for --continue')
  if (command === 'run' && values.continue && values['dry-run'])
    throw new Error('Run does not support --continue with --dry-run')
  const output = values.json ? 'json' : (values.output ?? 'plain')
  if (output !== 'plain' && output !== 'json') throw new Error('Use --output plain or json')
  if (values.only !== undefined && values.only !== 'main' && values.only !== 'checks')
    throw new Error('Use --only main or checks')
  if (values.engine !== undefined && values.engine !== 'duckdb')
    throw new Error('Use --engine duckdb for local unit tests')
  if (values['on-failure'] !== undefined && !['stop', 'continue'].includes(values['on-failure']))
    throw new Error('Use --on-failure stop or continue')
  const selectable = ['validate', 'plan', 'lineage', 'render', 'run', 'backfill', 'unit-test']
  const allowed: Record<string, string[]> = {
    'dry-run': ['run', 'backfill'],
    continue: ['run', 'backfill'],
    selector: selectable,
    tag: selectable,
    'exclude-tag': selectable,
    upstream: selectable,
    downstream: selectable,
    target: [...selectable, 'query'],
    query: ['query'],
    connection: ['query'],
    limit: ['query'],
    partition: ['backfill'],
    timezone: ['backfill'],
    'on-failure': ['backfill'],
    fast: ['validate'],
    engine: ['unit-test'],
    name: ['unit-test'],
    'no-log-file': ['run'],
    openlineage: ['run'],
    'raw-query': ['render'],
    full: ['lineage'],
    'state-dir': ['run', 'backfill'],
    executors: ['run', 'backfill'],
    only: ['run', 'backfill'],
    workers: ['run', 'backfill'],
    timeout: ['run', 'backfill'],
  }
  for (const key of Object.keys(values)) {
    if (allowed[key] && !allowed[key].includes(command))
      throw new Error(`--${key} applies to ${allowed[key].join(' or ')}`)
  }
  const timeout = positive(values.timeout, 'timeout')
  const database =
    values.database && values.database !== ':memory:' ? resolve(values.database) : values.database
  const options: RunOptions = {
    database,
    workers: positive(values.workers, 'workers'),
    timeoutMs: timeout && timeout * 1000,
    startDate: values['start-date'],
    endDate: values['end-date'],
    fullRefresh: values['full-refresh'],
    applyIntervalModifiers: values['apply-interval-modifiers'],
    target: values.target,
    tags: values.tag,
    excludeTags: values['exclude-tag'],
    upstream: values.upstream,
    downstream: values.downstream,
    selector: values.selector,
    inferDependencies: values['no-infer'] ? false : undefined,
    only: values.only,
    resume: !!values.continue,
    variables:
      !command || values.help || values.version || ['help', 'version', 'init'].includes(command)
        ? {}
        : variables(values.var),
    runId: process.env.BRUIN_RUN_ID,
  }
  const config = { environment: values.environment ?? values.env, configFile: values['config-file'] }
  return { command, paths, output, options, config, values, limit: positive(values.limit, 'limit') }
}
