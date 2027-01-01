import { createHash } from 'node:crypto'
import { rm } from 'node:fs/promises'
import { existsSync, readFileSync } from 'node:fs'
import { DuckDBExecutor } from './duckdb.js'
import { asDuckDBAsset } from './ingest.js'
import { isIncremental } from './materialization.js'
import { assertOutputPaths } from './output-path.js'
import { databaseFor, planPipeline, type PlanOptions, type PlanStep, type PipelinePlan } from './plan.js'
import { renderAsset } from './render.js'
import { isScript, runScript } from './script.js'
import { claim, json, readState, saveState } from './state.js'
import type {
  Asset,
  AssetExecutor,
  AssetResult,
  ExecutionContext,
  Pipeline,
  RunResult,
  TaskResult,
} from './types.js'

export interface RunOptions extends PlanOptions {
  workers?: number
  only?: 'main' | 'checks'
  signal?: AbortSignal
  timeoutMs?: number
  executors?: Record<string, AssetExecutor>
  /** Caller-owned executor. Passing one keeps in-memory tables available between runs. */
  duckdb?: DuckDBExecutor
  onAsset?: (result: AssetResult) => void | Promise<void>
  /** Atomically save parameters and successful tasks after each completion. */
  stateFile?: string
  resume?: boolean
}

interface Checkpoint {
  version: 1
  memoryId?: string
  pipeline: string
  environment: string
  parameters: PlanOptions & { only?: RunOptions['only'] }
  graph: string
  completed: string[]
  definitions: Record<string, string>
}

function executor(type: string, options: RunOptions): AssetExecutor | undefined {
  return options.executors && Object.hasOwn(options.executors, type) ? options.executors[type] : undefined
}

function localSQL(asset: Asset, options: RunOptions): boolean {
  return !executor(asset.type, options) && ['duckdb.sql', 'duckdb.seed', 'ingestr'].includes(asset.type)
}

async function execute(context: ExecutionContext, options: RunOptions, db: DuckDBExecutor) {
  const { asset, pipeline, only } = context
  const custom = executor(asset.type, options)
  if (custom) return custom(context)
  if (asset.type === 'duckdb.sql' || asset.type === 'duckdb.seed') return db.execute(context)
  if (asset.type === 'ingestr') {
    const convert = (source: Asset) => asDuckDBAsset(pipeline, source)
    return db.execute({
      ...context,
      asset: convert(asset),
      render: (refresh) => convert(context.render(refresh)),
    })
  }
  if (isScript(asset.type) && only !== 'checks') await runScript(context)
  if (only !== 'main' && (asset.custom_checks.length || asset.columns.some((c) => c.checks?.length))) {
    return db.execute({ ...context, only: 'checks' })
  }
  return undefined
}

function skipped(step: PlanStep, status: 'pending' | 'upstream_failed' | 'skipped'): AssetResult {
  return { name: step.asset.name, depends: step.depends, status, tasks: [{ type: 'main', status }] }
}

async function attemptStep(
  pipeline: Pipeline,
  plan: PipelinePlan,
  step: PlanStep,
  source: Asset,
  options: RunOptions,
  signal: AbortSignal,
  db: DuckDBExecutor,
): Promise<AssetResult> {
  const { asset, depends, database } = step
  const window = step.window
  const now = () => (options.now?.() ?? new Date()).toISOString()
  const startedAt = now()
  const main: TaskResult = { type: 'main', status: options.only === 'checks' ? 'skipped' : 'succeeded' }
  const result: AssetResult = { name: asset.name, depends, startedAt, status: 'succeeded', tasks: [main] }
  for (let attempt = 1; attempt <= asset.retries + 1; attempt++) {
    try {
      signal.throwIfAborted()
      main.attempts = attempt
      const output = await execute(
        {
          asset,
          database,
          pipeline,
          window,
          attempt,
          only: options.only,
          signal,
          render: (fullRefresh) =>
            renderAsset(pipeline, source, { ...(fullRefresh ? plan.window : window), fullRefresh }),
        },
        options,
        db,
      )
      // An acknowledged commit is final even when cancellation interrupted a later advisory check.
      if (!localSQL(asset, options) || output?.metrics?.committed !== true) signal.throwIfAborted()
      if (output?.metrics) result.metrics = output.metrics
      for (const check of output?.checks ?? []) {
        result.tasks.push(check)
        if (check.status === 'failed' && check.blocking !== false) {
          result.status = 'failed'
          result.error ??= check.error ?? `Check failed: ${check.name}`
        }
      }
      break
    } catch (error) {
      if (!signal.aborted && attempt <= asset.retries) continue
      result.status = main.status = 'failed'
      result.error = main.error = error instanceof Error ? error.message : String(error)
      break
    }
  }
  result.finishedAt = now()
  return result
}

function checkpoint(pipeline: Pipeline, plan: PipelinePlan, options: RunOptions): Checkpoint {
  const { window } = plan
  const steps = new Map(plan.steps.map((step) => [step.asset.name, step]))
  const { target, upstream, downstream, selector, tags, excludeTags, database, only, inferDependencies } =
    options
  return {
    version: 1,
    memoryId: options.duckdb?.memoryId,
    pipeline: pipeline.name,
    environment: pipeline.environment,
    parameters: {
      runId: window.runId,
      applyIntervalModifiers: options.applyIntervalModifiers,
      startDate: window.start,
      endDate: window.end,
      executionDate: window.execution,
      variables: window.variables,
      fullRefresh: window.fullRefresh,
      target: target ?? pipeline.target,
      upstream,
      downstream,
      selector,
      tags,
      excludeTags,
      database,
      only,
      inferDependencies: inferDependencies ?? process.env.BRUIN_DISABLE_SQL_DEPENDENCY_INFERENCE !== 'true',
    },
    graph: json(
      plan.steps.map(({ asset, depends, selected, database }) => [
        asset.name,
        asset.type,
        asset.connection,
        database,
        depends,
        selected,
        asset.enabled !== false,
      ]),
    ),
    completed: [],
    definitions: Object.fromEntries(
      pipeline.assets.map((asset) => {
        const step = steps.get(asset.name)!
        const initial =
          isIncremental(step.asset) && !step.window.fullRefresh
            ? renderAsset(pipeline, asset, { ...window, fullRefresh: true })
            : undefined
        // Rendered text also captures changes in included templates and environment-derived fields.
        const digest = createHash('sha256').update(
          json([asset, step.asset, initial, pipeline.macros, pipeline.sources]),
        )
        if (asset.file && isScript(asset.type) && existsSync(asset.file))
          digest.update(readFileSync(asset.file))
        return [asset.name, digest.digest('hex')]
      }),
    ),
  }
}

function prepare(pipeline: Pipeline, plan: PipelinePlan, options: RunOptions) {
  for (const step of plan.steps) {
    const { asset, selected } = step
    if (!selected || asset.enabled === false || executor(asset.type, options)) continue
    if (asset.type === 'ingestr') {
      asDuckDBAsset(pipeline, asset)
      step.database = databaseFor(pipeline, asset.connection, options.database)
    } else if (isScript(asset.type) || asset.type === 'noop') {
      if (asset.custom_checks.length || asset.columns.some((c) => c.checks?.length)) {
        step.database = databaseFor(pipeline, asset.connection, options.database)
      }
    } else if (asset.type !== 'duckdb.sql' && asset.type !== 'duckdb.seed') {
      throw new Error(`${asset.name}: register an executor for asset type "${asset.type}"`)
    }
  }
}

function runSummary(state: AssetResult[]): RunResult['summary'] {
  const summary: RunResult['summary'] = {}
  for (const result of state)
    for (const task of result.tasks) {
      const counts = (summary[task.type] ??= {})
      counts[task.status] = (counts[task.status] ?? 0) + 1
    }
  return summary
}

export async function runPipeline(pipeline: Pipeline, input: RunOptions = {}): Promise<RunResult> {
  return runWithFiles(pipeline, input)
}

interface RunFiles {
  configFile?: string
  executorFile?: string
  outputs?: (runId: string) => (string | undefined)[]
}

/** Include command-specific outputs in the same preflight as the checkpoint, including on resume. */
export async function runWithFiles(
  pipeline: Pipeline,
  input: RunOptions,
  files: RunFiles = {},
): Promise<RunResult> {
  if (input.stateFile !== undefined && !input.stateFile.trim())
    throw new Error('stateFile must be a non-empty path')
  if (!input.stateFile || input.signal?.aborted) return run(pipeline, input, files)
  assertOutputPaths(pipeline, { ...files, database: input.database }, [
    input.stateFile,
    input.stateFile + '.lock',
  ])
  const lock = await claim(input.stateFile + '.lock', 'run')
  try {
    return await run(pipeline, input, files)
  } finally {
    await rm(lock, { force: true })
  }
}

async function run(pipeline: Pipeline, input: RunOptions, files: RunFiles): Promise<RunResult> {
  if (input.only !== undefined && input.only !== 'main' && input.only !== 'checks')
    throw new Error('only must be main or checks')
  if (input.resume && !input.stateFile) throw new Error('Resuming requires stateFile')
  if (
    input.timeoutMs !== undefined &&
    (!Number.isSafeInteger(input.timeoutMs) || input.timeoutMs <= 0 || input.timeoutMs > 2_147_483_647)
  )
    throw new Error('timeoutMs must be between 1 and 2147483647')
  const signals = input.signal ? [input.signal] : []
  if (input.timeoutMs) signals.push(AbortSignal.timeout(input.timeoutMs))
  const controller = new AbortController()
  const signal = AbortSignal.any([...signals, controller.signal])
  const prior = input.resume ? await readState<Checkpoint>(input.stateFile!) : undefined
  if (
    input.resume &&
    (!prior ||
      prior.version !== 1 ||
      prior.pipeline !== pipeline.name ||
      prior.environment !== pipeline.environment ||
      !Array.isArray(prior.completed) ||
      !prior.parameters ||
      typeof prior.parameters !== 'object' ||
      typeof prior.parameters.startDate !== 'string' ||
      typeof prior.parameters.endDate !== 'string' ||
      typeof prior.parameters.executionDate !== 'string')
  )
    throw new Error('Run state does not match this pipeline and environment')
  const savedId = prior?.parameters.runId
  if (
    savedId !== undefined &&
    (typeof savedId !== 'string' || !savedId.trim() || (input.runId !== undefined && input.runId !== savedId))
  ) {
    throw new Error('Resume with the original run ID')
  }
  const options = prior
    ? {
        ...prior.parameters,
        workers: input.workers,
        timeoutMs: input.timeoutMs,
        signal: input.signal,
        now: input.now,
        stateFile: input.stateFile,
        executors: input.executors,
        duckdb: input.duckdb,
        onAsset: input.onAsset,
        runId: savedId ?? input.runId,
      }
    : input
  if (prior) {
    if (input.database !== undefined && input.database !== prior.parameters.database)
      throw new Error('Resume with the original database')
    pipeline = { ...pipeline, target: prior.parameters.target }
  }
  const workers = Math.min(options.workers ?? 16, pipeline.max_active_steps ?? Infinity)
  if (!Number.isSafeInteger(options.workers ?? 16) || (options.workers ?? 16) < 1)
    throw new Error('workers must be a positive integer')
  const now = () => (options.now?.() ?? new Date()).toISOString()
  const startedAt = now()
  const plan = await planPipeline(pipeline, options)
  prepare(pipeline, plan, options)
  assertOutputPaths(
    { ...pipeline, assets: plan.steps.map((step) => step.asset) },
    { ...files, database: options.database },
    [
      options.stateFile,
      options.stateFile && options.stateFile + '.lock',
      ...(files.outputs?.(plan.window.runId) ?? []),
    ],
  )
  const record = options.stateFile ? checkpoint(pipeline, plan, options) : undefined
  if (prior && prior.graph !== record?.graph)
    throw new Error('Pipeline structure or destination changed. Start a fresh run.')
  const previous = new Set(prior?.completed)
  for (const name of previous) {
    if (
      !record ||
      !Object.hasOwn(record.definitions, name) ||
      prior?.definitions?.[name] !== record.definitions[name]
    ) {
      throw new Error(`Completed asset ${name} changed. Start a fresh run.`)
    }
  }
  const source = new Map(pipeline.assets.map((a) => [a.name, a]))
  const pending = new Map<string, number>()
  const steps = new Map(plan.steps.map((s) => [s.asset.name, s]))
  const results = new Map<string, AssetResult>()
  const ready: PlanStep[] = []
  const active = new Map<string, Promise<AssetResult>>()
  const db = options.duckdb ?? new DuckDBExecutor()
  try {
    for (const step of plan.steps) {
      const { asset, selected, depends, database } = step
      const builtInSQL = localSQL(asset, options)
      const inMemory = database === ':memory:'
      const reusable = !builtInSQL || !inMemory || prior?.memoryId === db.memoryId
      if (previous.has(asset.name) && builtInSQL && reusable && options.only !== 'checks') {
        const producesRelation = asset.materialization || asset.type !== 'duckdb.sql'
        if (
          (!inMemory && !existsSync(database)) ||
          (producesRelation && !(await db.hasRelation(asset.name, database)))
        ) {
          throw new Error(`Missing saved output for ${asset.name}. Restore ${database} or start a fresh run.`)
        }
      }
      if (!selected || asset.enabled === false || (previous.has(asset.name) && reusable)) {
        if (selected && asset.enabled !== false) record?.completed.push(asset.name)
        results.set(asset.name, skipped(step, 'skipped'))
        continue
      }
      const waiting = depends.filter((name) => !results.has(name)).length
      pending.set(asset.name, waiting)
      if (!waiting) ready.push(step)
    }
    function finish(result: AssetResult) {
      results.set(result.name, result)
      for (const name of steps.get(result.name)!.downstream) {
        if (!pending.has(name)) continue
        const count = pending.get(name)! - 1
        pending.set(name, count)
        if (count === 0) ready.push(steps.get(name)!)
      }
    }
    if (options.stateFile && !signal.aborted) await saveState(options.stateFile, record)
    let cursor = 0
    let observerFailure: { error: unknown } | undefined
    while ((!observerFailure && cursor < ready.length) || active.size) {
      while (!observerFailure && cursor < ready.length && active.size < workers && !signal.aborted) {
        const step = ready[cursor++]
        const name = step.asset.name
        if (
          step.depends.some((parent) => ['failed', 'upstream_failed'].includes(results.get(parent)!.status))
        ) {
          finish(skipped(step, 'upstream_failed'))
        } else {
          active.set(name, attemptStep(pipeline, plan, step, source.get(name)!, options, signal, db))
        }
      }
      if (!active.size) break
      const result = await Promise.race(active.values())
      active.delete(result.name)
      finish(result)
      if (result.status === 'succeeded') {
        record?.completed.push(result.name)
        if (options.stateFile) await saveState(options.stateFile, record)
      }
      if (!observerFailure && options.onAsset) {
        try {
          await options.onAsset(structuredClone(result))
        } catch (error) {
          // Stop dispatch, then journal work that was already running before surfacing the error.
          observerFailure = { error }
        }
      }
    }
    if (observerFailure) throw observerFailure.error
    const state = plan.steps.map((step) => results.get(step.asset.name) ?? skipped(step, 'pending'))
    const ok = !signal.aborted && state.every((r) => r.status === 'succeeded' || r.status === 'skipped')
    return {
      run_id: plan.window.runId,
      pipeline: pipeline.name,
      window: plan.window,
      startedAt,
      finishedAt: now(),
      ok,
      state,
      summary: runSummary(state),
    }
  } finally {
    controller.abort()
    await Promise.allSettled(active.values())
    if (!options.duckdb) await db.close()
  }
}
