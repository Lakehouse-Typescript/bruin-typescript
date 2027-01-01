import { randomUUID } from 'node:crypto'
import { existsSync } from 'node:fs'
import { rm } from 'node:fs/promises'
import { join } from 'node:path'
import { DuckDBExecutor } from './duckdb.js'
import { planPipeline } from './plan.js'
import { assertOutputPaths } from './output-path.js'
import { runPipeline, type RunOptions } from './run.js'
import { claim, readState, saveState } from './state.js'
import type { Pipeline, RunResult } from './types.js'
import { createRunWindow, partitions, type BackfillRange, type Partition } from './window.js'

export interface BackfillOptions extends RunOptions {
  partition?: BackfillRange['partition']
  timezone?: string
  /** One local directory per backfill. Supply the same directory to resume. */
  stateDir?: string
  dryRun?: boolean
  onFailure?: 'stop' | 'continue'
}

type PartitionStatus = 'pending' | 'succeeded' | 'failed' | 'skipped'

export interface BackfillPartition extends Partition {
  run_id: string
  status: PartitionStatus
  error?: string
  result?: RunResult
}

export interface BackfillResult {
  backfill_id: string
  dryRun: boolean
  ok: boolean
  summary: Record<PartitionStatus | 'total', number>
  partitions: BackfillPartition[]
}

type SavedOptions = Pick<
  RunOptions,
  | 'variables'
  | 'executionDate'
  | 'database'
  | 'applyIntervalModifiers'
  | 'only'
  | 'inferDependencies'
  | 'target'
  | 'upstream'
  | 'downstream'
  | 'selector'
  | 'tags'
  | 'excludeTags'
>

interface Manifest {
  version: 1
  id: string
  root: string
  pipeline: string
  environment: string
  range: BackfillRange
  options: SavedOptions
}

async function manifestFor(pipeline: Pipeline, input: BackfillOptions, path?: string): Promise<Manifest> {
  const { root, name, environment } = pipeline
  const { startDate, endDate, timezone, partition, runId } = input
  if (input.resume) {
    if (!path) throw new Error('Resuming a backfill requires stateDir')
    const manifest = await readState<Manifest>(path)
    if (
      manifest?.version !== 1 ||
      manifest.pipeline !== name ||
      manifest.root !== root ||
      manifest.environment !== environment ||
      typeof manifest.id !== 'string' ||
      !manifest.id.trim() ||
      typeof manifest.range?.startDate !== 'string' ||
      typeof manifest.range?.endDate !== 'string' ||
      !manifest.options ||
      typeof manifest.options !== 'object'
    ) {
      throw new Error('Backfill state does not match this pipeline and environment')
    }
    const previous = manifest.range
    if (
      (runId && runId !== manifest.id) ||
      (startDate && startDate !== previous.startDate) ||
      (endDate && endDate !== previous.endDate) ||
      (timezone && timezone !== previous.timezone) ||
      (partition && partition !== previous.partition)
    ) {
      throw new Error('Backfill identity or range changed. Start a new backfill to change these inputs.')
    }
    if (input.database !== undefined && input.database !== manifest.options.database) {
      throw new Error('Backfill database changed. Start a new backfill to change the destination.')
    }
    return manifest
  }
  if (!startDate || !endDate) throw new Error('Backfill requires startDate and endDate')
  const {
    variables,
    executionDate,
    database,
    only,
    inferDependencies,
    target,
    upstream,
    downstream,
    selector,
    tags,
    excludeTags,
  } = input
  return {
    version: 1,
    id: runId ?? randomUUID(),
    root,
    pipeline: name,
    environment,
    range: { startDate, endDate, timezone: timezone ?? 'UTC', partition: partition ?? 'daily' },
    options: {
      applyIntervalModifiers: input.applyIntervalModifiers,
      variables: createRunWindow(pipeline, { variables, executionDate, now: input.now }).variables,
      executionDate,
      database,
      only,
      inferDependencies: inferDependencies ?? process.env.BRUIN_DISABLE_SQL_DEPENDENCY_INFERENCE !== 'true',
      target: target ?? pipeline.target,
      upstream,
      downstream,
      selector,
      tags,
      excludeTags,
    },
  }
}

function describe(error: unknown) {
  return error instanceof Error ? error.message : String(error)
}

function childFailure(result: RunResult, signal?: AbortSignal) {
  const failed = result.state.find((asset) => asset.status === 'failed')
  if (failed) return `${failed.name}: ${failed.error ?? 'asset failed'}`
  return signal?.aborted ? describe(signal.reason) : 'Partition did not complete'
}

function partitionKey(part: Partition) {
  return part.startDate.replace(/\D/g, '')
}

async function savedResult(directory: string, part: BackfillPartition) {
  const path = join(directory, 'results', partitionKey(part) + '.json')
  if (!existsSync(path)) return
  const saved = await readState<Pick<BackfillPartition, 'run_id' | 'status' | 'error'>>(path)
  if (saved?.run_id !== part.run_id || !['succeeded', 'failed'].includes(saved.status)) {
    throw new Error(`Invalid partition state for ${part.run_id}`)
  }
  return saved
}

async function execute(
  pipeline: Pipeline,
  options: BackfillOptions,
  manifest: Manifest,
  work: BackfillPartition[],
) {
  const { signal, stateDir, workers, timeoutMs, executors, now, onAsset } = options
  const duckdb = options.duckdb ?? new DuckDBExecutor()
  try {
    for (const part of work) {
      if (signal?.aborted) break
      const key = partitionKey(part)
      const stateFile = stateDir && join(stateDir, 'partitions', key + '.json')
      const resume = !!(options.resume && stateFile && existsSync(stateFile))
      if (
        options.resume &&
        stateDir &&
        !resume &&
        (await savedResult(stateDir, part))?.status === 'succeeded'
      ) {
        throw new Error(
          `Missing checkpoint for completed partition ${part.run_id}. Restore ${stateFile} before resuming.`,
        )
      }
      try {
        const result = await runPipeline(pipeline, {
          ...manifest.options,
          runId: part.run_id,
          startDate: part.startDate,
          endDate: part.endDate,
          stateFile,
          resume,
          workers,
          timeoutMs,
          signal,
          executors,
          duckdb,
          now,
          onAsset,
        })
        part.result = result
        // Delegate recovery to the run checkpoint. In-memory SQL may need rebuilding even after success.
        const skipped = resume && result.state.every((asset) => asset.status === 'skipped')
        part.status = result.ok ? (skipped ? 'skipped' : 'succeeded') : 'failed'
        if (!result.ok) part.error = childFailure(result, signal)
      } catch (error) {
        part.status = 'failed'
        part.error = describe(error)
      }
      if (stateDir) {
        await saveState(join(stateDir, 'results', key + '.json'), {
          run_id: part.run_id,
          status: part.status === 'skipped' ? 'succeeded' : part.status,
          error: part.error,
        })
      }
      if (part.status === 'failed' && options.onFailure !== 'continue') break
    }
  } finally {
    if (!options.duckdb) await duckdb.close()
  }
}

/** Run calendar partitions in order, preserving successful asset checkpoints for each interval. */
export async function runBackfill(pipeline: Pipeline, options: BackfillOptions): Promise<BackfillResult> {
  const { stateDir, dryRun = false, onFailure, signal } = options
  if (options.stateFile !== undefined) throw new Error('Use stateDir for a backfill instead of stateFile')
  if (stateDir !== undefined && !stateDir.trim()) throw new Error('stateDir must be a non-empty path')
  if (options.runId !== undefined && !options.runId.trim())
    throw new Error('runId must be a non-empty string')
  if (options.fullRefresh) throw new Error('Backfills require incremental runs. Remove fullRefresh.')
  if (onFailure !== undefined && onFailure !== 'stop' && onFailure !== 'continue')
    throw new Error('onFailure must be stop or continue')
  const path = stateDir && join(stateDir, 'manifest.json')
  const manifest = await manifestFor(pipeline, options, path)
  // A resume can be invoked from the project directory or any file in the same pipeline.
  const selected = options.resume ? { ...pipeline, target: manifest.options.target } : pipeline
  const work: BackfillPartition[] = Array.from(partitions(manifest.range), (part) => ({
    ...part,
    run_id: `${manifest.id}__${partitionKey(part)}`,
    status: 'pending',
  }))
  if (dryRun) {
    const { startDate, endDate, run_id } = work[0]
    await planPipeline(selected, { ...manifest.options, startDate, endDate, runId: run_id, now: options.now })
    if (options.resume && stateDir) {
      for (const part of work) {
        const saved = await savedResult(stateDir, part)
        if (!saved) continue
        part.status = saved.status === 'succeeded' ? 'skipped' : 'failed'
        if (saved.error) part.error = saved.error
      }
    }
  } else if (!signal?.aborted) {
    if (stateDir) {
      const files = work.flatMap((part) => {
        const name = partitionKey(part) + '.json'
        const checkpoint = join(stateDir, 'partitions', name)
        return [checkpoint, checkpoint + '.lock', join(stateDir, 'results', name)]
      })
      assertOutputPaths(selected, manifest.options, [path, join(stateDir, '.lock'), ...files])
    }
    const lock = stateDir && (await claim(join(stateDir, '.lock'), 'backfill'))
    try {
      if (path && !options.resume) {
        if (existsSync(path))
          throw new Error('Backfill state already exists. Resume it or use a new stateDir.')
        await saveState(path, manifest)
      }
      await execute(selected, options, manifest, work)
    } finally {
      if (lock) await rm(lock, { force: true })
    }
  }
  const summary = { total: work.length, pending: 0, failed: 0, skipped: 0, succeeded: 0 }
  for (const part of work) summary[part.status]++
  const ok = !signal?.aborted && (dryRun || (summary.failed === 0 && summary.pending === 0))
  return { backfill_id: manifest.id, dryRun, ok, summary, partitions: work }
}
