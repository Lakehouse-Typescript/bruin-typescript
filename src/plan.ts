import { explainPipeline } from './explain.js'
import { parseSQL } from './parse-sql.js'
import { isIncremental, validateSQLAsset } from './materialization.js'
import { effectiveWindow } from './interval.js'
import { asDuckDBAsset } from './ingest.js'
import { assetWindow, renderAsset } from './render.js'
import { expand, reverse, select, type Edges, type Selection } from './selection.js'
import type { Asset, Pipeline, RunWindow } from './types.js'
import { createRunWindow, nextRun, type WindowOptions } from './window.js'

export interface PlanOptions extends WindowOptions, Selection {
  applyIntervalModifiers?: boolean
  inferDependencies?: boolean
  database?: string
}
export interface PlanStep {
  asset: Asset
  window: RunWindow
  depends: string[]
  downstream: string[]
  selected: boolean
  database: string
}
export interface PipelinePlan {
  window: RunWindow
  steps: PlanStep[]
}

export function databaseFor(pipeline: Pipeline, name = 'duckdb-default', override?: string): string {
  if (override) return override
  if (Object.hasOwn(pipeline.databases, name)) return pipeline.databases[name]
  if (name === 'duckdb-default' && !Object.keys(pipeline.databases).length) return ':memory:'
  throw new Error(`Unknown DuckDB connection "${name}" in environment ${pipeline.environment}`)
}

async function inspectSQL(pipeline: Pipeline, assets: Asset[], window: RunWindow, infer: boolean) {
  const deps: Edges = new Map(assets.map((a) => [a.name, a.depends ?? []]))
  if (infer)
    for (const asset of assets) {
      if (
        asset.type !== 'ingestr' ||
        asset.depends !== undefined ||
        asset.parameters.source_connection !== asset.connection
      )
        continue
      const name = asset.parameters.source_table
      const source =
        typeof name === 'string' &&
        assets.find((a) => a.name.toLowerCase() === name.toLowerCase() && a.connection === asset.connection)
      if (source && source !== asset) deps.set(asset.name, [source.name])
    }
  if (!assets.some((a) => a.type === 'duckdb.sql' || a.type === 'duckdb.seed')) return deps
  const { DuckDBInstance } = await import('@duckdb/node-api')
  const db = await DuckDBInstance.create(':memory:', { enable_external_access: 'false', threads: '1' })
  const names = new Map(assets.map((a) => [a.name.toLowerCase(), a]))
  try {
    const parser = await db.connect()
    try {
      for (const [index, asset] of assets.entries()) {
        if (asset.type !== 'duckdb.sql' && asset.type !== 'duckdb.seed') continue
        try {
          validateSQLAsset(asset)
          for (const column of asset.columns) {
            if (column.checks?.some((check) => check.name === 'relationships')) {
              const foreign = column.foreign_key!.table
              if (!names.has(foreign.toLowerCase()) || foreign.toLowerCase() === asset.name.toLowerCase()) {
                throw new Error(`relationships requires another pipeline asset: ${foreign}`)
              }
            }
          }
          const auto = infer && asset.depends === undefined
          const inputs = new Set<string>()
          const branches = [asset]
          if (auto && isIncremental(asset) && !assetWindow(asset, window).fullRefresh) {
            branches.push(renderAsset(pipeline, pipeline.assets[index], { ...window, fullRefresh: true }))
          }
          for (const branch of branches) {
            if (branch.sql) {
              for (const name of await parseSQL(parser, branch.sql, auto, !!branch.materialization)) {
                const upstream = names.get(name)
                if (upstream && upstream.name !== asset.name && upstream.connection === asset.connection)
                  inputs.add(upstream.name)
              }
            }
          }
          for (const { query } of asset.custom_checks) await parseSQL(parser, query, false, true)
          for (const { query } of [...(asset.hooks?.pre ?? []), ...(asset.hooks?.post ?? [])]) {
            await parseSQL(parser, query, false)
          }
          if (auto) deps.set(asset.name, [...inputs])
        } catch (error) {
          throw new Error(`${asset.file ?? asset.name}: ${error instanceof Error ? error.message : error}`, {
            cause: error,
          })
        }
      }
    } finally {
      parser.closeSync()
    }
  } finally {
    db.closeSync()
  }
  return deps
}

function ordered(parents: Edges, children: Edges): string[] {
  const remaining = new Map([...parents].map(([key, values]) => [key, values.length]))
  const queue = [...parents.keys()].filter((name) => remaining.get(name) === 0)
  for (const name of queue)
    for (const child of children.get(name)!) {
      const count = remaining.get(child)! - 1
      remaining.set(child, count)
      if (count === 0) queue.push(child)
    }
  if (queue.length !== parents.size) {
    const path = new Map<string, number>()
    let next = [...remaining].find(([, count]) => count > 0)![0]
    while (!path.has(next)) {
      path.set(next, path.size)
      next = parents.get(next)!.find((name) => remaining.get(name)! > 0)!
    }
    throw new Error('Dependency cycle: ' + [...path.keys(), next].slice(path.get(next)).join(' -> '))
  }
  return queue
}

export async function planPipeline(pipeline: Pipeline, options: PlanOptions = {}): Promise<PipelinePlan> {
  const window = createRunWindow(pipeline, options)
  if (pipeline.schedule) nextRun(pipeline.schedule, new Date(window.execution))
  const windows = new Map(
    pipeline.assets.map((asset) => [
      asset.name,
      effectiveWindow(pipeline, asset, window, options.applyIntervalModifiers),
    ]),
  )
  const assets = pipeline.assets.map((asset) => renderAsset(pipeline, asset, windows.get(asset.name)!))
  const seen = new Set<string>()
  for (const asset of assets) {
    const key = asset.name.toLowerCase()
    if (seen.has(key)) throw new Error(`Duplicate asset name: ${asset.name}`)
    seen.add(key)
  }
  const byName = new Map(assets.map((asset) => [asset.name, asset]))
  const parents = await inspectSQL(
    pipeline,
    assets,
    window,
    options.inferDependencies ?? process.env.BRUIN_DISABLE_SQL_DEPENDENCY_INFERENCE !== 'true',
  )
  for (const [name, upstream] of parents)
    for (const dep of upstream) {
      if (!byName.has(dep)) throw new Error(`${name}: missing dependency "${dep}"`)
    }
  const children = reverse(parents)
  const order = ordered(parents, children)
  const selected = select(pipeline, options, parents, children)
  const steps = order.map((name) => {
    const asset = byName.get(name)!
    const database = asset.type.startsWith('duckdb.')
      ? databaseFor(pipeline, asset.connection, options.database)
      : (options.database ?? ':memory:')
    return {
      asset,
      window: windows.get(name)!,
      database,
      depends: parents.get(name)!,
      downstream: children.get(name)!,
      selected: selected.has(name),
    }
  })
  return { window, steps }
}

export function lineage(plan: PipelinePlan, name: string, full = false) {
  if (!plan.steps.some((s) => s.asset.name === name)) throw new Error(`Unknown asset: ${name}`)
  const parents = new Map(
    plan.steps.map(({ asset, depends }) => [
      asset.name,
      [...new Set([...depends, ...asset.symbolic, ...asset.uris])],
    ]),
  )
  const children = reverse(parents)
  function neighbors(edges: Edges) {
    const result = expand([name], edges, full ? Infinity : 1)
    result.delete(name)
    return [...result]
  }
  return { name, upstream: neighbors(parents), downstream: neighbors(children) }
}

export async function validatePipeline(pipeline: Pipeline, options: PlanOptions & { fast?: boolean } = {}) {
  const plan = await planPipeline(pipeline, options)
  const { steps } = plan
  for (const step of steps) {
    const { asset, selected } = step
    if (selected && asset.enabled !== false && asset.type === 'ingestr') {
      validateSQLAsset(asDuckDBAsset(pipeline, asset))
      step.database = databaseFor(pipeline, asset.connection, options.database)
    }
  }
  const binding = options.fast ? { checked: [], warnings: [] } : await explainPipeline(pipeline, plan)
  return {
    ...binding,
    name: pipeline.name,
    assets: steps.filter((s) => s.selected).map((s) => s.asset.name),
    valid: true as const,
  }
}
