import { createHash } from 'node:crypto'
import { createRunEvent, withStandardFacetMetadata, type RunEvent } from 'openlineage'
import type { Pipeline, RunResult, TaskResult } from './types.js'

const producer = 'https://github.com/Lakehouse-Typescript/bruin-typescript'

// UUIDv5 gives each job a stable identity when the same run is exported again.
function runId(...parts: string[]): string {
  const digest = createHash('sha1')
    .update(Buffer.from('6ba7b8119dad11d180b400c04fd430c8', 'hex'))
    .update(JSON.stringify([producer, ...parts]))
    .digest()
  digest[6] = (digest[6] & 15) | 0x50
  digest[8] = (digest[8] & 63) | 0x80
  const hex = digest.toString('hex', 0, 16)
  return [hex.slice(0, 8), hex.slice(8, 12), hex.slice(12, 16), hex.slice(16, 20), hex.slice(20)].join('-')
}

function measured(value: unknown): string | undefined {
  if (typeof value !== 'object') return String(value)
  return JSON.stringify(value, (_, item) => (typeof item === 'bigint' ? String(item) : item))
}

function assertion(task: TaskResult) {
  const success = task.status === 'succeeded'
  return {
    assertion: task.name ?? task.type,
    success,
    status: success ? 'pass' : task.evaluationError ? 'error' : 'fail',
    severity: task.blocking === false ? 'warn' : 'error',
    ...(task.column && { column: task.column }),
    ...(task.error && { description: task.error }),
    ...(task.actual !== undefined && { actual: measured(task.actual) }),
    ...(task.expected !== undefined && { expected: measured(task.expected) }),
  }
}

function externalDataset(uri: string) {
  if (!URL.canParse(uri)) return { namespace: 'bruin://external', name: uri.split(/[?#]/, 1)[0] || '/' }
  const url = new URL(uri)
  return { namespace: `${url.protocol}//${url.host}`, name: url.pathname.replace(/^\//, '') || '/' }
}

/** Convert a completed run to time-ordered OpenLineage events. Skipped tasks have no execution events. */
export function openLineageEvents(
  pipeline: Pipeline,
  result: RunResult,
  namespace = `bruin://${pipeline.environment}`,
): RunEvent[] {
  if (pipeline.name !== result.pipeline) throw new TypeError('Run result belongs to a different pipeline')
  if (!namespace.trim()) throw new TypeError('Supply a lineage namespace')
  const assets = new Map(pipeline.assets.map((asset) => [asset.name, asset]))
  const rootId = /^[a-f\d]{8}-(?:[a-f\d]{4}-){3}[a-f\d]{12}$/i.test(result.run_id)
    ? result.run_id
    : runId(namespace, pipeline.name, result.run_id)
  const root = { job: { namespace, name: pipeline.name }, run: { runId: rootId } }
  const events: RunEvent[] = [
    createRunEvent({ producer, ...root, eventType: 'START', eventTime: result.startedAt }),
  ]
  const dataset = (name: string) => ({ namespace, name })
  for (const state of result.state) {
    if (state.status !== 'succeeded' && state.status !== 'failed') continue
    const asset = assets.get(state.name)
    if (!asset) throw new TypeError(`Unknown asset in run result: ${state.name}`)
    const eventTime = state.finishedAt ?? result.finishedAt
    const id = runId(namespace, pipeline.name, rootId, asset.name)
    const job = { namespace, name: `${pipeline.name}.${asset.name}` }
    const parent = withStandardFacetMetadata('run', 'parent', root, producer)
    const run = { runId: id, facets: { parent } }
    const dependencies = new Set([...(state.depends ?? asset.depends ?? []), ...asset.symbolic])
    const inputs = [...Array.from(dependencies, dataset), ...asset.uris.map(externalDataset)]
    const target = dataset(asset.name)
    const main = state.tasks.find((task) => task.type === 'main')
    const ran = main?.status === 'succeeded' || main?.status === 'failed'
    if (ran) {
      events.push(
        createRunEvent({
          producer,
          job,
          run,
          eventType: 'START',
          eventTime: state.startedAt ?? result.startedAt,
          inputs,
        }),
      )
    }

    const checks = state.tasks.filter(
      (task) => task.type !== 'main' && (task.status === 'succeeded' || task.status === 'failed'),
    )
    if (checks.length) {
      const qualityParent = ran ? { job, run: { runId: id } } : root
      const quality = {
        producer,
        eventTime,
        job: { namespace, name: `${job.name}#quality` },
        run: {
          runId: runId(namespace, pipeline.name, rootId, asset.name, 'quality'),
          facets: { parent: withStandardFacetMetadata('run', 'parent', qualityParent, producer) },
        },
      }
      const dataQualityAssertions = withStandardFacetMetadata(
        'input',
        'dataQualityAssertions',
        { assertions: checks.map(assertion) },
        producer,
      )
      const failed = checks.some((task) => task.status === 'failed' && task.blocking !== false)
      events.push(
        createRunEvent({ ...quality, eventType: 'START', inputs: [target] }),
        createRunEvent({
          ...quality,
          eventType: failed ? 'FAIL' : 'COMPLETE',
          inputs: [{ ...target, inputFacets: { dataQualityAssertions } }],
        }),
      )
    }
    if (ran) {
      const failed = state.status === 'failed'
      const error = state.error ?? main.error
      const facets =
        failed && error
          ? {
              parent,
              errorMessage: withStandardFacetMetadata(
                'run',
                'errorMessage',
                { message: error, programmingLanguage: 'TypeScript' },
                producer,
              ),
            }
          : { parent }
      events.push(
        createRunEvent({
          producer,
          job,
          run: { runId: id, facets },
          eventType: failed ? 'FAIL' : 'COMPLETE',
          eventTime,
          inputs,
          outputs: failed ? [] : [target],
        }),
      )
    }
  }
  events.push(
    createRunEvent({
      producer,
      ...root,
      eventType: result.ok ? 'COMPLETE' : 'FAIL',
      eventTime: result.finishedAt,
    }),
  )
  return events.sort((left, right) => Date.parse(left.eventTime) - Date.parse(right.eventTime))
}
