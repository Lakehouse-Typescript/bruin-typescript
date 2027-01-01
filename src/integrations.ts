import type { Check, ColumnPath, Dataset } from 'deequ-typescript'
import type { AssetExecutor, ExecutionContext, TaskResult } from './types.js'

export { openLineageEvents } from './lineage.js'

type Configure<T> = (context: ExecutionContext) => T | Promise<T>

/** Run native Deequ constraints and preserve each constraint's severity and measured value. */
export function deequExecutor<Row extends object>(
  read: Configure<Dataset<Row> | Iterable<Row>>,
  checks: readonly Check<ColumnPath<Row>, string>[],
): AssetExecutor {
  if (!checks.length || checks.some((check) => !check.constraints.length)) {
    throw new TypeError('Supply at least one constraint per Deequ check')
  }

  return async (context) => {
    if (context.only === 'main') return
    context.signal.throwIfAborted()
    const { VerificationSuite } = await import('deequ-typescript')
    const data = await read(context)
    context.signal.throwIfAborted()
    const verification = await new VerificationSuite().onData(data).addChecks(checks).run()
    context.signal.throwIfAborted()

    const results: TaskResult[] = []
    for (const { check, constraintResults } of verification.checkResults.values()) {
      for (const { constraint, status, message, metric } of constraintResults) {
        const column = constraint.columns.length === 1 ? constraint.columns[0] : undefined
        const value = metric?.value
        results.push({
          type: column === undefined ? 'custom_test' : 'column_test',
          name: [check.description, String(constraint)].filter(Boolean).join(': '),
          blocking: check.level === 'error',
          status: status === 'failure' ? 'failed' : metric?.success === false ? 'skipped' : 'succeeded',
          ...(status === 'failure' && metric?.success === false && { evaluationError: true }),
          ...(column !== undefined && { column }),
          ...(message && { error: message }),
          ...(typeof value === 'number' && Number.isFinite(value) && { actual: value }),
        })
      }
    }
    return { checks: results }
  }
}

export interface AirbyteSyncResult {
  status: 'SUCCEEDED'
  recordsRead: number
  recordsCommitted: number
  recordsRejected: number
  checkpointsCommitted: number
}

/** Pass runLocalSync from airbyte-typescript and the connector configuration for each attempt. */
export function airbyteExecutor<Options extends object>(
  runLocalSync: (options: Options) => Promise<AirbyteSyncResult>,
  configure: Configure<NoInfer<Options> & { signal?: AbortSignal }>,
): AssetExecutor {
  return async (context) => {
    if (context.only === 'checks') return
    context.signal.throwIfAborted()
    const options = await configure(context)
    const signal = options.signal ? AbortSignal.any([options.signal, context.signal]) : context.signal
    signal.throwIfAborted()
    const result = await runLocalSync({ ...options, signal, attemptNumber: context.attempt })
    signal.throwIfAborted()
    if (result.status !== 'SUCCEEDED') throw new Error('Airbyte sync failed')
    const { recordsRead, recordsCommitted, recordsRejected, checkpointsCommitted } = result
    const metrics = { recordsRead, recordsCommitted, recordsRejected, checkpointsCommitted }
    for (const [name, count] of Object.entries(metrics)) {
      if (!Number.isSafeInteger(count) || count < 0) throw new Error(`Invalid Airbyte count for ${name}`)
    }
    return { metrics }
  }
}

export type DbtOutput = (stream: 'stdout' | 'stderr', text: string) => void

export interface DbtRunnerConstructor {
  new (options: { signal: AbortSignal; onOutput: DbtOutput }): {
    invoke(args: readonly string[]): Promise<{
      success: boolean
      exitCode: number
      result?: readonly unknown[]
      exception?: Error
    }>
  }
}

/** Use DbtRunner from dbt-typescript, with a fresh cancellable invocation per attempt. */
export function dbtExecutor(
  DbtRunner: DbtRunnerConstructor,
  command: Configure<readonly string[]>,
  onOutput: DbtOutput = () => {},
): AssetExecutor {
  return async (context) => {
    if (context.only === 'checks') return
    const { signal } = context
    signal.throwIfAborted()
    const args = await command(context)
    signal.throwIfAborted()
    if (!args.length) throw new TypeError('Supply a dbt command')
    const response = await new DbtRunner({ signal, onOutput }).invoke(args)
    signal.throwIfAborted()
    if (!response.success || response.exitCode !== 0) {
      throw response.exception ?? new Error(`dbt exited with code ${response.exitCode}`)
    }
    return { metrics: { exitCode: response.exitCode, results: response.result?.length ?? 0 } }
  }
}
