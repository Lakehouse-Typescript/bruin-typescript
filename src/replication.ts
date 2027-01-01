import type { AssetExecutor, ExecutionContext } from './types.js'

type Configure<T> = (context: ExecutionContext) => T | Promise<T>
type Options = { signal?: AbortSignal | undefined }
type RunOptions<T> = Partial<T> & { signal: AbortSignal }
type Metrics = Record<string, number>

function withSignal<T extends Options>(signal: AbortSignal, options: Partial<T> = {}): RunOptions<T> {
  return { ...options, signal }
}

// Each attempt gets its own inputs and signal. Only counters enter the persisted pipeline result.
function replication<Config extends { options?: Options }>(
  configure: Configure<Config>,
  run: (config: Config, signal: AbortSignal) => Promise<Metrics>,
): AssetExecutor {
  return async (context) => {
    if (context.only === 'checks') return
    context.signal.throwIfAborted()
    const config = await configure(context)
    const local = config.options?.signal
    const signal = local ? AbortSignal.any([context.signal, local]) : context.signal
    signal.throwIfAborted()
    const metrics = await run(config, signal)
    signal.throwIfAborted()
    for (const [name, value] of Object.entries(metrics)) {
      if (!Number.isSafeInteger(value) || value < 0) throw new Error(`Invalid replication count for ${name}`)
    }
    return { metrics }
  }
}

interface SlingResult {
  streams: readonly unknown[]
  rowsRead: number
  rowsWritten: number
}

/** Run a Sling replication. The caller chooses its streams and write modes for the current window. */
export function slingExecutor<Input, T extends Options>(
  run: (input: Input, options: RunOptions<T>) => Promise<SlingResult>,
  configure: Configure<{ replication: NoInfer<Input>; options?: Partial<NoInfer<T>> }>,
): AssetExecutor {
  return replication(configure, async ({ replication, options }, signal) => {
    const { streams, rowsRead, rowsWritten } = await run(replication, withSignal<T>(signal, options))
    return { streams: streams.length, rowsRead, rowsWritten }
  })
}

interface OLakeResult {
  streams: readonly unknown[]
  read: number
  written: number
  commits: number
}

/** Run an OLake sync and report the committed work across all selected streams. */
export function olakeExecutor<Job, T extends Options>(
  sync: (job: Job, options: RunOptions<T>) => Promise<OLakeResult>,
  configure: Configure<{ job: NoInfer<Job>; options?: Partial<NoInfer<T>> }>,
): AssetExecutor {
  return replication(configure, async ({ job, options }, signal) => {
    const { streams, read, written, commits } = await sync(job, withSignal<T>(signal, options))
    return { streams: streams.length, rowsRead: read, rowsWritten: written, commits }
  })
}

interface TransferReport {
  claimed: number
  busy: number
  records: number
  changes: number
  deliveries: number
  retries: number
}

/** Run one Transferia pass. A busy partition keeps downstream assets waiting for a complete pass. */
export function transferiaExecutor<Job, Store, T extends Options>(
  runTransfer: (job: Job, store: Store, options: RunOptions<T>) => Promise<TransferReport>,
  configure: Configure<{ job: NoInfer<Job>; store: NoInfer<Store>; options?: Partial<NoInfer<T>> }>,
): AssetExecutor {
  return replication(configure, async ({ job, store, options }, signal) => {
    const report = await runTransfer(job, store, withSignal<T>(signal, options))
    if (report.busy !== 0) throw new Error(`Transferia has busy partitions (${report.busy})`)
    const { claimed, records, changes, deliveries, retries } = report
    return { claimed, records, changes, deliveries, retries }
  })
}
