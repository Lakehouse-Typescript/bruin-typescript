import { olakeExecutor, slingExecutor, transferiaExecutor } from 'bruin-typescript'
import { flussSource, sync, type Job } from '../../../olake-typescript/dist/index.js'
import {
  runTransfer,
  type CheckpointStore,
  type Transfer,
} from '../../../transferia-typescript/dist/index.js'
import { fluss, runReplication, type Replication } from '../../../sling-typescript/dist/index.js'
import type { RemoteTable, Table } from '../../../fluss-typescript/dist/index.js'

declare const table: Table<{ id: bigint; status: string }> | RemoteTable<{ id: bigint; status: string }>
declare const job: Job
declare const transfer: Transfer
declare const store: CheckpointStore
declare const replication: Replication

slingExecutor(runReplication, ({ pipeline }) => ({
  replication,
  options: {
    cwd: pipeline.root,
    connectors: { live: fluss({ orders: table }) },
    onEvent: (event) => void event.type,
  },
}))
olakeExecutor(sync, () => ({
  job: { ...job, source: flussSource({ table }) },
  options: { onCommit: (report) => void report.commits },
}))
transferiaExecutor(runTransfer, () => ({
  job: transfer,
  store,
  options: { maxRecords: 200, onEvent: (event) => void event.type },
}))

// @ts-expect-error The checkpoint store must support compare-and-swap.
transferiaExecutor(runTransfer, () => ({ job: transfer, store: {} }))
// @ts-expect-error OLake jobs require a source, warehouse and selection.
olakeExecutor(sync, () => ({ job: { source: 'orders' } }))
// @ts-expect-error Sling options are inferred from the runner.
slingExecutor(runReplication, () => ({ replication, options: { threads: 'many' } }))
