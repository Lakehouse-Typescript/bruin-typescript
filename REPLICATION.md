# Replication assets

[Project overview](README.md) · [Quick start](README.md#run-an-orders-pipeline) · [CLI](README.md#run-the-local-cli) · [Features](FEATURES.md) · [Guide](GUIDE.md)

The [orders example](examples/replication.mjs) uses Sling to load JSON Lines into SQLite, OLake to merge
incremental changes into Iceberg, and Sling to export the current orders. Install the three packages together
and run the example from the application directory.

```sh
node node_modules/bruin-typescript/examples/replication.mjs
```

The example writes two initial rows, updates one order and repeats the last run. The three Iceberg write
counts are `[2, 1, 0]`. It creates a temporary warehouse and removes it when finished.

## Register an executor

Import the runner for each asset type you use. Each executor accepts the runner and a function that builds
settings for the current attempt. The function can read rendered asset parameters, the run window and
pipeline variables.

```ts
import { definePipeline, runPipeline, slingExecutor } from 'bruin-typescript'
import { runReplication } from 'sling-typescript'

const pipeline = definePipeline({
  name: 'shop',
  assets: [{ name: 'orders', type: 'sling', parameters: { output: '{{ run_id }}.parquet' } }],
})

const sling = slingExecutor(runReplication, ({ asset, pipeline }) => ({
  replication: {
    source: 'local',
    target: 'local',
    streams: { 'orders.jsonl': { object: String(asset.parameters.output) } },
  },
  options: { cwd: pipeline.root },
}))

const result = await runPipeline(pipeline, { executors: { sling }, stateFile: './orders-run.json' })
console.log(result.state[0]?.metrics)
```

| Executor                                     | Configuration callback returns | Metrics                                                  |
| -------------------------------------------- | ------------------------------ | -------------------------------------------------------- |
| `slingExecutor(runReplication, configure)`   | `{ replication, options? }`    | `streams`, `rowsRead`, `rowsWritten`                     |
| `olakeExecutor(sync, configure)`             | `{ job, options? }`            | `streams`, `rowsRead`, `rowsWritten`, `commits`          |
| `transferiaExecutor(runTransfer, configure)` | `{ job, store, options? }`     | `claimed`, `records`, `changes`, `deliveries`, `retries` |

Bruin combines the pipeline signal and any signal in the runner options. A checks-only run skips replication.
For a quality gate, add a dependent DuckDB or Deequ asset. For scheduled pipelines, choose a positive OLake
idle interval and a bounded Transferia source. A busy partition fails the Transferia asset so its dependents
wait for a complete pass.

## Resume a run

Pass the original state file with `resume: true`. Bruin preserves the run ID for templated paths, reuses the
original window and skips completed durable work. Keep connector identities and stores stable between
attempts. For older state files that predate saved run IDs, supply the original `runId` when resuming.

Bruin retries the entire asset. Choose keyed incremental writes or full refreshes for repeatable Sling
jobs. Use `retries: 0` for plain appends and side-effecting hooks unless the destination deduplicates them.
OLake keeps its own journal and Iceberg receipt. Transferia keeps partition progress in the supplied store.

## Verify the streaming workflow

Build the sibling Sling, OLake, Transferia, Redpanda, Pulsar and Fluss packages, then run
`npm run test:streaming` in the Bruin checkout. It sends order changes through Redpanda and Pulsar into
Fluss, simulates a lost Iceberg reply, and compares the live and archived Parquet exports in DuckDB.
