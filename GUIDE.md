# Running pipelines

[Project overview](README.md) · [Quick start](README.md#run-an-orders-pipeline) · [CLI](README.md#run-the-local-cli) · [Features](FEATURES.md)

[Inspect the plan](#inspect-the-plan) · [Configure storage](#configure-storage) · [Run and inspect results](#run-and-inspect-results) · [Update a time range](#update-a-time-range) · [Recover a regular run](#recover-a-regular-run) · [Add an executor](#add-an-executor)

The [orders project](examples/orders) is a working starting point. Run `bruin-ts init duckdb shop` with the installed package, or use `node dist/cli.js` in a built checkout. Each example below runs from the parent of `shop`.

## Inspect the plan

```sh
bruin-ts validate shop
bruin-ts plan shop --selector '+analytics.report'
bruin-ts lineage shop/assets/revenue.sql --full
bruin-ts render shop/assets/revenue.sql --raw-query --var minimum_cents=400
bruin-ts unit-test shop --name refunds_and_small_orders
```

The plan lists assets in dependency order. A file path selects one asset. Add `--upstream` to build its inputs or `--downstream` to refresh its consumers. Use `--selector` for combined selections.

| Expression | Selection |
| --- | --- |
| `+analytics.report` | Report and all of its inputs |
| `raw.orders+1` | Orders and its direct consumers |
| `@analytics.revenue` | Revenue, its consumers and all inputs they need |
| `tag:finance,fqn:analytics.*` | Finance assets in the analytics schema |
| `file:report.sql tag:source` | The report file and assets tagged source |
| `path:assets` | All assets under that directory |

The planner infers dependencies from DuckDB queries when the asset and its defaults omit `depends`. Use the same qualified name in the query and the asset. Set `depends` to the complete list for scripts, hooks, checks, or references spanning connections. An explicit `depends: []` turns inference off for that asset. Selected assets read existing tables for inputs outside the selection.

## Configure storage

The generated `.bruin.yml` lives alongside `pipeline.yml`. Add connections to the same environment to use local files.

```yaml
default_environment: local
environments:
  local:
    connections:
      duckdb:
        - name: duckdb-default
          path: orders.duckdb
      csv:
        - name: order-export
          path: assets/orders.csv
```

Connection paths resolve from the configuration file and support `${NAME}` environment variables. A seed's `parameters.path` resolves from its own asset file. Use `--config-file` for a separate configuration, `-e` to pick an environment, or `--database` for a DuckDB path relative to the shell. The default DuckDB connection uses memory when the project defines zero databases. A file keeps results available across CLI invocations.

To try a file connection, save this as `shop/assets/import.asset.yml` and run `bruin-ts run shop/assets/import.asset.yml`. The table name comes from the asset name.

```yaml
name: raw.imported
type: ingestr
parameters:
  source_connection: order-export
  source_table: orders
  destination: duckdb
columns:
  - name: id
    checks: [not_null, unique]
```

## Run and inspect results

```sh
bruin-ts run shop --workers 4 --openlineage shop/events.jsonl
bruin-ts query shop -q 'SELECT city, revenue_cents FROM analytics.report ORDER BY position' -o json
bruin-ts run shop --only checks
```

Each run returns asset and task statuses. The CLI exits with a nonzero code on a blocking failure. JSON output encodes big integers as decimal strings. The lineage file contains one JSON event per line and is replaced on each export. Choose a separate path per run to retain the history.

The same operations are available through the package.

```ts
import { loadPipeline, validatePipeline, runPipeline, openLineageEvents } from 'bruin-typescript'

const pipeline = await loadPipeline('shop')
const selection = { selector: '+analytics.report', variables: { minimum_cents: 400 } }
const { warnings } = await validatePipeline(pipeline, selection)
for (const warning of warnings) console.warn(warning)

const result = await runPipeline(pipeline, {
  ...selection,
  workers: 4,
  timeoutMs: 60_000,
  stateFile: 'shop/logs/report.json',
  onAsset: ({ name, status }) => { console.log(name, status) },
})
const events = openLineageEvents(pipeline, result)
console.log(result.run_id, result.summary, events.length)
if (!result.ok) process.exitCode = 1
```

Planning and configuration errors throw. Execution failures appear in `result.state`, alongside attempts, failed checks and their measurements. Independent branches continue. A dependent of a failed asset receives `upstream_failed`. Each ready asset takes one worker slot. The default is 16 workers, capped by `max_active_steps`.

## Update a time range

Use the following pattern for a table keyed by day. The full-refresh branch covers the entire history. The incremental branch selects exactly the interval being replaced.

```sql
/* @bruin
name: analytics.daily
type: duckdb.sql
materialization:
  type: table
  strategy: time_interval
  incremental_key: day
  time_granularity: date
@bruin */
SELECT CAST(paid_at AS DATE) AS day, SUM(cents) AS revenue_cents
FROM raw.payments
{% if not full_refresh %}
WHERE CAST(paid_at AS DATE) BETWEEN DATE '{{ start_date }}' AND DATE '{{ end_date }}'
{% endif %}
GROUP BY 1
```

On first creation, the executor renders the query with `full_refresh` enabled. Subsequent runs delete the selected interval and insert the rows returned by the query. Use `--full-refresh` to rebuild from the full source. Keep a complete snapshot as input for the two SCD2 strategies, which close the history of keys missing from the snapshot.

For a regular run the window defaults to yesterday in UTC. Both boundaries are inclusive. A date-only end includes its entire day. Set `--apply-interval-modifiers` to apply an asset's `interval_modifiers` during incremental runs. For example, `start: -2d` includes two earlier days.

### Preview a backfill

```sh
bruin-ts backfill shop --start-date 2026-03-28 --end-date 2026-03-30 \
  --timezone Europe/Berlin --partition daily --dry-run
```

Remove `--dry-run` to execute. The three local days span 71 hours across the spring clock change. A date end includes the day. A timestamp end marks the start of the next range. The runner translates each partition to inclusive UTC timestamps at microsecond precision, so use `start_timestamp` and `end_timestamp` for local calendar boundaries in timestamp queries.

Backfills run in sequence and stop at the first failure by default. Choose `--on-failure continue` to process later partitions too. The reported ID lets you inspect progress and resume.

```sh
bruin-ts backfill shop --continue "$BACKFILL_ID" --dry-run
bruin-ts backfill shop --continue "$BACKFILL_ID"
```

In TypeScript, pass `startDate`, `endDate`, `timezone`, `partition` and a dedicated `stateDir` to `runBackfill`. Resume with the same directory and `resume: true`. Use `partitions` to inspect the ranges or `nextRun` to compute the next scheduled time for an external scheduler.

## Recover a regular run

`bruin-ts run shop --continue` uses the latest checkpoint in `shop/logs/runs/orders`. The CLI also writes a report named for the logical run ID. Choose a dedicated `--state-dir` to isolate separate workflows, or `--no-log-file` for a one-off run. The API opts into checkpointing with `stateFile`.

After repairing a failed asset, pass the same `stateFile` with `resume: true`. The checkpoint restores the original window, selection, run ID and variables. The runner verifies the graph, destination, completed definitions and materialized tables before reusing successful work. It reuses in-memory tables while the same executor remains open and rebuilds them after a restart. Use a fresh run for a changed graph, destination or completed definition. Keep input snapshots and the destination database available throughout recovery.

A DuckDB transaction covers one asset, its SQL hooks and blocking checks. The filesystem checkpoint follows the commit. A process can exit between those two writes. Use repeatable replacements, keyed writes or destination receipts for work that may be retried. The [recovery example](examples/recovery.mjs) shows how a committed SQLite row and its receipt survive a lost acknowledgement.

## Add an executor

An executor owns the work for its asset type. This example checks that a file is present and reports its size. Save it as `executors.mjs`.

```js
import { stat } from 'node:fs/promises'
import { resolve } from 'node:path'

export default {
  async input_file({ asset, pipeline, signal, only }) {
    if (only === 'checks') return
    signal.throwIfAborted()
    const file = await stat(resolve(pipeline.root, asset.parameters.path))
    if (!file.isFile()) throw new Error('Expected an input file')
    return { metrics: { bytes: file.size } }
  },
}
```

Use a YAML asset with `type: input_file` and `parameters: {path: assets/orders.csv}`. Run it with `bruin-ts run shop --executors ./executors.mjs` or pass the exported object as `executors` to `runPipeline`. Handlers receive rendered parameters, the run window, a one-based attempt number and an abort signal. Forward the signal to the underlying operation. Return checks as task results and use `blocking: false` for warnings.

### Native integrations

| Package | Entry point or example |
| --- | --- |
| `deequ-typescript` and `openlineage` | [Verify rows and emit quality assertions](examples/integrations.mjs) |
| `airbyte-typescript` | `airbyteExecutor(runLocalSync, configure)` |
| `dbt-typescript` | `dbtExecutor(DbtRunner, command, onOutput)` |
| `sling-typescript`, `olake-typescript`, `transferia-typescript` | [Replication settings, stores and metrics](REPLICATION.md) |
| `lakeflow/checkpoints` and `lakeflow/replay` | [Replay duplicate deliveries and lost replies](examples/recovery.mjs) |

The core package includes Deequ and OpenLineage. Install the other packages you use alongside this library. Each optional adapter takes the runner from your application, so the application controls the connector version and configuration.

Run trusted projects and executor modules. Scripts inherit the host environment and run from the project directory. Keep credentials in the environment or an external secret store. Use nonsecret variables and metrics because run reports, checkpoints and lineage exports can include those values.
