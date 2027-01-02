# Bruin TypeScript

Build and run data pipelines from Bruin project files or TypeScript. Load files into DuckDB, transform them with SQL, check the results, and send run events to an OpenLineage consumer. Use the same pipeline from a terminal or a Node.js process.

Node.js 22.18+ · ESM · [Quick start](#run-an-orders-pipeline) · [Install from source](#install-from-source) · [CLI](#run-the-local-cli) · [Guide](GUIDE.md) · [Compatibility](FEATURES.md) · [Replication](REPLICATION.md) · [Apache 2.0](LICENSE)

## Run an orders pipeline

From a checkout, run these commands to create a project with a local database, a CSV seed, a SQL transformation, and a reporting view.

```sh
npm ci
npm run build
node dist/cli.js init duckdb shop
node dist/cli.js validate shop
node dist/cli.js unit-test shop
node dist/cli.js run shop --openlineage shop/events.jsonl
node dist/cli.js query shop -q 'SELECT * FROM analytics.report ORDER BY position'
```

| City | Revenue in cents | Position |
| --- | ---: | ---: |
| Berlin | 1,600 | 1 |
| Oslo | 225 | 2 |

The [transformation](examples/orders/assets/revenue.sql) includes paid orders worth at least 100 cents. Its unit test uses four fixture rows. A separate quality check reconciles the actual revenue with the source.

Raise the threshold to 400 cents and rerun the report with its inputs. Berlin now has one qualifying order worth 1,250 cents.

```sh
node dist/cli.js plan shop --selector '+analytics.report'
node dist/cli.js run shop --selector '+analytics.report' --var minimum_cents=400
node dist/cli.js query shop -q 'SELECT * FROM analytics.report'
```

Use `npm run demo` for the [in-memory version](examples/orders.mjs).

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `bruin-ts`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

From the repository root, build the package and try it in a temporary project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && npx --offline bruin-ts validate node_modules/bruin-typescript/examples/orders)
```

The installed CLI reports `orders is valid (3 assets)`.

## Embed a pipeline

```ts
import { definePipeline, DuckDBExecutor, runPipeline } from 'bruin-typescript'

const pipeline = definePipeline({
  name: 'store',
  assets: [
    {
      name: 'orders',
      materialization: { type: 'table' },
      sql: 'SELECT * FROM (VALUES (1, 200), (2, 300)) AS t(id, cents)',
      columns: [{ name: 'id', checks: [{ name: 'unique' }, { name: 'not_null' }] }],
    },
    {
      name: 'revenue',
      materialization: { type: 'view' },
      sql: 'SELECT SUM(cents) AS total FROM orders',
    },
  ],
})

const duckdb = new DuckDBExecutor()
try {
  const result = await runPipeline(pipeline, { duckdb })
  if (!result.ok) throw new Error(result.state.find(a => a.error)?.error)
  console.log(await duckdb.query('SELECT total FROM revenue')) // [{ total: 500n }]
} finally {
  await duckdb.close()
}
```

The planner finds the dependency on `orders` in the SQL. Each DuckDB asset runs in a transaction and publishes its table once all blocking checks pass. If a check triggers a rollback, readers keep the previous table and independent branches can finish.

## Connect the Lakehouse packages

| Example | What to look for |
| --- | --- |
| [Deequ and OpenLineage](examples/integrations.mjs) | Deequ verifies the IDs and amounts before revenue runs. Lineage events include the outcomes. |
| [Sling and OLake](examples/replication.mjs) | Load SQLite, merge revisions into Iceberg and export a report. A replay writes zero additional rows. |
| [LakeFlow checkpoints and replay](examples/recovery.mjs) | Lose four acknowledgements, reopen the checkpoint store, reuse receipts and verify the corrected totals in DuckDB. |

The [guide](GUIDE.md) covers the optional packages, executor registration, selection, backfills and recovery. This is an independent TypeScript implementation of the [Bruin project format](https://github.com/bruin-data/bruin). The [compatibility guide](FEATURES.md) describes the local execution model and the upstream examples used for verification.
