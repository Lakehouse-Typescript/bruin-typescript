# Compatibility and verification

[Project overview](README.md) · [Quick start](README.md#run-an-orders-pipeline) · [CLI](README.md#run-the-local-cli) · [Guide](GUIDE.md)

Bruin TypeScript runs a local subset of the [Bruin project format](https://github.com/bruin-data/bruin). The TypeScript API and `bruin-ts` command share a parser, planner and scheduler. Node.js hosts the scheduler, and DuckDB executes local SQL. Applications can supply additional executors and decide when to start a run.

## Project files

| Area | Behavior |
| --- | --- |
| Discovery | `pipeline.yml` or `pipeline.yaml`, nested `assets/` and `tasks/`, SQL macros under `macros/`. Validation and unit tests can discover multiple projects in a directory. |
| Definitions | YAML asset and task files, `@bruin` blocks and inline declarations in SQL and scripts. An omitted name comes from the asset's relative path. |
| Configuration | Named environments in `.bruin.yml` or `.bruin.yaml`. `BRUIN_CONFIG_FILE_CONTENT` supplies inline YAML. `--config-file` and `BRUIN_CONFIG_FILE` select a file. Use writable DuckDB paths and explicit schema and table names. |
| Defaults | Asset defaults, connections, tags, hooks, parameters, columns, checks, retry counts and secret mapping. Retries set directly on a check or asset take priority, including zero. |
| Variables | A declared default and JSON Schema for each variable. The CLI applies `BRUIN_VARS` followed by `--var` overrides. Names and values are validated before execution. |
| Templates | MiniJinja renders SQL, hooks, checks, parameters and connections. Project macros, relative includes, strict variable lookup, date filters, `this`, `var`, `run_id` and `full_refresh` are available. |
| Time | `start`, `end` and `execution` each supply `_date`, `_date_nodash`, `_datetime` and `_timestamp` fields. Interval modifiers accept signed amounts in `ns`, `ms`, `s`, `m`, `h`, `d` and `M`. |
| Dependencies | Explicit names, same-connection DuckDB SELECT inference, and local table copies. Symbolic and URI dependencies contribute to lineage. Local execution orders each concrete asset dependency before its consumer. |
| Scheduling | Bounded parallel runs, cancellation, per-asset retries, calendar backfills, checkpoint recovery and cron calculations. The calling scheduler owns recurring triggers, catchup and coordination across pipelines. |

Use `validate` to check the graph, parse SQL and bind queries against empty in-memory relations. It reports unresolved external inputs as warnings and uses declared source columns where available. Raw scripts and hooks receive syntax checks where applicable. Use `validate --fast` for the structural and syntax checks, or `run --dry-run` to inspect the selected plan.

## Execution

| Asset | Supported work |
| --- | --- |
| `duckdb.sql` | SQL statements, table or view materialization, pre/post SQL hooks, blocking and advisory checks |
| `duckdb.seed` | CSV with a header and optional declared column types |
| `ingestr` | A local CSV, JSON, JSONL, NDJSON or Parquet file, or a table on the same DuckDB connection. Supports replace, append, truncate and merge. |
| `javascript`, `typescript` | Script files executed by the current Node.js runtime, using its native TypeScript support |
| `python`, `r`, `bash` | Script files executed with the host's `python3`, `Rscript` or `bash` |
| `noop` | Dependency barrier or quality checks on an existing relation |
| Registered types | Functions from the application's executor map or the CLI's `--executors` module, including the [native adapters](GUIDE.md#native-integrations) |

The planner resolves dependencies within one pipeline. Use an executor for a remote warehouse, a hosted service, a script that returns a table, or a cross-pipeline wait. Script processes inherit the environment and receive `BRUIN_ASSET`, `BRUIN_ENVIRONMENT`, `BRUIN_VARS`, `BRUIN_FULL_REFRESH` and the run's time fields. Both script streams go to stderr to keep CLI JSON readable.

### DuckDB tables

| Strategy | Behavior after initial creation |
| --- | --- |
| `create+replace` | Replace all rows and refresh the schema. This is the table default. |
| `append` | Insert the query result by column name. Supply new rows for each run. |
| `truncate+insert` | Empty the table and reload it while retaining the schema. |
| `delete+insert` | Stage the query once, replace matching `incremental_key` values and insert the staged rows. |
| `merge` | Match on declared `primary_key` columns. Set `update_on_merge` or `merge_sql` for SQL columns that change. |
| `time_interval` | Replace an inclusive range of `incremental_key` values with the query result. Set `time_granularity` to `date` or `timestamp`. |
| `ddl` | Create the table if needed from declared types, defaults, nullability and keys. |
| `scd2_by_time` | Track newer versions using a declared date or timestamp key and one input row per primary key. |
| `scd2_by_column` | Compare non-key columns and retain previous versions. Both history strategies add `_valid_from`, `_valid_until` and `_is_current`. |

### Quality and testing

- Column checks include `not_null`, `unique`, `positive`, `negative`, `non_negative`, `min`, `max`, `pattern`, `accepted_values` and `relationships`. Pair `unique` with `not_null` for a required identifier. Declare the referenced asset in `depends` for a relationship check.
- A custom check compares a single scalar to `value`, which defaults to zero. Set `count` to assert the number of rows returned by the query. A failing blocking check rolls back the asset. Set `blocking: false` for an advisory check.
- SQL unit tests use an isolated DuckDB instance with external access disabled. Use `inputs` or shared `fixtures`, variable overrides and `execution_time` to control a test. Compare the final query or named CTEs with `rows` and `count`. The defaults are `match: subset` and `order: any`. Choose `match: exact` to require the same row count and `order: strict` for ordered comparison. Each expected row compares the columns it lists.
- OpenLineage events represent the pipeline, executed assets and quality jobs. The quality facets carry measurements, severity and outcomes. Skipped assets retain their status in the run report.

## Reproduce the checks

From the checkout, run `npm ci` followed by `npm run check`. This checks formatting, lint, compilation, tests and a fresh installation of the packed artifact. The consumer check compiles a strict TypeScript program, runs the installed CLI and compares the resulting revenue by city. Run `npm run coverage` for a local coverage report.

The optional native tests run when the corresponding packages resolve in the checkout. With built sibling repositories, link the packages after `npm ci` and run the suite again.

```sh
npm install --no-save --package-lock=false --install-links=false --ignore-scripts \
  ../airbyte-typescript ../dbt-typescript ../olake-typescript \
  ../sling-typescript ../transferia-typescript \
  ../lakecheckpoints-typescript ../lakereplay-typescript
npm test
node examples/replication.mjs
node examples/recovery.mjs
```

The [streaming integration](REPLICATION.md#verify-the-streaming-workflow) has its own `npm run test:streaming` command for a workspace that also contains the broker and storage projects.

### Upstream fixtures

`npm run test:upstream -- /path/to/bruin` uses an existing checkout of [these upstream templates](https://github.com/bruin-data/bruin/tree/a7efc684db853cdcc20d48db8489be3888cdc16a/templates). The script loads the original files, validates the pipeline, executes in memory, compares result rows and validates the emitted events.

| Template | Assets | Column checks | Lineage events | Result checked |
| --- | ---: | ---: | ---: | --- |
| `duckdb` | 3 | 10 | 12 | Seed rows and grouped counts |
| `duckdb-example` | 4 | 6 | 16 | Four products and 185 total units in stock |
| `duckdb-lineage` | 4 | 0 | 10 | Four names and their countries |

These fixtures exercise the local DuckDB workflow. The [guide](GUIDE.md) describes the execution and recovery guarantees for applications adopting it.
