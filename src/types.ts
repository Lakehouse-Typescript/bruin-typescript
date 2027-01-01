export type Variables = Record<string, unknown>
export type VariableSchema = { default: unknown; [key: string]: unknown }

export interface Check {
  name: string
  value?: unknown
  blocking?: boolean
  retries?: number
  description?: string
}
export interface CustomCheck extends Check {
  query: string
  count?: number
}
export interface Column {
  name: string
  type?: string
  description?: string
  nullable?: boolean
  default?: string
  precision?: number
  scale?: number
  length?: number
  primary_key?: boolean
  update_on_merge?: boolean
  merge_sql?: string
  foreign_key?: { table: string; column: string }
  checks?: Check[]
}
export interface Materialization {
  type: string
  strategy?: string
  incremental_key?: string
  time_granularity?: string
  [key: string]: unknown
}
export interface Hooks {
  pre?: { query: string }[]
  post?: { query: string }[]
}
export type Dependency = string | { asset: string; mode?: string } | { uri: string; mode?: string }
export interface AssetInput {
  unit_tests?: import('./unit.js').UnitTest[]
  name: string
  type?: string
  description?: string
  connection?: string
  file?: string
  sql?: string
  depends?: Dependency[]
  tags?: string[]
  parameters?: Variables
  retries?: number
  materialization?: Materialization
  columns?: Column[]
  custom_checks?: CustomCheck[]
  hooks?: Hooks
  full_refresh_restricted?: boolean
  interval_modifiers?: { start?: string | number; end?: string | number }
  start_date?: string
  enabled?: boolean | string
  owner?: string
  meta?: Variables
  secrets?: { key: string; inject_as?: string }[]
}
export interface Asset extends AssetInput {
  type: string
  /** Absolute path of the defining file for filesystem assets. */
  file?: string
  /** Undefined enables SQL inference. Empty arrays explicitly disable it. */
  depends?: string[]
  symbolic: string[]
  uris: string[]
  tags: string[]
  parameters: Variables
  retries: number
  columns: Column[]
  custom_checks: CustomCheck[]
}
export interface PipelineInput {
  fixtures?: import('./unit.js').Fixture[]
  name: string
  assets: AssetInput[]
  root?: string
  schedule?: string
  start_date?: string
  catchup?: boolean
  retries?: number
  max_active_steps?: number
  concurrency?: number
  default?: Partial<AssetInput>
  default_connections?: Record<string, string>
  variables?: Record<string, VariableSchema>
  tags?: string[]
  owner?: string
  meta?: Variables
  macros?: string
  databases?: Record<string, string>
  sources?: Record<string, { type: string; path: string; encoding?: string }>
  environment?: string
}
export interface Pipeline extends PipelineInput {
  root: string
  assets: Asset[]
  variables: Record<string, VariableSchema>
  /** Named DuckDB connections, resolved to absolute paths or :memory:. */
  databases: Record<string, string>
  environment: string
  /** Asset selected by passing a file to loadPipeline. */
  target?: string
}
export interface RunWindow {
  /** Inclusive UTC timestamps with six fractional digits. */
  start: string
  end: string
  execution: string
  fullRefresh: boolean
  runId: string
  variables: Variables
}
export type TaskStatus = 'succeeded' | 'failed' | 'skipped' | 'upstream_failed' | 'pending'
export interface TaskResult {
  type: 'main' | 'column_test' | 'custom_test'
  name?: string
  status: TaskStatus
  attempts?: number
  error?: string
  /** The check could not return a measurement, for example when its SQL failed. */
  evaluationError?: boolean
  blocking?: boolean
  column?: string
  actual?: unknown
  expected?: unknown
}
export interface AssetResult {
  depends?: string[]
  name: string
  status: TaskStatus
  tasks: TaskResult[]
  startedAt?: string
  finishedAt?: string
  error?: string
  metrics?: Record<string, number | string | boolean>
}
export interface RunResult {
  run_id: string
  pipeline: string
  ok: boolean
  startedAt: string
  finishedAt: string
  state: AssetResult[]
  summary: Partial<Record<TaskResult['type'], Partial<Record<TaskStatus, number>>>>
  window: RunWindow
}
export interface ExecutionContext {
  pipeline: Pipeline
  /** Rendered for this interval. Use render(true) for a missing incremental target. */
  asset: Asset
  window: RunWindow
  database: string
  render(fullRefresh: boolean): Asset
  signal: AbortSignal
  only?: 'main' | 'checks'
  attempt: number
}
export interface ExecutionResult {
  checks?: TaskResult[]
  metrics?: Record<string, number | string | boolean>
}
export type AssetExecutor = (
  context: ExecutionContext,
) => Promise<ExecutionResult | void> | ExecutionResult | void
