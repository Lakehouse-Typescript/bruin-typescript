import { resolve } from 'node:path'
import {
  databasePath,
  localFile,
  locatePipeline,
  mapping,
  readAssets,
  readEnvironment,
  readMacros,
  readYaml,
  string,
} from './project-files.js'
import type { Asset, AssetInput, Check, Column, Dependency, Hooks, Pipeline, PipelineInput } from './types.js'

function integer(value: unknown, field: string, minimum = 0) {
  if (value !== undefined && (typeof value !== 'number' || !Number.isSafeInteger(value) || value < minimum)) {
    throw new Error(`${field} must be an integer >= ${minimum}`)
  }
}

function bool(value: unknown, field: string) {
  if (value !== undefined && typeof value !== 'boolean') throw new Error(`${field} must be a boolean`)
}

function date(value: unknown, field: string) {
  if (value === undefined) return
  string(value, field)
  if (
    !/^\d{4}-\d{2}-\d{2}$/.test(value) ||
    !Number.isFinite(Date.parse(value)) ||
    new Date(value).toISOString().slice(0, 10) !== value
  ) {
    throw new Error(`${field} must be a valid YYYY-MM-DD date`)
  }
}

function array<T>(values: T[] | undefined, field: string): T[] {
  if (values === undefined) return []
  if (!Array.isArray(values)) throw new Error(`${field} must be an array`)
  return values
}

function strings(values: string[] | undefined, field: string) {
  return array(values, field).map((value, i) => {
    string(value, `${field}[${i}]`)
    return value
  })
}

function named<T extends { name: string }>(values: T[] | undefined, field: string): T[] {
  const names = new Set<string>()
  return array(values, field).map((item, index) => {
    const path = `${field}[${index}]`
    mapping(item, path)
    string(item.name, `${path}.name`)
    const name = item.name.toLowerCase()
    if (names.has(name)) throw new Error(`${field}: duplicate name "${item.name}"`)
    names.add(name)
    return item
  })
}

// Asset declarations win and keep their order. Missing defaults follow the explicit entries.
function mergeNamed<T extends { name: string }>(
  entries: T[],
  defaults: T[],
  merge?: (entry: T, fallback?: T) => T,
): T[] {
  const unused = new Map(defaults.map((item) => [item.name.toLowerCase(), item]))
  const merged = entries.map((item) => {
    const key = item.name.toLowerCase()
    const fallback = unused.get(key)
    unused.delete(key)
    return merge ? merge(item, fallback) : { ...fallback, ...item }
  })
  for (const fallback of unused.values()) merged.push(merge ? merge(fallback) : { ...fallback })
  return merged
}

function checkOptions(check: Check, path: string) {
  bool(check.blocking, `${path}.blocking`)
  integer(check.retries, `${path}.retries`)
}

function checks(column: Column | undefined, path: string) {
  const entries = array(column?.checks, path).map((check) =>
    typeof check === 'string' ? { name: check } : check,
  )
  return named(entries, path)
}

function columns(asset: AssetInput, defaults: Partial<AssetInput>) {
  return mergeNamed(
    named(asset.columns, 'columns'),
    named(defaults.columns, 'default.columns'),
    (entry, fallback) => {
      const path = `columns.${entry.name}`
      const column = { ...fallback, ...entry }
      for (const key of ['primary_key', 'update_on_merge', 'nullable'] as const)
        bool(column[key], `${path}.${key}`)
      for (const key of ['type', 'merge_sql'] as const)
        if (column[key] !== undefined) string(column[key], `${path}.${key}`)
      if (column.foreign_key !== undefined) {
        mapping(column.foreign_key, `${path}.foreign_key`)
        string(column.foreign_key.table, `${path}.foreign_key.table`)
        string(column.foreign_key.column, `${path}.foreign_key.column`)
      }
      column.checks = mergeNamed(checks(entry, `${path}.checks`), checks(fallback, `default.${path}.checks`))
      for (const check of column.checks) checkOptions(check, `${path}.checks.${check.name}`)
      return column
    },
  )
}

function dependencies(asset: AssetInput, defaults: Partial<AssetInput>) {
  const depends = new Set<string>(),
    symbolic = new Set<string>(),
    uris = new Set<string>()
  const modes = new Set(['full', 'symbolic', 'first', 'last', 'any'])
  for (const values of [asset.depends, defaults.depends]) {
    if (values === undefined) continue
    // Bruin accepts a single dependency in YAML as well as a list.
    const entries: Dependency[] = Array.isArray(values) ? values : [values]
    for (const entry of entries) {
      if (typeof entry === 'string') {
        string(entry, 'depends')
        depends.add(entry)
        continue
      }
      mapping(entry, 'depends entry')
      if (Object.hasOwn(entry, 'asset') === Object.hasOwn(entry, 'uri'))
        throw new Error('depends entry must specify either asset or uri')
      const mode = 'mode' in entry ? entry.mode : undefined
      if (mode !== undefined && (typeof mode !== 'string' || !modes.has(mode))) {
        throw new Error('Invalid depends mode')
      }
      if ('uri' in entry) {
        string(entry.uri, 'depends.uri')
        uris.add(entry.uri)
      } else {
        string(entry.asset, 'depends.asset')
        if (entry.mode === 'symbolic') symbolic.add(entry.asset)
        else depends.add(entry.asset)
      }
    }
  }
  for (const name of depends) symbolic.delete(name)
  return {
    depends: asset.depends === undefined && defaults.depends === undefined ? undefined : [...depends],
    symbolic: [...symbolic],
    uris: [...uris],
  }
}

function hooks(asset: AssetInput, defaults: Partial<AssetInput>, type: string) {
  const inherited = defaults.hooks as (Hooks & { applicable_type?: string[] }) | undefined
  const allowed = strings(inherited?.applicable_type, 'default.hooks.applicable_type')
  const apply = type.endsWith('.sql') && (!allowed.length || allowed.includes(type))
  if (!asset.hooks && !(apply && inherited)) return
  const output: Hooks = {}
  for (const phase of ['pre', 'post'] as const) {
    const local = array(asset.hooks?.[phase], `hooks.${phase}`)
    const queries = local.length || !apply ? local : array(inherited?.[phase], `default.hooks.${phase}`)
    for (const hook of queries) {
      mapping(hook, `hooks.${phase}`)
      string(hook.query, `hooks.${phase}.query`)
    }
    if (queries.length) output[phase] = queries
  }
  return output
}

function secrets(asset: AssetInput, defaults: Partial<AssetInput>) {
  const result = new Map<string, { key: string; inject_as?: string }>()
  for (const values of [asset.secrets, defaults.secrets]) {
    for (const item of array(values, 'secrets')) {
      mapping(item, 'secrets entry')
      string(item.key, 'secrets.key')
      if (item.inject_as !== undefined) string(item.inject_as, 'secrets.inject_as')
      if (!result.has(item.key)) result.set(item.key, item)
    }
  }
  return result.size ? [...result.values()] : undefined
}

const platforms = new Map(
  Object.entries({
    bq: 'google_cloud_platform',
    pg: 'postgres',
    sf: 'snowflake',
    rs: 'redshift',
    ms: 'mssql',
    my: 'mysql',
    fw: 'fabric',
    motherduck: 'duckdb',
  }),
)

function connectionName(type: string, parameters: Record<string, unknown>, pipeline: PipelineInput) {
  let provider = type.split('.')[0]
  if (type === 'ingestr') {
    if (parameters.destination_connection !== undefined) {
      string(parameters.destination_connection, 'parameters.destination_connection')
      return parameters.destination_connection
    }
    if (typeof parameters.destination !== 'string') return
    provider = parameters.destination
  } else if (!type.includes('.')) return
  const platform = platforms.get(provider) ?? provider
  const connections = pipeline.default_connections
  if (connections && Object.hasOwn(connections, platform)) return connections[platform]
  return `${platform === 'google_cloud_platform' ? 'gcp' : platform}-default`
}

function validateFields(asset: Partial<AssetInput> & { refresh_restricted?: boolean }) {
  for (const key of ['parameters', 'hooks', 'meta', 'materialization', 'interval_modifiers'] as const) {
    if (asset[key] !== undefined) mapping(asset[key], key)
  }
  for (const key of ['file', 'type', 'connection'] as const) {
    if (asset[key] !== undefined) string(asset[key], key)
  }
  if (asset.sql !== undefined && typeof asset.sql !== 'string') throw new Error('sql must be a string')
  if (typeof asset.enabled !== 'string' || !/\{[{%]/.test(asset.enabled)) bool(asset.enabled, 'enabled')
  date(asset.start_date, 'start_date')
  integer(asset.retries, 'retries')
  bool(asset.full_refresh_restricted, 'full_refresh_restricted')
  bool(asset.refresh_restricted, 'refresh_restricted')
  return asset.full_refresh_restricted ?? asset.refresh_restricted
}

function normalizeAsset(
  asset: AssetInput & { refresh_restricted?: boolean },
  pipeline: PipelineInput,
  root: string,
): Asset {
  const defaults = pipeline.default ?? {}
  const restricted = validateFields(asset)
  const type = asset.type ?? defaults.type ?? (asset.sql !== undefined ? 'duckdb.sql' : undefined)
  string(type, 'type')
  const parameters = { ...defaults.parameters, ...asset.parameters }
  const connection = asset.connection ?? defaults.connection ?? connectionName(type, parameters, pipeline)
  const tags = [...new Set([...strings(asset.tags, 'tags'), ...strings(defaults.tags, 'default.tags')])]
  const materialization = asset.materialization
    ? { ...defaults.materialization, ...asset.materialization }
    : defaults.materialization && { ...defaults.materialization }
  if (materialization) {
    string(materialization.type, 'materialization.type')
    materialization.type = materialization.type.toLowerCase()
    for (const key of ['strategy', 'time_granularity'] as const) {
      const value = materialization[key]
      if (value !== undefined) {
        string(value, `materialization.${key}`)
        materialization[key] = value.toLowerCase()
      }
    }
    if (materialization.incremental_key !== undefined)
      string(materialization.incremental_key, 'materialization.incremental_key')
  }
  if (type.endsWith('.sql') && !asset.sql?.trim() && materialization?.strategy !== 'ddl') {
    throw new Error('SQL assets require a query in the asset file or sql property')
  }
  const custom_checks = mergeNamed(
    named(asset.custom_checks, 'custom_checks'),
    named(defaults.custom_checks, 'default.custom_checks'),
  )
  for (const check of custom_checks) {
    string(check.query, `custom_checks.${check.name}.query`)
    integer(check.count, `custom_checks.${check.name}.count`)
    checkOptions(check, `custom_checks.${check.name}`)
  }
  return {
    ...defaults,
    ...asset,
    type,
    connection,
    parameters,
    tags,
    custom_checks,
    materialization,
    file: asset.file && resolve(root, asset.file),
    meta: { ...defaults.meta, ...asset.meta },
    retries: asset.retries ?? defaults.retries ?? pipeline.retries ?? 0,
    full_refresh_restricted: restricted ?? defaults.full_refresh_restricted,
    columns: columns(asset, defaults),
    hooks: hooks(asset, defaults, type),
    secrets: secrets(asset, defaults),
    ...dependencies(asset, defaults),
  }
}

/** Normalize a programmatic pipeline using the same defaults as a filesystem project. */
export function definePipeline(input: PipelineInput): Pipeline {
  mapping(input, 'pipeline')
  string(input.name, 'pipeline.name')
  const pipeline = structuredClone(input)
  if (!Array.isArray(pipeline.assets) || !pipeline.assets.length)
    throw new Error(`${input.name}: expected at least one asset`)
  if (pipeline.root !== undefined) string(pipeline.root, 'pipeline.root')
  if (pipeline.schedule !== undefined) string(pipeline.schedule, 'schedule')
  if (pipeline.environment !== undefined) string(pipeline.environment, 'environment')
  if (pipeline.macros !== undefined && typeof pipeline.macros !== 'string')
    throw new Error('macros must be a string')
  date(pipeline.start_date, 'pipeline.start_date')
  bool(pipeline.catchup, 'catchup')
  integer(pipeline.retries, 'pipeline.retries')
  integer(pipeline.concurrency, 'concurrency', 1)
  integer(pipeline.max_active_steps, 'max_active_steps', 1)
  strings(pipeline.tags, 'pipeline.tags')
  for (const key of [
    'variables',
    'meta',
    'databases',
    'sources',
    'default',
    'default_connections',
  ] as const) {
    if (pipeline[key] !== undefined) mapping(pipeline[key], key)
  }
  if (pipeline.default) {
    for (const key of ['name', 'file', 'sql'])
      if (Object.hasOwn(pipeline.default, key)) throw new Error(`Invalid default.${key}`)
    pipeline.default.full_refresh_restricted = validateFields(pipeline.default)
  }
  for (const [platform, name] of Object.entries(pipeline.default_connections ?? {})) {
    string(name, `default_connections.${platform}`)
  }
  const variables = pipeline.variables ?? {}
  for (const [key, schema] of Object.entries(variables)) {
    mapping(schema, `variables.${key}`)
    if (!Object.hasOwn(schema, 'default')) throw new Error(`variables.${key} requires a default`)
  }
  const root = resolve(pipeline.root ?? '.')
  const databases = Object.fromEntries(
    Object.entries(pipeline.databases ?? {}).map(([name, path]) => [
      name,
      databasePath(path, root, `databases.${name}`),
    ]),
  )
  for (const [name, source] of Object.entries(pipeline.sources ?? {})) {
    if (Object.hasOwn(databases, name)) throw new Error(`Duplicate connection "${name}"`)
    mapping(source, `sources.${name}`)
    string(source.type, `sources.${name}.type`)
    source.path = localFile(source.path, root, `sources.${name}.path`)
    if (source.encoding !== undefined) string(source.encoding, `sources.${name}.encoding`)
  }
  const names = new Set<string>()
  const assets = pipeline.assets.map((asset, index) => {
    mapping(asset, `assets[${index}]`)
    string(asset.name, `assets[${index}].name`)
    const key = asset.name.toLowerCase()
    if (names.has(key)) throw new Error(`Duplicate asset name: ${asset.name}`)
    names.add(key)
    try {
      return normalizeAsset(asset, pipeline, root)
    } catch (error) {
      throw new Error(
        `${asset.file ?? asset.name}: ${error instanceof Error ? error.message : String(error)}`,
        { cause: error },
      )
    }
  })
  return { ...pipeline, root, assets, databases, variables, environment: pipeline.environment ?? 'default' }
}

/** Load a pipeline directory, pipeline file, or asset path. Asset paths also set the run target. */
export async function loadPipeline(
  path = '.',
  options: { environment?: string; configFile?: string } = {},
): Promise<Pipeline> {
  const { root, file, target } = locatePipeline(path)
  const [config, assets, macros, environment] = await Promise.all([
    readYaml(file),
    readAssets(root),
    readMacros(root),
    readEnvironment(root, options),
  ])
  const name = config.name ?? config.id
  string(name, `${file}: name`)
  const pipeline = definePipeline({ ...config, name, assets, root, macros, ...environment })
  if (target) {
    const selected = pipeline.assets.find((asset) => asset.file === target)
    if (!selected) throw new Error(`${target} is not a Bruin asset in ${file}`)
    pipeline.target = selected.name
  }
  return pipeline
}
