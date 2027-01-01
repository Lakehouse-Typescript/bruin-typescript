import { lstatSync, readFileSync } from 'node:fs'
import { isAbsolute, join, relative, resolve, sep } from 'node:path'
import { Environment } from 'minijinja-js'
import { addDateTimeSupport } from 'minijinja-js/datetime'
import type { Temporal } from '@js-temporal/polyfill'
import type { Asset, Pipeline, RunWindow, Variables } from './types.js'
import { parseInstant } from './window.js'

function dateFields(name: string, value: string) {
  return {
    [name + '_date']: value.slice(0, 10),
    [name + '_date_nodash']: value.slice(0, 10).replaceAll('-', ''),
    [name + '_datetime']: value.slice(0, 19),
    [name + '_timestamp']: value,
  }
}

export function templateContext(pipeline: Pipeline, asset: Asset, window: RunWindow) {
  return {
    ...dateFields('start', window.start),
    ...dateFields('end', window.end),
    ...dateFields('execution', window.execution),
    pipeline: pipeline.name,
    this: asset.name,
    run_id: window.runId,
    full_refresh: window.fullRefresh,
    var: window.variables,
    schema_prefix: '',
    table_prefix: '',
    commit_hash: process.env.GIT_COMMIT ?? '',
  }
}

const months = 'January February March April May June July August September October November December'.split(
  ' ',
)
const weekdays = 'Monday Tuesday Wednesday Thursday Friday Saturday Sunday'.split(' ')
const pad = (n: number, digits = 2) => String(n).padStart(digits, '0')

// Keep the clock layout separate from the offset. Bruin applies filters to local calendar fields.
function filterDate(text: string) {
  const named = /^(\d\d) ([a-z]{3}) (\d{4})( .+)?$/i.exec(text)
  if (named) {
    const month = months.findIndex((name) => name.toLowerCase().startsWith(named[2].toLowerCase())) + 1
    text = `${named[3]}-${pad(month)}-${named[1]}${named[4] ?? ''}`
  }
  const zone = /(?:Z|[+-]\d\d:\d\d)$/.exec(text)?.[0] ?? ''
  const value = parseInstant(text).toZonedDateTimeISO(zone && zone !== 'Z' ? zone : 'UTC')
  const layout = text.slice(10, text.length - zone.length)
  const suffix = zone && value.offset === '+00:00' ? 'Z' : zone
  return { value, layout, suffix, named }
}

function modify(text: string, change: (date: Temporal.ZonedDateTime) => Temporal.ZonedDateTime) {
  const { value, layout, suffix, named } = filterDate(text)
  const changed = change(value)
  const date = named
    ? `${pad(changed.day)} ${months[changed.month - 1].slice(0, 3)} ${pad(changed.year, 4)}`
    : changed.toPlainDate().toString()
  if (!layout) return date
  const clock = changed.toPlainTime().toString({ fractionalSecondDigits: 6 })
  return date + layout[0] + clock.slice(0, layout.length - 1) + suffix
}

function formatDate(text: string, format: string) {
  const { value: t } = filterDate(text)
  const month = months[t.month - 1]
  const weekday = weekdays[t.dayOfWeek - 1]
  const fields: Record<string, string> = {
    Y: pad(t.year, 4),
    y: pad(t.year % 100),
    m: pad(t.month),
    d: pad(t.day),
    j: pad(t.dayOfYear, 3),
    H: pad(t.hour),
    I: pad(t.hour % 12 || 12),
    M: pad(t.minute),
    S: pad(t.second),
    f: pad(t.millisecond * 1000 + t.microsecond, 6),
    p: t.hour < 12 ? 'AM' : 'PM',
    A: weekday,
    a: weekday.slice(0, 3),
    B: month,
    b: month.slice(0, 3),
    z: 'Z',
    Z: 'Z',
    '%': '%',
  }
  return format.replace(/%(.)/g, (pair, code: string) => fields[code] ?? pair)
}

function dateFilters(env: Environment) {
  addDateTimeSupport(env)
  env.addGlobal('TIMEZONE', 'UTC')
  env.addFilter('date_format', formatDate)
  for (const unit of ['years', 'months', 'days', 'hours', 'minutes', 'seconds', 'milliseconds']) {
    const add = (text: string, ...args: unknown[]) => {
      const count = Number(args[0])
      if (args.length !== 1 || !/^[+-]?\d+$/.test(String(args[0])) || !Number.isSafeInteger(count)) {
        throw new Error('Expected an integer duration')
      }
      return modify(text, (time) => {
        // Go's AddDate carries excess days into the next month, including February 29.
        if (unit === 'months' || unit === 'years') {
          return time
            .with({ day: 1 })
            .add({ [unit]: count })
            .add({ days: time.day - 1 })
        }
        return time.add({ [unit]: count })
      })
    }
    env.addFilter('add_' + unit, add)
    if (unit === 'days') env.addFilter('date_add', add)
  }
  env.addFilter('truncate_year', (s: string) => modify(s, (t) => t.with({ month: 1, day: 1 }).startOfDay()))
  env.addFilter('truncate_month', (s: string) => modify(s, (t) => t.with({ day: 1 }).startOfDay()))
  env.addFilter('truncate_day', (s: string) => modify(s, (t) => t.startOfDay()))
  env.addFilter('truncate_hour', (s: string) =>
    modify(s, (t) => t.round({ smallestUnit: 'hour', roundingMode: 'floor' })),
  )
}

function include(root: string, name: string) {
  const path = relative(root, resolve(root, name))
  if (isAbsolute(name) || isAbsolute(path) || path.split(sep)[0] === '..')
    throw new Error('Template must stay within the pipeline')
  let file = root
  for (const part of path.split(sep)) {
    file = join(file, part)
    if (lstatSync(file).isSymbolicLink()) throw new Error('Template paths must be regular files')
  }
  return readFileSync(file, 'utf8')
}

function mapStrings<T>(value: T, render: (s: string) => string): T {
  if (typeof value === 'string') return render(value) as T
  if (Array.isArray(value)) return value.map((item) => mapStrings(item, render)) as T
  if (value && typeof value === 'object')
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, mapStrings(v, render)])) as T
  return value
}

export function assetWindow(asset: Asset, window: RunWindow): RunWindow {
  const fullRefresh =
    !asset.full_refresh_restricted && (window.fullRefresh || asset.parameters.full_refresh === true)
  const start =
    fullRefresh && asset.start_date && ['ingestr', 'python'].includes(asset.type)
      ? parseInstant(asset.start_date).toString({ fractionalSecondDigits: 6 })
      : window.start
  return { ...window, fullRefresh, start }
}

export function renderAsset(pipeline: Pipeline, asset: Asset, window: RunWindow): Asset {
  const context = templateContext(pipeline, asset, window)
  const env = new Environment()
  try {
    env.undefinedBehavior = 'strict'
    // YAML has already been decoded. Render each scalar as plain text regardless of filename.
    env.setAutoEscapeCallback(() => 'none')
    env.fuel = 1_000_000
    env.enablePyCompat()
    env.setLoader((name) => include(pipeline.root, name))
    dateFilters(env)
    const render = (text: string) => {
      if (!/{[{%#]/.test(text)) return text
      const source = pipeline.macros ? pipeline.macros + '\n' + text : text
      return env.renderNamedStr(asset.file ?? asset.name, source, context).trim()
    }
    const enabled = typeof asset.enabled === 'string' ? render(asset.enabled).toLowerCase() : asset.enabled
    if (typeof enabled === 'string' && !['true', 'false'].includes(enabled))
      throw new Error('enabled must render to true or false')
    return {
      ...asset,
      enabled: typeof enabled === 'string' ? enabled === 'true' : enabled,
      sql: asset.sql === undefined ? undefined : render(asset.sql),
      connection: asset.connection && render(asset.connection),
      parameters: mapStrings<Variables>(asset.parameters, render),
      custom_checks: mapStrings(asset.custom_checks, render),
      hooks: mapStrings(asset.hooks, render),
      materialization: mapStrings(asset.materialization, render),
      columns: asset.columns.map((column) => ({
        ...column,
        merge_sql: column.merge_sql && render(column.merge_sql),
        checks: mapStrings(column.checks, render),
      })),
    }
  } catch (error) {
    throw new Error(
      `${asset.file ?? asset.name}: template error: ${error instanceof Error ? error.message : error}`,
      { cause: error },
    )
  } finally {
    env.free()
  }
}
