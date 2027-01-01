import type { Asset, Pipeline, RunWindow } from './types.js'
import { assetWindow, renderAsset } from './render.js'
import { parseInstant, timestamp } from './window.js'

function shift(value: string, delta: unknown): string {
  if (delta === undefined || delta === '0' || delta === 0) return value
  const match = typeof delta === 'string' && /^([+-]?\d+)(ns|ms|s|m|h|d|M)$/.exec(delta)
  if (!match) throw new Error(`Invalid interval modifier: ${delta}`)
  const units: Record<string, string> = {
    ns: 'nanoseconds',
    ms: 'milliseconds',
    s: 'seconds',
    m: 'minutes',
    h: 'hours',
    d: 'days',
    M: 'months',
  }
  const time = parseInstant(value).toZonedDateTimeISO('UTC')
  return timestamp(time.add({ [units[match[2]]]: Number(match[1]) }).toInstant())
}

export function effectiveWindow(
  pipeline: Pipeline,
  asset: Asset,
  window: RunWindow,
  apply?: boolean,
): RunWindow {
  const local = assetWindow(asset, window)
  const modifiers = asset.interval_modifiers
  if (!apply || window.fullRefresh || local.fullRefresh || !modifiers) return local
  // Modifier expressions see the original window. Asset SQL sees the shifted one.
  const rendered = renderAsset(
    pipeline,
    {
      ...asset,
      sql: undefined,
      parameters: modifiers,
      materialization: undefined,
      enabled: true,
      connection: undefined,
      columns: [],
      custom_checks: [],
      hooks: undefined,
    },
    local,
  ).parameters
  const start = shift(local.start, rendered.start)
  const end = shift(local.end, rendered.end)
  if (start > end) throw new Error(`${asset.name}: interval modifiers put the start after the end`)
  return { ...local, start, end }
}
