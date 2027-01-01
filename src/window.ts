import { randomUUID } from 'node:crypto'
import { Temporal } from '@js-temporal/polyfill'
import { Ajv } from 'ajv'
import { CronExpressionParser } from 'cron-parser'
import type { Pipeline, RunWindow, Variables } from './types.js'

export interface WindowOptions {
  startDate?: string
  endDate?: string
  executionDate?: string
  fullRefresh?: boolean
  runId?: string
  variables?: Variables
  now?: () => Date
}

const datePattern = /^\d{4}-\d\d-\d\d$/
export function parseInstant(text: string, zone = 'UTC'): Temporal.Instant {
  if (!/^\d{4}-\d\d-\d\d(?:[ T]\d\d:\d\d(?::\d\d(?:\.\d{1,6})?)?(?:Z|[+-]\d\d:\d\d)?)?$/.test(text)) {
    throw new Error(`Invalid date or timestamp "${text}". Use YYYY-MM-DD or an ISO timestamp.`)
  }
  if (/Z|[+-]\d\d:\d\d$/.test(text)) return Temporal.Instant.from(text)
  return Temporal.PlainDateTime.from(text).toZonedDateTime(zone).toInstant()
}

export function timestamp(time: Temporal.Instant): string {
  return time.toString({ fractionalSecondDigits: 6 })
}

function resolveVariables(pipeline: Pipeline, overrides: Variables): Variables {
  const values: Variables = {}
  for (const key of Object.keys(overrides)) {
    if (!Object.hasOwn(pipeline.variables, key)) throw new Error(`Unknown pipeline variable: ${key}`)
  }
  if (!Object.keys(pipeline.variables).length) return values
  const validator = new Ajv({
    strict: false,
    validateFormats: false,
    allErrors: true,
    ownProperties: true,
    addUsedSchema: false,
  })
  for (const [key, schema] of Object.entries(pipeline.variables)) {
    if (!Object.hasOwn(schema, 'default')) throw new Error(`Variable ${key} requires a default`)
    const value = Object.hasOwn(overrides, key) ? overrides[key] : schema.default
    try {
      const check = validator.compile(schema.type === 'int' ? { ...schema, type: 'integer' } : schema)
      if (schema.$async) throw new Error('Use a synchronous variable schema')
      if (!check(value)) throw new Error(validator.errorsText(check.errors, { dataVar: key }))
    } catch (error) {
      throw new Error(`Invalid variable ${key}: ${error instanceof Error ? error.message : error}`, {
        cause: error,
      })
    }
    Object.defineProperty(values, key, { value: structuredClone(value), enumerable: true })
  }
  return values
}

export function createRunWindow(pipeline: Pipeline, options: WindowOptions = {}): RunWindow {
  if (options.runId !== undefined && (typeof options.runId !== 'string' || !options.runId.trim()))
    throw new Error('runId must be a non-empty string')
  const execution = parseInstant(options.executionDate ?? (options.now?.() ?? new Date()).toISOString())
  const yesterday = execution.toZonedDateTimeISO('UTC').toPlainDate().subtract({ days: 1 }).toString()
  const start = parseInstant(options.startDate ?? yesterday)
  const endText = options.endDate ?? yesterday
  let end = parseInstant(endText)
  if (datePattern.test(endText)) end = end.add({ hours: 24 }).subtract({ microseconds: 1 })
  if (Temporal.Instant.compare(start, end) > 0) throw new Error('Start date must be on or before end date')
  return {
    start: timestamp(start),
    end: timestamp(end),
    execution: timestamp(execution),
    runId: options.runId ?? randomUUID(),
    fullRefresh: options.fullRefresh ?? false,
    variables: resolveVariables(pipeline, options.variables ?? {}),
  }
}

export function nextRun(schedule: string, after = new Date(), timezone = 'UTC'): Date {
  const expression = /^[a-z]+$/i.test(schedule) ? '@' + schedule : schedule
  return CronExpressionParser.parse(expression, { currentDate: after, tz: timezone }).next().toDate()
}

export interface BackfillRange {
  startDate: string
  endDate: string
  timezone?: string
  partition?: 'hourly' | 'daily' | 'weekly' | 'monthly' | 'yearly' | `${number}h` | `${number}m`
}
export interface Partition {
  startDate: string
  endDate: string
}

/** Calendar partitions respect local midnights. Each child receives an inclusive microsecond end. */
export function* partitions(range: BackfillRange): Generator<Partition> {
  const tz = range.timezone ?? 'UTC'
  let start = parseInstant(range.startDate, tz).toZonedDateTimeISO(tz)
  let stop = parseInstant(range.endDate, tz).toZonedDateTimeISO(tz)
  if (datePattern.test(range.endDate)) stop = stop.add({ days: 1 }).startOfDay()
  if (Temporal.ZonedDateTime.compare(start, stop) >= 0)
    throw new Error('Backfill range must have positive duration')
  const unit = range.partition ?? 'daily'
  while (Temporal.ZonedDateTime.compare(start, stop) < 0) {
    let next: Temporal.ZonedDateTime
    switch (unit) {
      case 'hourly':
        next = start.add({ hours: 1 })
        break
      case 'daily':
        next = start.add({ days: 1 }).startOfDay()
        break
      case 'weekly':
        next = start.add({ days: 8 - start.dayOfWeek }).startOfDay()
        break
      case 'monthly':
        next = start.with({ day: 1 }).add({ months: 1 }).startOfDay()
        break
      case 'yearly':
        next = start.with({ day: 1, month: 1 }).add({ years: 1 }).startOfDay()
        break
      default: {
        const match = /^([1-9]\d*)(h|m)$/.exec(unit)
        if (!match) throw new Error(`Invalid backfill partition: ${unit}`)
        next = start.add({ minutes: Number(match[1]) * (match[2] === 'h' ? 60 : 1) })
      }
    }
    if (Temporal.ZonedDateTime.compare(next, stop) > 0) next = stop
    yield {
      startDate: timestamp(start.toInstant()),
      endDate: timestamp(next.toInstant().subtract({ microseconds: 1 })),
    }
    start = next
  }
}
