import assert from 'node:assert/strict'
import test from 'node:test'
import { createRunWindow, definePipeline, renderAsset } from 'bruin-typescript'

const pipeline = definePipeline({ name: 'dates', assets: [{ name: 'report', type: 'noop' }] })
const window = createRunWindow(pipeline, { startDate: '2024-02-29', endDate: '2024-02-29' })

function render(expression) {
  const asset = { ...pipeline.assets[0], sql: '{{ ' + expression + ' }}' }
  return renderAsset(pipeline, asset, window).sql
}

test('date filters preserve input layouts and normalize calendar overflow like Bruin', () => {
  assert.equal(render('start_date | add_years(1)'), '2025-03-01')
  assert.equal(render("'2024-01-31' | add_months('1')"), '2024-03-02')
  assert.equal(render("'2024-03-31' | add_months(-1)"), '2024-03-02')
  assert.equal(render("'2024-03-01' | date_add(-1)"), '2024-02-29')
  assert.equal(render("'31 Dec 2024' | add_days(1)"), '01 Jan 2025')
  assert.equal(render("'2023-12-31 23:59' | add_minutes(1)"), '2024-01-01 00:00')
  assert.equal(render('start_datetime | add_hours(-1)'), '2024-02-28T23:00:00')
  assert.equal(render("'2024-03-20 15:30:45' | truncate_month"), '2024-03-01 00:00:00')
})

test('fixed-offset additions and truncations use the local day and retain the zone', () => {
  assert.equal(render("'2024-01-01T22:00:00+02:00' | add_hours(1)"), '2024-01-01T23:00:00+02:00')
  assert.equal(render("'2024-01-01 01:23:45+05:30' | truncate_hour"), '2024-01-01 01:00:00+05:30')
  assert.equal(render("'2024-01-01T23:30-03:30' | add_minutes(60)"), '2024-01-02T00:30-03:30')
  assert.equal(
    render("'2024-07-14T01:02:03.987654+11:00' | truncate_year"),
    '2024-01-01T00:00:00.000000+11:00',
  )
  assert.equal(render("'2024-01-01 12:00:00+00:00' | truncate_day"), '2024-01-01 00:00:00Z')
})

test('milliseconds carry across boundaries while retaining the original precision', () => {
  assert.equal(render('end_timestamp | add_milliseconds(1)'), '2024-03-01T00:00:00.000999Z')
  assert.equal(render('start_timestamp | add_milliseconds(-1)'), '2024-02-28T23:59:59.999000Z')
  assert.equal(render("'2023-12-31 23:59:59.800' | add_milliseconds('300')"), '2024-01-01 00:00:00.100')
  assert.equal(
    render("'2024-01-01T00:00:00.200-07:00' | add_milliseconds(-300)"),
    '2023-12-31T23:59:59.900-07:00',
  )
  assert.equal(render("'2024-01-01T00:00:00Z' | add_milliseconds(123)"), '2024-01-01T00:00:00Z')
  assert.equal(render('end_timestamp | truncate_day'), '2024-02-29T00:00:00.000000Z')
})

test('date_format retains local wall time, six microsecond digits, literals and unknown directives', () => {
  assert.equal(
    render("start_timestamp | date_format('%Y-%m-%dT%H:%M:%S.%f%z')"),
    '2024-02-29T00:00:00.000000Z',
  )
  assert.equal(
    render("'2022-02-04T04:00:00.948740Z' | date_format('%f %Y-%m-01 %% %Q')"),
    '948740 2022-02-01 % %Q',
  )
  assert.equal(
    render("'2024-02-29T00:15:01.100+05:30' | date_format('%A %b %d %I:%M %p %j %f')"),
    'Thursday Feb 29 12:15 AM 060 100000',
  )
  assert.equal(
    render("'2024-06-30 23:59:59.900' | add_milliseconds(100) | date_format('%a %B %d %y')"),
    'Mon July 01 24',
  )
})

test('date arithmetic rejects invalid dates, fractional durations and extra arguments', () => {
  for (const expression of [
    "'2023-02-29' | add_years(1)",
    "'2024-03-10T12:00:00+30:00' | truncate_hour",
    'start_date | add_days(1.5)',
    "start_date | add_days('')",
    'start_date | add_days(1,2)',
  ])
    assert.throws(() => render(expression), /template error/)
})
