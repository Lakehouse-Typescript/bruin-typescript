/* @bruin
name: analytics.revenue
description: Paid orders meeting the minimum order value, grouped by city.
tags: [finance]
materialization:
  type: table
columns:
  - name: city
    checks:
      - name: unique
  - name: revenue_cents
    checks:
      - name: positive
custom_checks:
  - name: revenue reconciles to the source
    query: |
      SELECT COALESCE(SUM(revenue_cents), 0) -
        (SELECT COALESCE(SUM(cents), 0) FROM raw.orders WHERE {{ paid(var.minimum_cents) }})
      FROM {{ this }}
unit_tests:
  - name: refunds_and_small_orders
    engine: duckdb
    inputs:
      - asset: raw.orders
        rows:
          - {city: Oslo, status: paid, cents: 120}
          - {city: Oslo, status: paid, cents: 180}
          - {city: Oslo, status: paid, cents: 99}
          - {city: Paris, status: refunded, cents: 800}
    expected:
      rows:
        - {city: Oslo, revenue_cents: 300}
@bruin */

SELECT city, SUM(cents) AS revenue_cents
FROM raw.orders
WHERE {{ paid(var.minimum_cents) }}
GROUP BY city
