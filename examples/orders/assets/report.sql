/* @bruin
name: analytics.report
tags: [reporting]
materialization:
  type: view
depends:
  - analytics.revenue
@bruin */

SELECT city, revenue_cents, DENSE_RANK() OVER (ORDER BY revenue_cents DESC) AS position
FROM analytics.revenue
