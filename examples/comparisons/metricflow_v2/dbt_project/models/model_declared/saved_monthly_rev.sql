{{ config(materialized='table', metricflow=true) }}
-- Q23: a saved query, as a MetricFlow SQL model (SLayer's monthly_rev).
SELECT DATE_TRUNC('month', order_date) AS order_date, status, AGG(revenue) AS rev
FROM orders
GROUP BY ALL
