{{ config(materialized='table', metricflow=true) }}
-- Q15: a MetricFlow SQL query saved as a dbt model (the sidecar compiles it at dbt run).
SELECT DATE_TRUNC('month', order_date) AS month, AGG(revenue) AS revenue FROM orders GROUP BY ALL
