{{ config(materialized='table', metricflow=true) }}
-- Q23: a saved query, as a MetricFlow SQL model (v1's revenue_by_region_month).
SELECT DATE_TRUNC('month', order_date) AS month, customer.region_name AS region,
       AGG(revenue) AS revenue, AGG(order_count) AS order_count
FROM orders
GROUP BY ALL
