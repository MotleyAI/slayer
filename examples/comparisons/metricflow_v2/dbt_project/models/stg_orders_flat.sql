{{ config(materialized='view') }}
select * from {{ source('raw', 'orders_flat') }}
