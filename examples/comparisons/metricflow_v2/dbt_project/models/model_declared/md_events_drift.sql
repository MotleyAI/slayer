-- C29: the warehouse table lacks the `value` column its YAML declares.
select id, amount, event_ts from {{ ref('stg_events') }}
