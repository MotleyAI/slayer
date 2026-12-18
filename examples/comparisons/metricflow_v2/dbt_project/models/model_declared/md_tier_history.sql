-- C22: SCD2 tier history: every customer 'bronze' until 2025-01-01, its current tier from then on.
select id as customer_id, 'bronze' as tier, date '2023-01-01' as valid_from, date '2025-01-01' as valid_to
from {{ ref('stg_customers') }}
union all
select id, tier, date '2025-01-01', cast(null as date) from {{ ref('stg_customers') }}
