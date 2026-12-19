-- C21: a balance snapshot per customer account and order day (running sum of its orders).
select customer_id as account_id, order_date as balance_date,
       sum(amount) over (partition by customer_id order by order_date) as balance
from {{ ref('stg_orders') }}
where customer_id is not null
