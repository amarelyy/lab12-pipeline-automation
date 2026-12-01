-- The 10 customers with the highest total spending. Grain: one row per customer.
-- rank() keeps ties together, so customers tied for 10th place are all included.
with spending as (
    select
        c.customer_id,
        c.customer_name,
        c.region,
        count(*)            as order_count,
        sum(f.quantity)     as units_bought,
        sum(f.total_amount) as total_spending
    from {{ ref('fact_sales') }}   f
    join {{ ref('dim_customer') }} c on f.customer_id = c.customer_id
    group by c.customer_id, c.customer_name, c.region
)

select
    rank() over (order by total_spending desc) as spending_rank,
    customer_id,
    customer_name,
    region,
    order_count,
    units_bought,
    total_spending
from spending
qualify spending_rank <= 10
order by spending_rank, customer_id
