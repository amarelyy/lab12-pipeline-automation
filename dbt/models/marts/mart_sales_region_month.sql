-- Sales per region per month. Grain: one row per (ym, region).
select
    d.ym,
    c.region,
    count(*)            as order_count,
    sum(f.quantity)     as units_sold,
    sum(f.total_amount) as revenue
from {{ ref('fact_sales') }}   f
join {{ ref('dim_customer') }} c on f.customer_id = c.customer_id
join {{ ref('dim_date') }}     d on f.date_key    = d.date_key
group by d.ym, c.region
order by d.ym, revenue desc, c.region
