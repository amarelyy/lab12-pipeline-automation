-- No money may appear or disappear between the fact table and the marts
-- (for example when an inner join silently drops a row with an unknown key).
with expected as (
    select sum(total_amount) as revenue from {{ ref('fact_sales') }}
),

actual as (
    select 'mart_monthly_revenue' as mart, sum(revenue) as revenue
    from {{ ref('mart_monthly_revenue') }}
    union all
    select 'mart_sales_region_month', sum(revenue)
    from {{ ref('mart_sales_region_month') }}
    union all
    select 'mart_revenue_growth', sum(revenue)
    from {{ ref('mart_revenue_growth') }}
)

select actual.mart, actual.revenue as mart_revenue, expected.revenue as fact_revenue
from actual
cross join expected
where actual.revenue is distinct from expected.revenue
