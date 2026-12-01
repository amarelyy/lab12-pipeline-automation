-- Month-over-month revenue growth. Grain: one row per month that has sales.
with monthly as (
    select
        cast(date_trunc('month', date_key) as date) as month_start,
        sum(total_amount)                           as revenue
    from {{ ref('fact_sales') }}
    group by 1
),

with_previous as (
    select
        month_start,
        revenue,
        lag(month_start) over (order by month_start) as previous_row_month,
        lag(revenue)     over (order by month_start) as previous_row_revenue
    from monthly
),

adjacent_only as (
    -- LAG() looks at the previous ROW. If a month has no data, that row is not
    -- the previous MONTH, so we report no growth instead of a misleading number.
    select
        month_start,
        revenue,
        case
            when previous_row_month = month_start - interval 1 month
            then previous_row_revenue
        end as previous_month_revenue
    from with_previous
)

select
    strftime(month_start, '%Y-%m')   as ym,
    revenue,
    previous_month_revenue,
    revenue - previous_month_revenue as revenue_change,
    round(
        100.0 * (revenue - previous_month_revenue) / nullif(previous_month_revenue, 0),
        2
    )                                as growth_pct
from adjacent_only
order by ym
