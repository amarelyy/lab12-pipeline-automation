-- The 5 best-selling products (by revenue) in each category.
-- Grain: one row per product. A category with fewer than 5 products shows all of them.
with product_sales as (
    select
        p.category,
        p.product_id,
        p.product_name,
        sum(f.quantity)     as units_sold,
        sum(f.total_amount) as revenue
    from {{ ref('fact_sales') }}  f
    join {{ ref('dim_product') }} p on f.product_id = p.product_id
    group by p.category, p.product_id, p.product_name
)

select
    category,
    -- ties are broken by units, then product_id, so every run gives the same ranking
    row_number() over (
        partition by category
        order by revenue desc, units_sold desc, product_id
    ) as revenue_rank,
    product_id,
    product_name,
    units_sold,
    revenue
from product_sales
qualify revenue_rank <= 5
order by category, revenue_rank
