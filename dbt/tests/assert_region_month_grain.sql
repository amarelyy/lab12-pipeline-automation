-- mart_sales_region_month must have exactly one row per (ym, region).
select ym, region, count(*) as row_count
from {{ ref('mart_sales_region_month') }}
group by ym, region
having count(*) > 1
