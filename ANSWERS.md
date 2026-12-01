# Lab 12 — Answers and results

Environment: the repository's dev container on Docker Desktop (Windows 11),
Apache Airflow 3.4.0, dbt Core 1.12.7 with dbt-duckdb 1.11.1, DuckDB 2.0.0.

## Part B — Running the pipeline by hand

### 1. pandas steps and their SQL equivalents in `stg_sales.sql`

| Practice 10 (pandas) | SQL line in `dbt/models/staging/stg_sales.sql` |
|---|---|
| `pd.to_datetime(errors="coerce")` | `try_cast(trim(order_date) as date)` — an unreadable date becomes `NULL` |
| `pd.to_numeric(...).fillna(0)` | `coalesce(try_cast(trim(quantity) as integer), 0)` |
| `drop_duplicates(order_id)` | `qualify row_number() over (partition by order_id order by _source_file desc) = 1` |
| Drop negative quantity | `where quantity >= 0` |

### 2. Where did 3 rows go? (244 → 241)

```sql
SELECT (SELECT count(*) FROM raw.sales)         AS raw,   -- 244
       (SELECT count(*) FROM staging.stg_sales) AS stg,   -- 242
       (SELECT count(*) FROM dw.fact_sales)     AS fact;  -- 241
```

| order_id | Problem in `raw.sales` | Removed by |
|---|---|---|
| 1011 | Appears twice (identical rows) | De-duplication in `stg_sales` |
| 1241 | `quantity = -1` | `where quantity >= 0` in `stg_sales` |
| 1242 | `order_date = 'not-a-date'` | `where order_date is not null` in `fact_sales` |

Order 1243 has an empty quantity. It is **kept**, with quantity 0.

### 3. The one warning

`not_null_stg_sales_order_date` (1 row: order 1242). In
`models/staging/schema.yml` it is configured with `severity: warn`. The bad date
is a known, handled problem: the row stays visible in staging and is excluded
from `fact_sales`, so it should be reported without stopping the pipeline. The
stricter `not_null` test on `fact_sales.date_key` is still an error.

### 4. How does dbt know the build order?

`fact_sales.sql` selects from `{{ ref('stg_sales') }}`. dbt reads every `ref()`
and `source()` call, builds a dependency graph (DAG) from them, and runs the
models in that order. No order is written by hand.

## Part C — Airflow

| Item | Where in `dags/retail_pipeline.py` |
|---|---|
| Schedule | `schedule="@daily"` (midnight, Asia/Jakarta), `catchup=False` |
| Retries | `default_args`: `retries=1`, `retry_delay` 20 s; `dbt_test` overrides with `retries=0` |
| Task order | the line using `>>` at the end of `retail_pipeline()` |

- All 5 original tasks succeeded. The `report` log showed monthly revenue by
  category for January to June 2024.
- `extract_load` XCom: `{'customers': 20, 'products': 10, 'sales': 244}`.

**Problem found and fixed.** Switching the DAG on starts a scheduled run, and
clicking Trigger starts a second one. Both wrote to the DuckDB file at once, and
the first attempt of `extract_load` failed with
`Could not set lock on file ... retail.duckdb`. The retry hid the failure.
Adding `max_active_runs=1` makes runs queue instead. Two runs triggered at the
same moment then both succeeded with every task on its first attempt.

## Part D — Automation in action

### Scenario 1: new data (`make new-day`)

All tasks succeeded with no code change. `raw.sales` went from 244 to 289 rows,
`fact_sales` from 241 to 286, and July 2024 appeared in the report.

**Cleanup after the scenarios.** `data/raw/sales_2024_07.csv` was removed
afterwards, so `data/raw/` is back to its three original files and the
repository does not include the July copy. The original stays in
`data/incoming/`. The pipeline was then run again: all 6 tasks succeeded, with
`fact_sales` at 241 rows (January to June). To repeat the scenario, run
`make new-day` and trigger the DAG.

### Scenario 2: bad data (`make break`)

- **`dbt_test` turned red.** Failing test:
  `relationships_fact_sales_customer_id__customer_id__ref_dim_customer_`
  (1 row: `customer_id = 999`). With the Part E tests,
  `assert_marts_reconcile_with_fact` fails too, because inner joins to
  `dim_customer` silently leave that revenue out of some marts.
- **`report` did not run** (`upstream_failed`), and neither does the new export
  task. This is good: nobody receives numbers that failed the quality checks.
- After `make fix` and a new run, every task succeeded.

### Discussion: was the bad row already in the warehouse?

**Yes.** After the failed run `dw.fact_sales` held 288 rows, one with
`customer_id = 999`. `dbt run` builds everything first; `dbt test` only checks
afterwards.

**How to stop it earlier** (tried on a temporary copy of the project):

| Setup | Orphan in `fact_sales`? |
|---|---|
| `dbt run`, then `dbt test` (current DAG) | Yes |
| `dbt build` with the existing tests | Yes — the failing test is *on* `fact_sales`, so the table is already built; only downstream models are skipped |
| `dbt build` + a `relationships` test on `stg_sales.customer_id` | Yes — the test uses two models, and `fact_sales` depends on only one of them |
| `dbt build` + that staging test + `-- depends_on: {{ ref('stg_customers') }}` in `fact_sales.sql` | **No** — `fact_sales` is skipped and keeps its previous 286 good rows |

So the fix is to test at the staging layer **and** make sure dbt places that test
upstream of the fact table. These changes are not applied here, so the DAG keeps
the task structure the lab describes. Note that staging objects are views, so
they still show the bad row; the protected layer is the fact table and
everything built from it.

## Part E — Exercises

| # | Deliverable | Notes |
|---|---|---|
| 1 | `mart_sales_region_month.sql` | One row per month and region: orders, units, revenue |
| 2 | `mart_top5_products_per_category.sql` | `ROW_NUMBER()` + `QUALIFY`, deterministic tie-breaks. Each category has only 3–4 products, so all are listed |
| 3 | `mart_revenue_growth.sql` | `LAG()`; growth is `NULL` if the previous calendar month has no data |
| 4 | `mart_top_customers.sql` | Top 10 by total spending using `RANK()`, ties included |
| 5 | New tests | `accepted_values` on `dim_product.category`, plus key tests on the new marts, a grain test and a revenue reconciliation test (18 → 35 tests) |
| 6 | New task `export_monthly_revenue` | Runs after `report`; writes `data/export/monthly_revenue.csv` atomically and returns path and row count as XCom |

### Results (January–June 2024, the repository's data)

| Month | Revenue | Growth on previous month |
|---|---:|---:|
| 2024-01 | 78,750,000 | — |
| 2024-02 | 181,150,000 | +130.03% |
| 2024-03 | 131,650,000 | −27.33% |
| 2024-04 | 83,950,000 | −36.23% |
| 2024-05 | 109,550,000 | +30.49% |
| 2024-06 | 130,550,000 | +19.17% |

- Total revenue: 715,600,000 from 241 order lines.
- Best product per category: **Phone** (Electronics, 346,500,000), **Chair**
  (Furniture, 79,800,000), **Keyboard** (Accessories, 18,000,000).
- Top customer: **Budi Santoso** (Kalimantan), 63,750,000.

With the July file from Scenario 1 loaded, July revenue is 81,300,000
(−37.73% on June).

### Verification

- `make transform test`: 12 models built; 34 tests passed, 1 expected warning.
- The full 6-task DAG succeeded through Airflow, and `make run-dag` exited 0.
- The four new marts and the fact row count matched a separate recalculation in
  plain Python from the raw CSV files.
- A misspelled category made the `accepted_values` test fail, as intended.
- Removing May's sales made June's growth `NULL`, as intended.
- The exported CSV matched `dw.mart_monthly_revenue` in row count and total
  revenue (checked with July loaded, 62 rows). The current January–June export
  has 53 rows.

## One change to the project setup

`.gitattributes` was added so that shell scripts and the `Makefile` keep Linux
line endings on a Windows checkout; with Windows line endings the dev container
setup cannot run them.
