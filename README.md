# Retail Sales Data Warehouse: Star Schema, SCD Type 2 and Delta Lake on Databricks

A dimensional data warehouse built on **Databricks Free Edition** from the TPC-H sample data. Normalised source tables become a star schema; a Delta `MERGE` keeps full customer history (SCD Type 2); SQL window functions power the analytics; and a notebook walks through Delta Lake's time travel, restore, Change Data Feed and maintenance features.

**Stack:** Spark SQL · PySpark · Delta Lake · Unity Catalog · matplotlib / AI/BI dashboards

## Architecture

```mermaid
flowchart LR
    subgraph Source [samples.tpch]
      L[lineitem] --- O[orders]
      C[customer] --- N[nation] --- R[region]
      S[supplier]
      P[part]
    end
    O & L --> F[(fct_sales)]
    C & N & R --> DC[(dim_customer SCD2)]
    S --> DS[(dim_supplier)]
    P --> DP[(dim_part)]
    DD[(dim_date)]
    U[Simulated CRM changes] -->|MERGE| DC
    F & DC & DS & DP & DD --> G[(gold_* analytics tables)]
    G --> V[Charts and dashboard]
```

## What this project demonstrates

| Skill | Where |
| --- | --- |
| Dimensional modelling | `01`, `02`: star schema with a fact at order-line grain, four dimensions, generated date dimension, surrogate keys |
| SCD Type 2 | `03`: one Delta `MERGE` expires changed rows and inserts new versions; validated so each customer has exactly one current row |
| SQL | `04`: CTEs and window functions: `LAG` (month-over-month and year-over-year growth), `DENSE_RANK` (top customers per region), `NTILE` (Pareto tiers), moving averages, running totals, point-in-time joins |
| Delta Lake | `05`: `DESCRIBE HISTORY`, time travel, `RESTORE` after a bad delete, Change Data Feed, schema evolution, liquid clustering, `OPTIMIZE`, `VACUUM`, `CHECK` constraints |
| Data quality | Referential-integrity checks (orphan keys) and key-uniqueness checks |
| Data visualization | `06_visualize` (matplotlib) and `dashboard/dashboard_queries.sql` (AI/BI dashboard) |

## Tables produced (schema `workspace.retail_dw`)

| Table | Grain / purpose |
| --- | --- |
| `dim_date` | One row per day, 1992 to 1998 |
| `dim_customer` | One row per customer version (`valid_from`, `valid_to`, `is_current`), Change Data Feed enabled |
| `dim_supplier`, `dim_part` | One row per supplier / part |
| `fct_sales` | One row per order line, liquid-clustered on `order_date` |
| `gold_monthly_revenue` | Revenue, orders, MoM and YoY growth, 3-month average, year-to-date |
| `gold_top_customers_by_region` | Top 10 customers per region |
| `gold_shipping_performance` | Late %, days late, return % by ship mode |
| `gold_customer_value_tiers` | Revenue share by customer quintile |
| `gold_region_segment_revenue` | Revenue by region and market segment |

## How to run

1. Sign up for [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition).
2. Import this folder: **Workspace → Create → Git folder** (from your GitHub), or **Workspace → Import**.
3. Run in order: `01_build_dimensions` → `02_build_fact_sales` → `03_scd2_customer_updates` (run it 2 or 3 times to build history) → `04_sales_analytics` → `05_delta_lake_features` → `06_visualize`.
4. Optional, to orchestrate: create a Job with tasks `01 → 02 → 03 → 04` and schedule it.
5. Optional, for a dashboard: build an AI/BI dashboard from `dashboard/dashboard_queries.sql`.

`fct_sales` loads orders from 1997 onwards to keep runs quick on serverless compute; widen the `WHERE` clause in `02` for more history. Re-running `01` rebuilds `dim_customer` and clears its SCD history.

## Screenshots

_Add screenshots of the charts, the SCD2 history output and the dashboard to `docs/` and link them here._
