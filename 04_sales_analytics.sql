-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04 · Sales analytics (gold tables)
-- MAGIC
-- MAGIC SQL analysis on the star schema, saved as gold tables for the dashboard. Shows window functions (`LAG`, `DENSE_RANK`, `NTILE`, moving averages, running totals), CTEs and a point-in-time SCD2 join.

-- COMMAND ----------

USE CATALOG workspace;
USE SCHEMA retail_dw;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Monthly revenue with month-over-month and year-over-year growth

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_monthly_revenue AS
WITH monthly AS (
  SELECT
    date_trunc('MONTH', order_date)  AS month,
    COUNT(DISTINCT order_id)         AS orders,
    SUM(net_revenue)                 AS net_revenue
  FROM fct_sales
  GROUP BY 1
)
SELECT
  CAST(month AS DATE)                                                    AS month,
  orders,
  ROUND(net_revenue, 2)                                                  AS net_revenue,
  ROUND(net_revenue / orders, 2)                                         AS avg_order_value,
  ROUND((net_revenue / LAG(net_revenue) OVER (ORDER BY month) - 1) * 100, 2)      AS mom_growth_pct,
  ROUND((net_revenue / LAG(net_revenue, 12) OVER (ORDER BY month) - 1) * 100, 2)  AS yoy_growth_pct,
  ROUND(AVG(net_revenue) OVER (ORDER BY month ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 2) AS revenue_3m_avg,
  ROUND(SUM(net_revenue) OVER (PARTITION BY year(month) ORDER BY month), 2)       AS revenue_ytd
FROM monthly;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Top 10 customers in each region

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_top_customers_by_region AS
WITH customer_revenue AS (
  SELECT c.region, c.customer_id, c.customer_name, c.market_segment,
         COUNT(DISTINCT f.order_id)  AS orders,
         SUM(f.net_revenue)          AS net_revenue
  FROM fct_sales f
  JOIN dim_customer c ON f.customer_id = c.customer_id AND c.is_current
  GROUP BY c.region, c.customer_id, c.customer_name, c.market_segment
), ranked AS (
  SELECT *, DENSE_RANK() OVER (PARTITION BY region ORDER BY net_revenue DESC) AS rank_in_region
  FROM customer_revenue
)
SELECT region, rank_in_region, customer_id, customer_name, market_segment, orders,
       ROUND(net_revenue, 2) AS net_revenue
FROM ranked
WHERE rank_in_region <= 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Shipping performance by ship mode

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_shipping_performance AS
SELECT
  ship_mode,
  COUNT(*)                                                      AS order_lines,
  ROUND(AVG(CASE WHEN is_late THEN 1.0 ELSE 0.0 END) * 100, 2)  AS late_pct,
  ROUND(AVG(CASE WHEN is_late THEN days_late END), 1)           AS avg_days_late_when_late,
  ROUND(AVG(CASE WHEN is_returned THEN 1.0 ELSE 0.0 END) * 100, 2) AS return_pct,
  ROUND(AVG(DATEDIFF(ship_date, order_date)), 1)                AS avg_days_to_ship
FROM fct_sales
GROUP BY ship_mode;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Customer value tiers (Pareto check)
-- MAGIC What share of revenue comes from the top 20% of customers?

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_customer_value_tiers AS
WITH customer_revenue AS (
  SELECT customer_id, SUM(net_revenue) AS net_revenue
  FROM fct_sales
  GROUP BY customer_id
), tiered AS (
  SELECT *, NTILE(5) OVER (ORDER BY net_revenue DESC) AS value_quintile
  FROM customer_revenue
)
SELECT
  value_quintile,
  CASE value_quintile WHEN 1 THEN 'Top 20%' WHEN 5 THEN 'Bottom 20%' ELSE CONCAT('Quintile ', value_quintile) END AS tier,
  COUNT(*)                                                         AS customers,
  ROUND(SUM(net_revenue), 2)                                       AS net_revenue,
  ROUND(SUM(net_revenue) / SUM(SUM(net_revenue)) OVER () * 100, 2) AS pct_of_revenue
FROM tiered
GROUP BY value_quintile;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Revenue by region and market segment

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_region_segment_revenue AS
SELECT c.region, c.market_segment, ROUND(SUM(f.net_revenue), 2) AS net_revenue
FROM fct_sales f
JOIN dim_customer c ON f.customer_id = c.customer_id AND c.is_current
GROUP BY c.region, c.market_segment;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Point-in-time join on the SCD2 dimension
-- MAGIC Joining on the validity window attributes each sale to the segment the customer was in **when they ordered**, not the segment they're in today. After running `03` a few times, the two columns differ for customers who changed segment.

-- COMMAND ----------

WITH at_order_time AS (
  SELECT c.market_segment, SUM(f.net_revenue) AS revenue
  FROM fct_sales f
  JOIN dim_customer c
    ON  f.customer_id = c.customer_id
    AND CAST(f.order_date AS TIMESTAMP) >= c.valid_from
    AND (c.valid_to IS NULL OR CAST(f.order_date AS TIMESTAMP) < c.valid_to)
  GROUP BY c.market_segment
), current_view AS (
  SELECT c.market_segment, SUM(f.net_revenue) AS revenue
  FROM fct_sales f
  JOIN dim_customer c ON f.customer_id = c.customer_id AND c.is_current
  GROUP BY c.market_segment
)
SELECT a.market_segment,
       ROUND(a.revenue, 2) AS revenue_by_segment_at_order_time,
       ROUND(b.revenue, 2) AS revenue_by_current_segment
FROM at_order_time a
JOIN current_view b ON a.market_segment = b.market_segment
ORDER BY a.market_segment;
