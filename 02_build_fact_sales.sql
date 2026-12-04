-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 02 · Build the sales fact table
-- MAGIC
-- MAGIC `fct_sales` has **one row per order line**. It joins TPC-H `lineitem` and `orders`, calculates revenue measures and delivery flags, and uses liquid clustering on `order_date` so date-filtered queries skip files.
-- MAGIC
-- MAGIC To keep runs fast on Free Edition's serverless compute, it loads orders from 1997 onwards. Widen the `WHERE` clause to load more history.

-- COMMAND ----------

USE CATALOG workspace;
USE SCHEMA retail_dw;

-- COMMAND ----------

CREATE OR REPLACE TABLE fct_sales
COMMENT 'Sales fact: one row per order line'
CLUSTER BY (order_date)
AS
SELECT
  l.l_orderkey                                                      AS order_id,
  l.l_linenumber                                                    AS line_number,
  o.o_custkey                                                       AS customer_id,
  l.l_partkey                                                       AS part_id,
  l.l_suppkey                                                       AS supplier_id,
  o.o_orderdate                                                     AS order_date,
  CAST(date_format(o.o_orderdate, 'yyyyMMdd') AS INT)               AS order_date_key,
  o.o_orderpriority                                                 AS order_priority,
  o.o_orderstatus                                                   AS order_status,
  l.l_shipmode                                                      AS ship_mode,
  l.l_shipdate                                                      AS ship_date,
  l.l_commitdate                                                    AS commit_date,
  l.l_receiptdate                                                   AS receipt_date,
  CAST(l.l_quantity AS INT)                                         AS quantity,
  CAST(l.l_extendedprice AS DECIMAL(14, 2))                         AS gross_amount,
  CAST(l.l_discount AS DECIMAL(4, 2))                               AS discount_pct,
  CAST(l.l_extendedprice * (1 - l.l_discount) AS DECIMAL(14, 2))    AS net_revenue,
  CAST(l.l_extendedprice * (1 - l.l_discount) * (1 + l.l_tax) AS DECIMAL(14, 2)) AS revenue_incl_tax,
  DATEDIFF(l.l_receiptdate, l.l_commitdate)                         AS days_late,
  l.l_receiptdate > l.l_commitdate                                  AS is_late,
  l.l_returnflag = 'R'                                              AS is_returned
FROM samples.tpch.lineitem l
JOIN samples.tpch.orders o ON l.l_orderkey = o.o_orderkey
WHERE o.o_orderdate >= DATE'1997-01-01';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Table-level guarantees with Delta constraints

-- COMMAND ----------

ALTER TABLE fct_sales ADD CONSTRAINT non_negative_revenue CHECK (net_revenue >= 0);
ALTER TABLE fct_sales ADD CONSTRAINT positive_quantity CHECK (quantity > 0);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Referential-integrity checks
-- MAGIC Every fact row should find its dimension rows. All three counts should be 0.

-- COMMAND ----------

SELECT
  (SELECT COUNT(*) FROM fct_sales f LEFT ANTI JOIN dim_customer c ON f.customer_id = c.customer_id) AS orphan_customers,
  (SELECT COUNT(*) FROM fct_sales f LEFT ANTI JOIN dim_part p     ON f.part_id = p.part_id)         AS orphan_parts,
  (SELECT COUNT(*) FROM fct_sales f LEFT ANTI JOIN dim_supplier s ON f.supplier_id = s.supplier_id) AS orphan_suppliers;

-- COMMAND ----------

SELECT COUNT(*) AS order_lines, COUNT(DISTINCT order_id) AS orders,
       MIN(order_date) AS first_order, MAX(order_date) AS last_order,
       ROUND(SUM(net_revenue), 2) AS net_revenue
FROM fct_sales;
