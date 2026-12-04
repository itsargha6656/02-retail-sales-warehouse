-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 01 · Build the dimension tables
-- MAGIC
-- MAGIC Turns the normalised TPC-H source tables (`samples.tpch`, built into every workspace) into a **star schema**:
-- MAGIC
-- MAGIC | Dimension | Grain | Notes |
-- MAGIC | --- | --- | --- |
-- MAGIC | `dim_date` | one row per day, 1992 to 1998 | Generated with `sequence()` + `explode()` |
-- MAGIC | `dim_customer` | one row per customer **version** | SCD Type 2 columns: `valid_from`, `valid_to`, `is_current` |
-- MAGIC | `dim_supplier` | one row per supplier | Nation and region denormalised in |
-- MAGIC | `dim_part` | one row per part | Brand, type, size, container |
-- MAGIC
-- MAGIC If you changed the catalog or schema in `00_config`, change the `USE` lines below too.

-- COMMAND ----------

USE CATALOG workspace;
CREATE SCHEMA IF NOT EXISTS retail_dw COMMENT 'Retail sales data warehouse portfolio project (TPC-H)';
USE SCHEMA retail_dw;

-- COMMAND ----------

CREATE OR REPLACE TABLE dim_date
COMMENT 'Calendar dimension'
AS
SELECT
  CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key,
  d                                       AS full_date,
  year(d)                                 AS year,
  quarter(d)                              AS quarter,
  month(d)                                AS month,
  date_format(d, 'MMMM')                  AS month_name,
  weekofyear(d)                           AS week_of_year,
  date_format(d, 'EEEE')                  AS day_name,
  dayofweek(d) IN (1, 7)                  AS is_weekend
FROM (SELECT explode(sequence(DATE'1992-01-01', DATE'1998-12-31', INTERVAL 1 DAY)) AS d);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Customer dimension, ready for SCD Type 2
-- MAGIC Every customer starts with one current version. `03_scd2_customer_updates` adds new versions when attributes change.
-- MAGIC Change Data Feed is switched on so those changes can be read back as a feed.

-- COMMAND ----------

CREATE OR REPLACE TABLE dim_customer
COMMENT 'Customer dimension, SCD Type 2'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
AS
SELECT
  xxhash64(c.c_custkey, TIMESTAMP'1992-01-01 00:00:00') AS customer_sk,
  c.c_custkey                                           AS customer_id,
  c.c_name                                              AS customer_name,
  c.c_address                                           AS address,
  c.c_phone                                             AS phone,
  c.c_mktsegment                                        AS market_segment,
  CAST(c.c_acctbal AS DECIMAL(12, 2))                   AS account_balance,
  n.n_name                                              AS nation,
  r.r_name                                              AS region,
  TIMESTAMP'1992-01-01 00:00:00'                        AS valid_from,
  CAST(NULL AS TIMESTAMP)                               AS valid_to,
  TRUE                                                  AS is_current
FROM samples.tpch.customer c
JOIN samples.tpch.nation n ON c.c_nationkey = n.n_nationkey
JOIN samples.tpch.region r ON n.n_regionkey = r.r_regionkey;

-- COMMAND ----------

CREATE OR REPLACE TABLE dim_supplier
COMMENT 'Supplier dimension'
AS
SELECT
  s.s_suppkey                          AS supplier_id,
  s.s_name                             AS supplier_name,
  n.n_name                             AS nation,
  r.r_name                             AS region,
  CAST(s.s_acctbal AS DECIMAL(12, 2))  AS account_balance
FROM samples.tpch.supplier s
JOIN samples.tpch.nation n ON s.s_nationkey = n.n_nationkey
JOIN samples.tpch.region r ON n.n_regionkey = r.r_regionkey;

-- COMMAND ----------

CREATE OR REPLACE TABLE dim_part
COMMENT 'Part (product) dimension'
AS
SELECT
  p_partkey                               AS part_id,
  p_name                                  AS part_name,
  p_mfgr                                  AS manufacturer,
  p_brand                                 AS brand,
  p_type                                  AS part_type,
  split(p_type, ' ')[2]                   AS material,
  p_size                                  AS size,
  p_container                             AS container,
  CAST(p_retailprice AS DECIMAL(12, 2))   AS retail_price
FROM samples.tpch.part;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Sanity checks: keys must be unique

-- COMMAND ----------

SELECT 'dim_customer' AS dim, COUNT(*) AS rows, COUNT(DISTINCT customer_id) AS distinct_keys FROM dim_customer
UNION ALL SELECT 'dim_supplier', COUNT(*), COUNT(DISTINCT supplier_id) FROM dim_supplier
UNION ALL SELECT 'dim_part', COUNT(*), COUNT(DISTINCT part_id) FROM dim_part
UNION ALL SELECT 'dim_date', COUNT(*), COUNT(DISTINCT date_key) FROM dim_date;
