# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Delta Lake features, hands-on
# MAGIC
# MAGIC A guided tour of what Delta adds on top of plain Parquet, using this project's tables:
# MAGIC
# MAGIC 1. Table history and time travel
# MAGIC 2. Recovering from a bad `DELETE` with `RESTORE`
# MAGIC 3. Reading the Change Data Feed produced by the SCD2 `MERGE`
# MAGIC 4. Schema evolution
# MAGIC 5. Layout and maintenance: liquid clustering, `OPTIMIZE`, `DESCRIBE DETAIL`, `VACUUM`

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F

FACT = t("fct_sales")
DIM = t("dim_customer")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. History and time travel

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {DIM}").select("version", "timestamp", "operation", "operationMetrics"))

first_version = spark.sql(f"DESCRIBE HISTORY {DIM}").agg(F.min("version")).first()[0]
then = spark.read.option("versionAsOf", first_version).table(DIM).count()
now = spark.table(DIM).count()
print(f"dim_customer rows at version {first_version}: {then} | now: {now}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Oops: an accidental DELETE, then RESTORE

# COMMAND ----------

version_before = spark.sql(f"DESCRIBE HISTORY {FACT} LIMIT 1").first()["version"]
rows_before = spark.table(FACT).count()

spark.sql(f"DELETE FROM {FACT} WHERE ship_mode = 'AIR'")
rows_after_delete = spark.table(FACT).count()

spark.sql(f"RESTORE TABLE {FACT} TO VERSION AS OF {version_before}")
rows_restored = spark.table(FACT).count()

print(f"Before: {rows_before} | after bad delete: {rows_after_delete} | after RESTORE: {rows_restored}")
assert rows_restored == rows_before, "RESTORE did not bring the table back"

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Change Data Feed from the SCD2 MERGE
# MAGIC `dim_customer` was created with `delta.enableChangeDataFeed = true`, so every MERGE records row-level changes. Run `03_scd2_customer_updates` first.

# COMMAND ----------

merges = (spark.sql(f"DESCRIBE HISTORY {DIM}")
          .filter("operation = 'MERGE'").agg(F.max("version")).first()[0])
if merges is None:
    print("No MERGE yet: run 03_scd2_customer_updates first.")
else:
    changes = (spark.read.option("readChangeFeed", "true")
               .option("startingVersion", merges).option("endingVersion", merges)
               .table(DIM))
    display(changes.groupBy("_change_type").count())
    # update_preimage = the old current row, update_postimage = same row expired, insert = new versions
    display(changes.select("customer_id", "market_segment", "is_current", "valid_to", "_change_type",
                           "_commit_version").orderBy("customer_id", "_change_type").limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Schema evolution
# MAGIC Add a new column without rewriting the table, then fill it with an `UPDATE`.

# COMMAND ----------

existing = [c.name for c in spark.table(t("dim_part")).schema]
if "price_band" not in existing:
    spark.sql(f"ALTER TABLE {t('dim_part')} ADD COLUMNS (price_band STRING COMMENT 'Low / Mid / High retail price')")
spark.sql(f"""
UPDATE {t('dim_part')}
SET price_band = CASE WHEN retail_price < 1200 THEN 'Low'
                      WHEN retail_price < 1600 THEN 'Mid'
                      ELSE 'High' END
""")
display(spark.table(t("dim_part")).groupBy("price_band").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5. Layout and maintenance

# COMMAND ----------

spark.sql(f"ALTER TABLE {FACT} CLUSTER BY (order_date, ship_mode)")   # change clustering keys without rewriting
spark.sql(f"OPTIMIZE {FACT}")
display(spark.sql(f"DESCRIBE DETAIL {FACT}"))   # numFiles, sizeInBytes, clusteringColumns

# Removes data files no longer referenced by the table and older than the retention period (7 days by default).
# Note: after VACUUM you can no longer time-travel to versions that needed those files.
spark.sql(f"VACUUM {FACT}")
