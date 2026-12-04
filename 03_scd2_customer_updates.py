# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · SCD Type 2 customer updates with Delta MERGE
# MAGIC
# MAGIC Simulates a daily CRM export where some customers change address, market segment or account balance, and a few brand-new customers appear. A single Delta `MERGE`:
# MAGIC
# MAGIC 1. **expires** the current version of each changed customer (`is_current = false`, `valid_to = now`), and
# MAGIC 2. **inserts** a new current version for changed and new customers.
# MAGIC
# MAGIC Unchanged customers are untouched. Run it several times to build up history.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from datetime import datetime

from delta.tables import DeltaTable
from pyspark.sql import functions as F

dbutils.widgets.text("change_fraction", "0.01", "Share of customers that change")
CHANGE_FRACTION = float(dbutils.widgets.get("change_fraction"))

run_ts = datetime.now().replace(microsecond=0)
seed = int(run_ts.timestamp()) % 100000
SEGMENTS = ["AUTOMOBILE", "BUILDING", "FURNITURE", "HOUSEHOLD", "MACHINERY"]
TRACKED = ["address", "market_segment", "account_balance"]   # changes to these create a new version

dim = spark.table(t("dim_customer"))
current = dim.filter("is_current")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Build the incoming change batch

# COMMAND ----------

segment_array = F.array(*[F.lit(s) for s in SEGMENTS])
pick = F.pmod(F.xxhash64("customer_id", F.lit(seed)), F.lit(3))   # 0, 1 or 2: which attribute changes

changed_customers = (
    current.sample(fraction=CHANGE_FRACTION, seed=seed)
    .withColumn("_pick", pick)
    .withColumn("address", F.when(F.col("_pick") == 0, F.concat(F.lit("Suite "), (F.rand(seed) * 900 + 100).cast("int").cast("string"), F.lit(", "), F.col("address"))).otherwise(F.col("address")))
    .withColumn("market_segment", F.when(F.col("_pick") == 1, F.element_at(segment_array, (F.pmod(F.xxhash64("customer_id"), F.lit(len(SEGMENTS))) + 1).cast("int"))).otherwise(F.col("market_segment")))
    .withColumn("account_balance", F.when(F.col("_pick") == 2, (F.col("account_balance") * (F.rand(seed) + 0.5)).cast("decimal(12,2)")).otherwise(F.col("account_balance")))
    .select("customer_id", "customer_name", "address", "phone", "market_segment", "account_balance", "nation", "region")
)

max_id = current.agg(F.max("customer_id")).first()[0]
new_customers = spark.createDataFrame(
    [(max_id + i, f"Customer#NEW{i:05d}", f"{i} New Street", "00-000-000-0000", SEGMENTS[i % 5], 1000.0 * i, "INDIA", "ASIA")
     for i in range(1, 6)],
    "customer_id long, customer_name string, address string, phone string, market_segment string, "
    "account_balance double, nation string, region string",
).withColumn("account_balance", F.col("account_balance").cast("decimal(12,2)"))

incoming = (changed_customers.unionByName(new_customers)
            .withColumn("customer_id", F.col("customer_id").cast(dim.schema["customer_id"].dataType))
            .withColumn("effective_from", F.lit(run_ts).cast("timestamp")))
print(f"Incoming records: {incoming.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Stage rows for the MERGE
# MAGIC The classic SCD2 trick: changed customers appear **twice**. Once with `merge_key = customer_id` (matches and expires the old version) and once with `merge_key = NULL` (never matches, so it is inserted as the new version).

# COMMAND ----------

is_different = " OR ".join(f"NOT (c.{col} <=> i.{col})" for col in TRACKED)
truly_changed = (incoming.alias("i")
                 .join(current.alias("c"), F.col("i.customer_id") == F.col("c.customer_id"))
                 .where(is_different)
                 .select("i.*"))

example_ids = [r.customer_id for r in truly_changed.limit(3).collect()]

staged = (truly_changed.withColumn("merge_key", F.lit(None).cast(dim.schema["customer_id"].dataType))
          .unionByName(incoming.withColumn("merge_key", F.col("customer_id"))))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. MERGE

# COMMAND ----------

change_condition = " OR ".join(f"NOT (t.{col} <=> s.{col})" for col in TRACKED)

(DeltaTable.forName(spark, t("dim_customer")).alias("t")
    .merge(staged.alias("s"), "t.customer_id = s.merge_key AND t.is_current = true")
    .whenMatchedUpdate(condition=change_condition,
                       set={"is_current": "false", "valid_to": "s.effective_from"})
    .whenNotMatchedInsert(values={
        "customer_sk": "xxhash64(s.customer_id, s.effective_from)",
        "customer_id": "s.customer_id",
        "customer_name": "s.customer_name",
        "address": "s.address",
        "phone": "s.phone",
        "market_segment": "s.market_segment",
        "account_balance": "s.account_balance",
        "nation": "s.nation",
        "region": "s.region",
        "valid_from": "s.effective_from",
        "valid_to": "null",
        "is_current": "true",
    })
    .execute())

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Validate and inspect

# COMMAND ----------

dim = spark.table(t("dim_customer"))
multi_current = dim.filter("is_current").groupBy("customer_id").count().filter("count > 1").count()
assert multi_current == 0, f"{multi_current} customers have more than one current row"

summary = dim.agg(
    F.count("*").alias("total_versions"),
    F.sum(F.col("is_current").cast("int")).alias("current_rows"),
    F.sum((~F.col("is_current")).cast("int")).alias("expired_rows"),
).first()
print(f"Versions: {summary.total_versions} | current: {summary.current_rows} | expired: {summary.expired_rows}")

print("History for a few customers that just changed:")
display(dim.filter(F.col("customer_id").isin(example_ids))
           .orderBy("customer_id", "valid_from")
           .select("customer_id", "address", "market_segment", "account_balance", "valid_from", "valid_to", "is_current"))
