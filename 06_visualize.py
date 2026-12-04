# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Visualize the sales warehouse
# MAGIC
# MAGIC Charts built from the gold tables. For an interactive version, build an AI/BI dashboard from `dashboard/dashboard_queries.sql`.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import matplotlib.pyplot as plt
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType


def to_pandas(df):
    """toPandas() with DECIMAL columns cast to double, so pandas can do arithmetic on them."""
    return df.select([F.col(f.name).cast("double") if isinstance(f.dataType, DecimalType) else F.col(f.name)
                      for f in df.schema]).toPandas()


monthly = to_pandas(spark.table(t("gold_monthly_revenue")).orderBy("month"))
shipping = to_pandas(spark.table(t("gold_shipping_performance")).orderBy("late_pct"))
tiers = to_pandas(spark.table(t("gold_customer_value_tiers")).orderBy("value_quintile"))
mix = to_pandas(spark.table(t("gold_region_segment_revenue")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Monthly net revenue and 3-month average

# COMMAND ----------

fig, ax = plt.subplots(figsize=(11, 4))
ax.bar(monthly["month"], monthly["net_revenue"] / 1e6, width=20, color="#c9d6ea", label="Monthly net revenue")
ax.plot(monthly["month"], monthly["revenue_3m_avg"] / 1e6, color="#1f4e8c", linewidth=2.5, label="3-month average")
ax.set_title("Monthly net revenue")
ax.set_ylabel("Revenue (millions)")
ax.legend(frameon=False)
ax.spines[["top", "right"]].set_visible(False)
plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Late-delivery rate by ship mode

# COMMAND ----------

fig, ax = plt.subplots(figsize=(8, 4))
ax.barh(shipping["ship_mode"], shipping["late_pct"], color="#1f4e8c")
for i, v in enumerate(shipping["late_pct"]):
    ax.text(v + 0.3, i, f"{v:.1f}%", va="center")
ax.set_title("Share of order lines delivered late")
ax.set_xlabel("% late")
ax.spines[["top", "right"]].set_visible(False)
plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Revenue share by customer value tier

# COMMAND ----------

fig, ax = plt.subplots(figsize=(8, 4))
ax.bar(tiers["tier"], tiers["pct_of_revenue"], color=["#1f4e8c"] + ["#9ab3d5"] * (len(tiers) - 1))
for i, v in enumerate(tiers["pct_of_revenue"]):
    ax.text(i, v + 0.5, f"{v:.1f}%", ha="center")
ax.set_title("Share of revenue by customer quintile")
ax.set_ylabel("% of revenue")
ax.spines[["top", "right"]].set_visible(False)
plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Revenue by region and market segment

# COMMAND ----------

pivot = mix.pivot_table(index="region", columns="market_segment", values="net_revenue", aggfunc="sum").fillna(0) / 1e6
ax = pivot.plot(kind="bar", figsize=(11, 4.5), width=0.8,
                color=["#1f4e8c", "#4f9bd9", "#e08a3c", "#6aa84f", "#8e6bbf"])
ax.set_title("Net revenue by region and market segment")
ax.set_ylabel("Revenue (millions)")
ax.set_xlabel("")
ax.legend(title="Segment", frameon=False, bbox_to_anchor=(1.01, 1), loc="upper left")
ax.spines[["top", "right"]].set_visible(False)
plt.xticks(rotation=0)
plt.tight_layout()
plt.show()
