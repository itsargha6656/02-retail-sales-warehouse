# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Config
# MAGIC Shared settings for the retail sales warehouse project. Every other notebook runs this one first with `%run ./00_config`.
# MAGIC
# MAGIC | Setting | Default | Notes |
# MAGIC | --- | --- | --- |
# MAGIC | `catalog` | `workspace` | The default catalog in Databricks Free Edition |
# MAGIC | `schema` | `retail_dw` | Created automatically if it does not exist |

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.text("schema", "retail_dw", "Schema")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")


def t(name: str) -> str:
    """Fully qualified name for a table in this project's schema."""
    return f"{CATALOG}.{SCHEMA}.{name}"


spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA} COMMENT 'Retail sales data warehouse portfolio project (TPC-H)'")
print(f"Using {CATALOG}.{SCHEMA}")
