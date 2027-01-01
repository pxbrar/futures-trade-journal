# Databricks notebook source
# MAGIC %md
# MAGIC # Ticks: new tick exports to one-second bars
# MAGIC
# MAGIC Tick files the ledger has not seen are appended to `silver.ticks`. One-second bars are then rebuilt for the trade dates those files touch, and for no others.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from journal import config, steps

dbutils.widgets.text("catalog", "journal_sample")
dbutils.widgets.dropdown("data", "sample", ["sample", "real"])
catalog = dbutils.widgets.get("catalog")
data = dbutils.widgets.get("data")
env = config.databricks_env(catalog, data)
spark.conf.set("spark.sql.session.timeZone", "UTC")
settings = steps.load_settings(env)
print(f"catalog: {catalog}   data: {data}   landing: {env.landing_root}")

# COMMAND ----------

result = steps.ticks(spark, env, settings)
for f in result["loaded"]:
    print(f"loaded {f['name']}: {f['contract']}, {f['ticks']:,} prints used, {f['rejected']} rejected")
for name in result["skipped"]:
    print(f"skipped {name}: not a last-price tick export for a contract in instruments.yml")
if not result["loaded"]:
    print("no new tick files")
print("rebuilt:", result["built"])

# COMMAND ----------

from journal import market

display(market.current_builds(spark, env).orderBy("root", "trade_date"))
