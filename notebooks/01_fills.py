# Databricks notebook source
# MAGIC %md
# MAGIC # Fills: new grid exports, then the book
# MAGIC
# MAGIC Exports the ledger has not seen are loaded into bronze. Then fills, NinjaTrader's own trades, lots, positions, decisions and account balances are rebuilt in full.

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
print("settings read from:", {name: ("the landing volume" if source == env.private_config else "the repository") for name, source in settings.sources.items() if source})

# COMMAND ----------

result = steps.fills(spark, env, settings)
for f in result["loaded"]["loaded"]:
    print(f"loaded {f['name']}: {f['kind']}, {f['rows']} rows")
for name in result["loaded"]["skipped"]:
    print(f"skipped {name}: not a NinjaTrader export")
if not result["loaded"]["loaded"]:
    print("no new export files")
print("fills:", result["fills"])
print("NinjaTrader trades:", result["ninjatrader"])
print("tables:", result["tables"])
