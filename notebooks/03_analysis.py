# Databricks notebook source
# MAGIC %md
# MAGIC # Analysis: the book against the market
# MAGIC
# MAGIC Every fill beside the prints around it, how far each position went, the same entries replayed with other targets and stops, trend and volatility before each entry, day rules, the Monte Carlo paths, and the SQL views.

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

result = steps.analyse(spark, env, settings)
print("fills against the market:", result["fills_against_market"])
print("SQL files run:", result["sql"])

# COMMAND ----------

display(spark.sql(f"SELECT breakdown, grp, decisions, wins, net, win_rate, win_rate_low, win_rate_high FROM {env.table('marts.breakdowns')} ORDER BY breakdown, grp"))
