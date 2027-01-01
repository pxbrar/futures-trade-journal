# Databricks notebook source
# MAGIC %md
# MAGIC # Setup: schemas, the landing volume and its folders
# MAGIC
# MAGIC Run once per catalog. Safe to run again.
# MAGIC
# MAGIC Before running, create the catalog in Catalog Explorer (default storage): `journal_sample` for the invented sample, `journal` for your own exports.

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
print(f"catalog: {catalog}   data: {data}   landing: {env.landing_root}")

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.landing COMMENT 'Files exactly as NinjaTrader wrote them, and private settings.'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.landing.files")
for folder in (env.exports, env.market, env.private_config, env.reports):
    os.makedirs(folder, exist_ok=True)
steps.setup(spark, env)

if data == "sample":
    from journal import sample

    written = sample.write_landing(env.exports, env.market)
    print("sample exports:", written["files"])
    print("sample tick files:", written["ticks"])

for folder in (env.exports, env.market):
    print(folder, len(os.listdir(folder)), "files")
print(env.private_config, sorted(os.listdir(env.private_config)) or "empty: the plan and settings in the repository's config/ folder are used")
