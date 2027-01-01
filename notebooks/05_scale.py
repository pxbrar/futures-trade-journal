# Databricks notebook source
# MAGIC %md
# MAGIC # Load test: the market pipeline on ticks generated inside Spark
# MAGIC
# MAGIC Not part of the daily job. It invents `days` trade dates of `ticks_per_day` prints for each contract the sample trades, appends them to a `silver.ticks` table of its own, then runs the same bar build and the same joins to positions that the daily job runs, and times each step.
# MAGIC
# MAGIC Everything it writes is in schemas that start with `scale_`, in the sample catalog. Run it again and it starts clean.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from journal import config, scale, steps

dbutils.widgets.text("catalog", "journal_sample")
dbutils.widgets.dropdown("data", "sample", ["sample", "real"])
dbutils.widgets.text("days", "60")
dbutils.widgets.text("ticks_per_day", "250000")
catalog = dbutils.widgets.get("catalog")
data = dbutils.widgets.get("data")
days, ticks_per_day = int(dbutils.widgets.get("days")), int(dbutils.widgets.get("ticks_per_day"))
if data != "sample":
    raise ValueError("the load test runs beside invented data only: use data 'sample' and a catalog with 'sample' in its name")
env = scale.scale_env(config.databricks_env(catalog, data))
spark.conf.set("spark.sql.session.timeZone", "UTC")
settings = steps.load_settings(env)
os.makedirs(env.exports, exist_ok=True)
print(f"catalog: {catalog}   schemas: {env.table('silver')} and its neighbours   days: {days}   prints a day for each contract: {ticks_per_day:,}")

# COMMAND ----------

result = scale.run(spark, env, settings, days=days, per_day=ticks_per_day)
print(f"contracts: {', '.join(result['contracts'])}")
print(f"trade dates: {result['trade_dates']}, prints a day for each contract: {result['prints_a_day_each']:,}")
print(f"ticks written: {result['ticks']:,}")
print(f"one-second bars built: {result['bars']:,}")
print(f"positions joined to the bars: {result['positions']}, with market data: {result['positions_with_market_data']}")
for step, seconds in result["seconds"].items():
    print(f"  {step.replace('_', ' ')}: {seconds} s")
print(f"in all: {result['seconds_in_all']} s")
print(f"ticks a second through the bar build: {result['ticks_a_second_into_bars']:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## What the engine was asked to do
# MAGIC
# MAGIC The join of positions to bars, as planned. Look for a hash or sort-merge join on `minute_utc`: each position is expanded into the minutes it spans, so the join is an equality, not a range.

# COMMAND ----------

from journal import analysis, market

analysis.excursions_frame(spark, env, settings, market.bars(spark, env)).explain()

# COMMAND ----------

display(spark.table(env.table(market.BUILDS)).orderBy("root", "trade_date"))
