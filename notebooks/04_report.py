# Databricks notebook source
# MAGIC %md
# MAGIC # The report, the second calculation, the checks and the gate
# MAGIC
# MAGIC Read-only apart from the checks table, until the last cell. That cell fails this task when a check that must pass did not: the journal differs from NinjaTrader with no known cause, the fills are not where the market traded, or the Spark calculation and the plain-Python calculation disagree.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from journal import config, html, ops, report, steps, text

dbutils.widgets.text("catalog", "journal_sample")
dbutils.widgets.dropdown("data", "sample", ["sample", "real"])
catalog = dbutils.widgets.get("catalog")
data = dbutils.widgets.get("data")
env = config.databricks_env(catalog, data)
spark.conf.set("spark.sql.session.timeZone", "UTC")
settings = steps.load_settings(env)
print(f"catalog: {catalog}   data: {data}   landing: {env.landing_root}")

# COMMAND ----------

# MAGIC %md ## The second calculation
# MAGIC
# MAGIC The same report built twice: by Spark from its tables, and by plain Python reading the export and tick files one line at a time. Every line should be the same.

# COMMAND ----------

opinion = steps.second_opinion(spark, env, settings, f"catalog {catalog}")
print(f"report lines: {opinion['lines']}, lines that differ: {len(opinion['different'])}")
for spark_line, python_line in opinion["different"]:
    print("  Spark :", spark_line)
    print("  Python:", python_line)
checks = steps.check(spark, env, settings, opinion)

# COMMAND ----------

facts = report.facts(spark, env, settings)
page = html.render(facts, report.decision_rows(spark, env), f"catalog {catalog}", checks)
os.makedirs(env.reports, exist_ok=True)
with open(f"{env.reports}/journal.html", "w", encoding="utf-8") as f:
    f.write(page)
displayHTML(page)

# COMMAND ----------

# MAGIC %md ## The run in plain text, to copy

# COMMAND ----------

print(text.render(facts, f"catalog {catalog}", checks))

# COMMAND ----------

# MAGIC %md ## Gate

# COMMAND ----------

ops.gate(spark, env)
print("every check that must pass did")
