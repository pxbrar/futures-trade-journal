"""One account taking every decision once: day rules replayed on the real sequence, and the same decisions drawn again at random.

A copied decision is several positions. To ask "what would stopping after two
losses have done" or "how often would this have passed an evaluation", the
unit has to be one account, so everything here uses the leader position's
result for each decision.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from . import gold
from .config import Env
from .settings import Settings

DAY_RULES = "gold.day_rules"
PATHS = "gold.monte_carlo_paths"


def _save(df: DataFrame, spark, env: Env, name: str) -> DataFrame:
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(env.table(name))
    return spark.table(env.table(name))


def day_rules(spark, env: Env, settings: Settings) -> DataFrame:
    """What simple day rules would have kept, on the real sequence of closed decisions.

    A rule stops the day at the first decision where its condition already holds. "Already holds
    at some earlier point" is a running maximum or minimum over the rows before, so no decision
    needs to know whether an earlier one was dropped.
    """
    rule = settings.analysis["one_account"]
    closed = spark.table(env.table(gold.DECISIONS)).where("status = 'closed'").select("decision", "trade_date", "opened_utc", "leader_net")
    in_day = Window.partitionBy("trade_date").orderBy("opened_utc", "decision")
    so_far, before = in_day.rowsBetween(Window.unboundedPreceding, 0), in_day.rowsBetween(Window.unboundedPreceding, -1)
    lost = F.col("leader_net") < 0
    marked = (
        closed.withColumn("_number", F.row_number().over(in_day))
        # A run of losses ends at any result that is not a loss: number the runs, then count inside each.
        .withColumn("_run", F.sum(F.when(lost, 0).otherwise(1)).over(so_far))
        .withColumn("_streak", F.sum(F.when(lost, 1).otherwise(0)).over(Window.partitionBy("trade_date", "_run").orderBy("opened_utc", "decision").rowsBetween(Window.unboundedPreceding, 0)))
        .withColumn("_total", F.sum("leader_net").over(so_far))
    )
    marked = marked.withColumn("_worst_streak", F.coalesce(F.max("_streak").over(before), F.lit(0))).withColumn("_lowest", F.coalesce(F.min("_total").over(before), F.lit(0)))
    kept = [F.struct(F.lit("as traded").alias("rule"), F.lit(None).cast("double").alias("value"), F.lit(True).alias("kept"))]
    for n in rule["max_decisions_per_day"]:
        kept.append(F.struct(F.lit("max_decisions_per_day").alias("rule"), F.lit(float(n)).alias("value"), (F.col("_number") <= int(n)).alias("kept")))
    for k in rule["stop_after_consecutive_losses"]:
        kept.append(F.struct(F.lit("stop_after_consecutive_losses").alias("rule"), F.lit(float(k)).alias("value"), (F.col("_worst_streak") < int(k)).alias("kept")))
    for limit in rule["stop_after_daily_loss"]:
        kept.append(F.struct(F.lit("stop_after_daily_loss").alias("rule"), F.lit(float(limit)).alias("value"), (F.col("_lowest") > -float(limit)).alias("kept")))
    per_rule = marked.select("leader_net", F.explode(F.array(*kept)).alias("r")).select("leader_net", "r.*")
    table = per_rule.groupBy("rule", "value").agg(
        F.sum(F.when(F.col("kept"), 1).otherwise(0)).alias("decisions"), F.sum(F.when(F.col("kept"), 0).otherwise(1)).alias("dropped"),
        F.sum(F.when(F.col("kept") & (F.col("leader_net") > 0), 1).otherwise(0)).alias("wins"),
        F.coalesce(F.sum(F.when(F.col("kept"), F.col("leader_net"))), F.lit(0)).alias("net"),
    )
    return _save(table, spark, env, DAY_RULES)


def monte_carlo(spark, env: Env, settings: Settings) -> DataFrame | None:
    """Draw the closed decisions again at random, with replacement, many times.

    Which decision a path takes at a step is a hash of (seed, path, step), not a random number
    generator, so the plain-Python calculation draws exactly the same paths and the two can be
    compared. The paths are independent, so this is one table of paths x steps rows and a window
    per path: the engine spreads it across whatever it has.
    """
    rule = settings.analysis["monte_carlo"]
    paths, steps, seed = int(rule["paths"]), int(rule["decisions"]), int(rule["seed"])
    evaluation = rule.get("evaluation") or {}
    order = Window.orderBy("opened_utc", "decision")
    nets = (
        spark.table(env.table(gold.DECISIONS)).where("status = 'closed'")
        .select((F.row_number().over(order) - 1).alias("_drawn"), F.col("leader_net").cast("double").alias("net"))
    )
    nets = _save(nets, spark, env, "silver.monte_carlo_nets")
    n = nets.count()
    if n == 0:
        return None
    grid = spark.range(paths).withColumnRenamed("id", "path").crossJoin(spark.range(steps).withColumnRenamed("id", "step"))
    drawn = F.conv(F.substring(F.md5(F.concat_ws(":", F.lit(str(seed)), F.col("path").cast("string"), F.col("step").cast("string"))), 1, 8), 16, 10).cast("long") % n
    walk = Window.partitionBy("path").orderBy("step").rowsBetween(Window.unboundedPreceding, 0)
    stepped = (
        grid.withColumn("_drawn", drawn).join(F.broadcast(nets), "_drawn")
        .withColumn("total", F.sum("net").over(walk))
        .withColumn("peak", F.greatest(F.lit(0.0), F.max("total").over(walk)))
        .withColumn("fall", F.col("peak") - F.col("total"))
    )
    stepped = _save(stepped.select("path", "step", "net", "total", "peak", "fall"), spark, env, "silver.monte_carlo_steps")
    target, limit = evaluation.get("profit_target"), evaluation.get("trailing_drawdown")
    passed_at = F.min(F.when(F.col("total") >= float(target), F.col("step"))) if target is not None else F.lit(None).cast("long")
    failed_at = F.min(F.when(F.col("fall") >= float(limit), F.col("step"))) if target is not None else F.lit(None).cast("long")
    per_path = stepped.groupBy("path").agg(F.max_by("total", "step").alias("final"), F.max("fall").alias("deepest_fall"), passed_at.alias("_passed_at"), failed_at.alias("_failed_at"))
    outcome = (
        F.when(F.col("_failed_at").isNotNull() & (F.col("_passed_at").isNull() | (F.col("_failed_at") <= F.col("_passed_at"))), "failed")
        .when(F.col("_passed_at").isNotNull(), "passed").otherwise("neither")
    )
    return _save(per_path.withColumn("outcome", outcome).drop("_passed_at", "_failed_at"), spark, env, PATHS)


def build(spark, env: Env, settings: Settings) -> None:
    day_rules(spark, env, settings)
    monte_carlo(spark, env, settings)
