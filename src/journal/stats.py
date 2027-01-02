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
EVALUATIONS = "gold.evaluations"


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


def evaluations(spark, env: Env, settings: Settings) -> DataFrame:
    """Each account against its own evaluation rules: a profit target, a trailing drawdown, a minimum number of trading days.

    The balance is walked trade by trade, twice. On closed trades, which are facts: that walk
    decides the status. Passing needs a day that closes at or above the target once enough
    days have been traded, and a balance that closed a trade the whole drawdown below its high
    first is a failure.

    A trailing drawdown may be measured from a high that includes open profit, so the second
    walk adds each trade's best and worst point from the tick data, valued at the whole
    position. Inside one trade the worst point is set against the high before that trade's own
    best. This walk is an estimate and never decides the status: it gives the room there is
    now and the closest the account came to its threshold, for an account whose every trade
    has market data. The firm's own marking of an open trade decides what really happened.
    """
    from .analysis import EXCURSIONS  # imported here: analysis.py builds the table this reads
    from .silver import instruments_frame

    money = "decimal(28,2)"
    closed = (
        gold.with_rules(spark.table(env.table(gold.POSITIONS)).where("status = 'closed'"), spark, settings)
        .where("profit_target IS NOT NULL OR trailing_drawdown IS NOT NULL")
        .select("account", "first_execution_id", "root", "contracts", "net", "closed_utc", "trade_date",
                F.coalesce(F.col("starting_balance"), F.lit(0.0)).cast(money).alias("start"), F.col("profit_target").cast(money).alias("target"),
                F.col("trailing_drawdown").cast(money).alias("limit"), F.coalesce(F.col("min_trading_days"), F.lit(0.0)).cast("int").alias("min_days"))
        .join(spark.table(env.table(EXCURSIONS)).select("account", "first_execution_id", "covered", "mfe_ticks", "mae_ticks"), ["account", "first_execution_id"], "left")
        .join(F.broadcast(instruments_frame(spark, settings)), "root", "left")
    )
    value = F.col("tick_size") * F.col("point_value") * F.col("contracts")
    zero = F.lit(0).cast(money)
    in_order = Window.partitionBy("account").orderBy(F.col("closed_utc"), F.length("first_execution_id"), F.col("first_execution_id"))
    before, through = in_order.rowsBetween(Window.unboundedPreceding, -1), in_order.rowsBetween(Window.unboundedPreceding, 0)
    walked = (
        closed.withColumn("covered", F.coalesce(F.col("covered"), F.lit(False)))
        .withColumn("all_covered", F.min(F.col("covered").cast("int")).over(Window.partitionBy("account")) == 1)
        .withColumn("before", (F.col("start") + F.coalesce(F.sum("net").over(before), zero)).cast(money))
        .withColumn("after", (F.col("start") + F.sum("net").over(through)).cast(money))
        .withColumn("best_closed", F.greatest(zero, F.col("net")).cast(money))
        .withColumn("worst_closed", F.greatest(zero, -F.col("net")).cast(money))
        .withColumn("best_live", F.round(F.col("mfe_ticks") * value, 2).cast(money))
        .withColumn("worst_live", F.round(F.col("mae_ticks") * value, 2).cast(money))
    )
    for basis in ("closed", "live"):
        peak = F.col("before") + F.col(f"best_{basis}")
        high_before = F.greatest(F.col("start"), F.coalesce(F.max(peak).over(before), F.col("start")))
        high = F.greatest(high_before, peak)
        walked = (
            walked.withColumn(f"high_{basis}", high.cast(money))
            .withColumn(f"fall_{basis}", F.greatest(high_before - (F.col("before") - F.col(f"worst_{basis}")), high - F.col("after")).cast(money))
        )
    last = F.struct(F.col("closed_utc"), F.length("first_execution_id"), F.col("first_execution_id"))
    days = walked.groupBy("account", "trade_date").agg(F.max_by("after", last).alias("closing"), F.first("start").alias("start"), F.first("target").alias("target"), F.first("min_days").alias("min_days"))
    days = days.withColumn("day", F.row_number().over(Window.partitionBy("account").orderBy("trade_date")))
    passed = days.groupBy("account").agg(
        F.count("*").alias("days"),
        F.min(F.when((F.col("closing") - F.col("start") >= F.col("target")) & (F.col("day") >= F.col("min_days")), F.col("trade_date"))).alias("passed_on"),
    )
    deepest_live = F.max("fall_live").over(Window.partitionBy("account"))
    walked = walked.withColumn("_deepest_here", (F.col("fall_live") == deepest_live) & (deepest_live > 0))
    per_account = walked.groupBy("account").agg(
        F.first("all_covered").alias("all_covered"), F.first("start").alias("start"), F.first("target").alias("profit_target"), F.first("limit").alias("trailing_drawdown"),
        F.first("min_days").alias("min_trading_days"), F.sum("net").cast(money).alias("made"),
        *[F.max(f"high_{b}").alias(f"high_{b}") for b in ("closed", "live")], *[F.max(f"fall_{b}").alias(f"deepest_{b}") for b in ("closed", "live")],
        F.min(F.when(F.col("fall_closed") >= F.col("limit"), F.col("trade_date"))).alias("failed_on"),
        F.min(F.when(F.col("_deepest_here"), F.col("trade_date"))).alias("deepest_live_on"),
    ).join(passed, "account")
    # The status is from closed trades. Open profit is an estimate: it is reported beside the status and never decides it.
    estimated = F.col("all_covered") & F.col("trailing_drawdown").isNotNull()
    failed = F.col("failed_on").isNotNull() & (F.col("passed_on").isNull() | (F.col("failed_on") <= F.col("passed_on")))
    balance = F.col("start") + F.col("made")
    out = per_account.select(
        "account",
        F.when(F.col("all_covered"), "live").otherwise("closed").alias("basis"),
        F.when(failed, "failed").when(F.col("passed_on").isNotNull(), "passed").otherwise("open").alias("status"),
        F.when(failed, F.col("failed_on")).otherwise(F.col("passed_on")).alias("status_on"),
        "made", "profit_target", "trailing_drawdown", "days", "min_trading_days",
        (F.col("trailing_drawdown") - (F.col("high_closed") - balance)).cast(money).alias("room"),
        F.col("deepest_closed").cast(money).alias("deepest_fall"),
        F.when(estimated, F.col("trailing_drawdown") - (F.col("high_live") - balance)).cast(money).alias("room_live"),
        F.when(estimated, F.col("trailing_drawdown") - F.col("deepest_live")).cast(money).alias("closest_live"),
        F.when(estimated, F.col("deepest_live_on")).alias("closest_on"),
    )
    return out


def build(spark, env: Env, settings: Settings) -> None:
    day_rules(spark, env, settings)
    monte_carlo(spark, env, settings)
    _save(evaluations(spark, env, settings), spark, env, EVALUATIONS)
