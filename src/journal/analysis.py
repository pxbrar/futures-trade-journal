"""What the market did around each fill, position and decision.

Four questions, each answered by joining a small table of the trader's own
activity to the one-second bars:

  check_fills   was every fill at a price the market actually traded at that moment
  excursions    how far did each position go for and against before it closed
  replay        what would other targets and stops have done with the same entries
  context       what were trend and volatility in the minute before each entry,
                and were the plan's entry conditions met

Joining a few hundred positions to millions of bars on a time range would make
Spark compare every position with every bar. Each position is instead expanded
into the minutes it spans, which turns the range into an equality the engine
can hash: bars are joined on (contract, minute) and only then filtered to the
exact seconds.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from . import gold, market
from .config import Env
from .settings import Settings
from .silver import FILLS, instruments_frame, trade_date

FILL_CHECK = "ops.fill_market_check"
EXCURSIONS = "gold.excursions"
REPLAY = "gold.replay"
REPLAY_HITS = "gold.replay_hits"
MINUTES = "gold.bars_1m"
CONTEXT = "gold.decision_context"
CONTRACT = ["root", "contract_month"]


def _save(df: DataFrame, spark, env: Env, name: str) -> DataFrame:
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(env.table(name))
    return spark.table(env.table(name))


def _minutes(start: Column, end: Column) -> Column:
    """Every minute from the one holding `start` to the one holding `end`."""
    return F.explode(F.sequence(F.date_trunc("minute", start), F.date_trunc("minute", end), F.expr("interval 1 minute")))


def _seconds(value: int) -> Column:
    return F.expr(f"make_dt_interval(0, 0, 0, {int(value)})")


def _meet(bars: DataFrame, small: DataFrame, at: str, settings: Settings) -> DataFrame:
    """The bars a small frame asks for, joined to it on contract and `at` (minute_utc or second_utc).

    `small` is fills, positions or decisions expanded into the seconds or minutes they span:
    thousands of rows against millions of bars. Two things keep the bars cheap to read.
    Only the trade dates `small` touches are read: the bars are partitioned by trade date and
    the dates are handed over as a list, so the scan skips every other partition. And `small`
    is broadcast, so each bar is looked up in a hash table where it is read, and the bars are
    never shuffled or sorted. Rows of `small` that meet no bar are not in the result.
    """
    dated = small.withColumn("trade_date", trade_date(F.col(at), settings))
    dates = [r["trade_date"] for r in dated.select("trade_date").distinct().collect()]
    wanted = bars.where(F.col("trade_date").isin(dates)).select(*dict.fromkeys([*CONTRACT, "trade_date", at, "second_utc", "high", "low", "last"]))
    return wanted.join(F.broadcast(dated), [*CONTRACT, "trade_date", at])


# --------------------------------------------------------------------------- is each fill where the market was


def check_fills(spark, env: Env, settings: Settings, bars: DataFrame) -> DataFrame:
    """Every usable fill beside the prints a few seconds either side of it."""
    rule = settings.analysis["market"]
    reach, slack = int(rule["fill_check_seconds"]), float(rule["fill_check_ticks"])
    fills = spark.table(env.table(FILLS)).where("size(failed_rules) = 0").select("account", "execution_id", *CONTRACT, "price", "tick_size", "fill_time_utc")
    near = fills.select("account", "execution_id", *CONTRACT, F.explode(
        F.sequence(F.col("fill_time_utc") - _seconds(reach), F.col("fill_time_utc") + _seconds(reach), F.expr("interval 1 second"))).alias("second_utc"))
    around = _meet(bars, near, "second_utc", settings).groupBy("account", "execution_id").agg(
        F.count("low").alias("seconds_seen"), F.min("low").alias("market_low"), F.max("high").alias("market_high"))
    seen = fills.join(around, ["account", "execution_id"], "left").withColumn("seconds_seen", F.coalesce(F.col("seconds_seen"), F.lit(0)))
    allowed = F.col("tick_size") * F.lit(slack)
    verdict = (
        F.when(F.col("seconds_seen") == 0, "no_market_data")
        .when((F.col("price") >= F.col("market_low") - allowed) & (F.col("price") <= F.col("market_high") + allowed), "inside")
        .otherwise("outside")
    )
    return _save(seen.withColumn("verdict", verdict), spark, env, FILL_CHECK)


# --------------------------------------------------------------------------- how far each position went


def excursions_frame(spark, env: Env, settings: Settings, bars: DataFrame) -> DataFrame:
    """For every closed position: the best and the worst it saw, in ticks from its average entry.

    Fill times are known to the second, so only the seconds strictly between the entry and the
    exit are used, plus the entry and exit prices themselves.
    """
    positions = (
        spark.table(env.table(gold.POSITIONS)).where("status = 'closed'")
        .select("account", "first_execution_id", *CONTRACT, "side", "avg_entry", "opened_utc", "closed_utc", "ticks")
        .join(F.broadcast(instruments_frame(spark, settings).select("root", "tick_size")), "root")
    )
    spanned = positions.select("account", "first_execution_id", *CONTRACT, "opened_utc", "closed_utc", _minutes(F.col("opened_utc"), F.col("closed_utc")).alias("minute_utc"))
    between = (F.col("second_utc") > F.col("opened_utc")) & (F.col("second_utc") < F.col("closed_utc"))
    met = _meet(bars, spanned, "minute_utc", settings).groupBy("account", "first_execution_id").agg(
        F.lit(True).alias("covered"), F.max(F.when(between, F.col("high"))).alias("_high"), F.min(F.when(between, F.col("low"))).alias("_low"),
        F.count(F.when(between, 1)).alias("seconds_seen"),
    )
    # A position that met no bar at all is kept, and says it has no market data.
    seen = (
        positions.join(met, ["account", "first_execution_id"], "left")
        .withColumn("covered", F.coalesce(F.col("covered"), F.lit(False))).withColumn("seconds_seen", F.coalesce(F.col("seconds_seen"), F.lit(0)))
    )
    long = F.col("side") == "Long"
    best = F.when(long, F.col("_high") - F.col("avg_entry")).otherwise(F.col("avg_entry") - F.col("_low")) / F.col("tick_size")
    worst = F.when(long, F.col("avg_entry") - F.col("_low")).otherwise(F.col("_high") - F.col("avg_entry")) / F.col("tick_size")
    zero = F.lit(0).cast("decimal(28,10)")
    out = seen.select(
        "account", "first_execution_id", "covered", "seconds_seen",
        F.when(F.col("covered"), F.greatest(zero, F.col("ticks"), F.coalesce(best, zero)).cast("decimal(28,10)")).alias("mfe_ticks"),
        F.when(F.col("covered"), F.greatest(zero, -F.col("ticks"), F.coalesce(worst, zero)).cast("decimal(28,10)")).alias("mae_ticks"),
    )
    return out


def excursions(spark, env: Env, settings: Settings, bars: DataFrame) -> DataFrame:
    return _save(excursions_frame(spark, env, settings, bars), spark, env, EXCURSIONS)


# --------------------------------------------------------------------------- the same entries with other targets and stops


def replay(spark, env: Env, settings: Settings, bars: DataFrame) -> DataFrame:
    """Replay every closed decision's entry against a grid of targets and stops.

    For each decision, take the seconds after the entry for the horizon. Note the first second
    the market is far enough in favour for each target, and far enough against for each stop.
    For a pair, whichever came first is the outcome. Both in the same second counts as the stop.
    Neither within the horizon is closed at the last price seen.
    """
    rule = settings.analysis["replay"]
    targets, stops = [int(t) for t in rule["targets"]], [int(s) for s in rule["stops"]]
    horizon, through = int(rule["horizon_minutes"]) * 60, rule["target_fill"] == "through"
    decisions = (
        spark.table(env.table(gold.DECISIONS)).where("status = 'closed'")
        .select("decision", *CONTRACT, "side", "leader_avg_entry", "opened_utc", "leader_ticks")
        .join(F.broadcast(instruments_frame(spark, settings).select("root", "tick_size")), "root")
    )
    until = F.col("opened_utc") + _seconds(horizon)
    spanned = decisions.withColumn("minute_utc", _minutes(F.col("opened_utc"), until))
    long = F.col("side") == "Long"
    favour = F.when(long, F.col("high") - F.col("leader_avg_entry")).otherwise(F.col("leader_avg_entry") - F.col("low")) / F.col("tick_size")
    against = F.when(long, F.col("leader_avg_entry") - F.col("low")).otherwise(F.col("high") - F.col("leader_avg_entry")) / F.col("tick_size")
    after = (
        _meet(bars, spanned, "minute_utc", settings)
        .where((F.col("second_utc") > F.col("opened_utc")) & (F.col("second_utc") <= until))
        .withColumn("_favour", favour).withColumn("_against", against)
    )
    first = lambda condition: F.min(F.when(condition, F.col("second_utc")))  # noqa: E731
    hits = after.groupBy("decision", "side", "leader_avg_entry", "opened_utc", "leader_ticks", "tick_size").agg(
        F.min("second_utc").alias("first_seen"), F.max_by("last", "second_utc").alias("end_price"),
        *[first(F.col("_favour") > t if through else F.col("_favour") >= t).alias(f"target_{t}") for t in targets],
        *[first(F.col("_against") >= s).alias(f"stop_{s}") for s in stops],
    ).where(F.col("first_seen") <= F.col("opened_utc") + _seconds(60))
    hits = _save(hits, spark, env, REPLAY_HITS)
    at_end = (F.col("end_price") - F.col("leader_avg_entry")) * F.when(long, 1).otherwise(-1) / F.col("tick_size")
    cells = []
    for t in targets:
        for s in stops:
            hit, stopped = F.col(f"target_{t}"), F.col(f"stop_{s}")
            outcome = (
                F.when(hit.isNull() & stopped.isNull(), "timeout")
                .when(stopped.isNull() | (hit < stopped), "target")
                .when(hit == stopped, "same_second")
                .otherwise("stop")
            )
            ticks = F.when(outcome == "timeout", at_end).when(outcome == "target", F.lit(t)).otherwise(F.lit(-s)).cast("decimal(28,10)")
            cells.append(F.struct(F.lit(t).alias("target"), F.lit(s).alias("stop"), outcome.alias("outcome"), ticks.alias("ticks")))
    grid = hits.select("decision", F.explode(F.array(*cells)).alias("cell")).select("decision", "cell.*")
    count = lambda name: F.sum(F.when(F.col("outcome") == name, 1).otherwise(0))  # noqa: E731
    table = grid.groupBy("target", "stop").agg(
        F.count("*").alias("decisions"), count("target").alias("targets"), (count("stop") + count("same_second")).alias("stops"),
        count("same_second").alias("same_second"), count("timeout").alias("timeouts"), F.avg("ticks").alias("expectancy_ticks"),
    ).withColumn("win_rate", F.col("targets").cast("decimal(18,0)") / F.col("decisions"))
    return _save(table, spark, env, REPLAY)


# --------------------------------------------------------------------------- what the market was doing before each entry


def _weighted(closes: Column, span: int) -> Column:
    """An exponential average over the closes given: weight (1 - 2/(span+1)) ** age, then divided by the weights."""
    decay = 1 - 2 / (span + 1)
    weights = F.transform(closes, lambda _x, i: F.pow(F.lit(decay), F.size(closes) - 1 - i))
    total = F.aggregate(F.zip_with(closes, weights, lambda x, w: x * w), F.lit(0.0), lambda acc, x: acc + x)
    return total / F.aggregate(weights, F.lit(0.0), lambda acc, w: acc + w)


def minute_features(spark, env: Env, settings: Settings, bars: DataFrame, days: DataFrame) -> DataFrame:
    """One-minute bars for the trade dates given, with the trend and volatility rank known at the end of each minute.

    Every figure uses only that minute and earlier ones, and each trade date starts afresh.
    """
    rule = settings.analysis["context"]
    fast, slow = int(rule["ema_fast"]), int(rule["ema_slow"])
    window, history, least = int(rule["volatility_minutes"]), int(rule["volatility_rank_minutes"]), int(rule["volatility_rank_min_history"])
    minutes = bars.join(F.broadcast(days), [*CONTRACT, "trade_date"], "left_semi").groupBy(*CONTRACT, "trade_date", "minute_utc").agg(
        F.max("high").alias("high"), F.min("low").alias("low"), F.max_by("last", "second_utc").alias("close")
    )
    in_day = Window.partitionBy(*CONTRACT, "trade_date").orderBy("minute_utc")
    back = lambda n: in_day.rowsBetween(-(n - 1), 0)  # noqa: E731
    close = F.col("close").cast("double")
    featured = (
        minutes.withColumn("_n", F.count("*").over(in_day.rowsBetween(Window.unboundedPreceding, 0)))
        .withColumn("ema_fast", _weighted(F.collect_list(close).over(back(4 * fast)), fast))
        .withColumn("ema_slow", _weighted(F.collect_list(close).over(back(4 * slow)), slow))
        .withColumn("_range_sum", F.when(F.count("*").over(back(window)) >= window, F.sum(F.col("high") - F.col("low")).over(back(window))))
    )
    featured = _save(featured, spark, env, "silver.bars_1m_sums")  # saved here so the ranking below reads a short plan
    recent = F.collect_list("_range_sum").over(back(history))
    ranked = (
        featured.withColumn("_recent", recent)
        .withColumn("rank_of", F.when(F.col("_range_sum").isNotNull() & (F.size("_recent") >= least), F.size("_recent")))
        .withColumn("rank_at_or_below", F.when(F.col("rank_of").isNotNull(), F.size(F.filter("_recent", lambda x: x <= F.col("_range_sum")))))
        .withColumn("volatility_rank", F.lit(100.0) * F.col("rank_at_or_below") / F.col("rank_of"))
        .withColumn(
            "trend",
            F.when(F.col("_n") < slow, F.lit(None).cast("string"))
            .when((F.col("ema_fast") > F.col("ema_slow")) & (close > F.col("ema_slow")), "up")
            .when((F.col("ema_fast") < F.col("ema_slow")) & (close < F.col("ema_slow")), "down")
            .otherwise("flat"),
        )
        .drop("_recent", "_n")
    )
    return _save(ranked, spark, env, MINUTES)


def context(spark, env: Env, settings: Settings, bars: DataFrame) -> DataFrame:
    """For each decision: the trend and volatility rank in the last complete minute before its entry, and the plan's conditions."""
    bands = [int(b) for b in settings.analysis["context"]["volatility_bands"]]
    conditions = settings.playbook.get("conditions") or {}
    decisions = spark.table(env.table(gold.DECISIONS)).select("decision", *CONTRACT, "side", "opened_utc", F.col("opened_trade_date").alias("trade_date"))
    features = minute_features(spark, env, settings, bars, decisions.select(*CONTRACT, "trade_date").distinct())
    before = decisions.withColumn("minute_utc", F.date_trunc("minute", "opened_utc") - F.expr("interval 1 minute")).join(
        features.select(*CONTRACT, "minute_utc", "trend", "volatility_rank", "rank_at_or_below", "rank_of"), [*CONTRACT, "minute_utc"], "left"
    )
    below = lambda threshold: F.col("rank_at_or_below") * 100 < F.lit(int(threshold)) * F.col("rank_of")  # noqa: E731  whole numbers, so exact
    with_trend = (F.col("trend") == "up") == (F.col("side") == "Long")
    alignment = (
        F.when(F.col("trend").isNull(), "not known").when(F.col("trend") == "flat", "no clear trend")
        .when(with_trend, "with the trend").otherwise("against the trend")
    )
    band = (
        F.when(F.col("rank_of").isNull(), "not known").when(below(bands[0]), f"below {bands[0]}")
        .when(below(bands[1]), f"{bands[0]} to {bands[1]}").otherwise(f"{bands[1]} or above")
    )
    broken, unknown = [], F.lit(False)
    if "volatility_rank_below" in conditions:
        broken.append(F.when(F.col("rank_of").isNotNull() & ~below(conditions["volatility_rank_below"]), F.lit("volatility_too_high")))
        unknown = unknown | F.col("rank_of").isNull()
    if conditions.get("with_trend"):
        broken.append(F.when(F.col("trend").isNotNull() & (F.col("alignment") != "with the trend"), F.lit("not_with_trend")))
        unknown = unknown | F.col("trend").isNull()
    out = before.withColumn("alignment", alignment).withColumn("volatility_band", band)
    out = out.withColumn("condition_breaches", F.array_compact(F.array(*broken)) if broken else F.array().cast("array<string>"))
    verdict = F.lit("no conditions set") if not conditions else F.when(F.size("condition_breaches") > 0, "not met").when(unknown, "not known").otherwise("met")
    return _save(
        out.withColumn("conditions", verdict).select("decision", "trend", "alignment", "volatility_rank", "volatility_band", "conditions", "condition_breaches"),
        spark, env, CONTEXT,
    )


def build(spark, env: Env, settings: Settings) -> dict:
    """Run all four against the current bars. With no market data loaded, every table is written and says so."""
    market.setup(spark, env)
    bars = market.bars(spark, env)
    checked = check_fills(spark, env, settings, bars)
    excursions(spark, env, settings, bars)
    replay(spark, env, settings, bars)
    context(spark, env, settings, bars)
    return {r["verdict"]: r["count"] for r in checked.groupBy("verdict").count().collect()}
