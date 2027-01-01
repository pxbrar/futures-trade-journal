"""What the engine is asked to do, read from its own plans, and the load test at a size a laptop can run."""
import datetime as dt
import re

import pytest
from pyspark.sql import Window
from pyspark.sql import functions as F

from journal import analysis, config, market, scale, steps


def plan(df) -> str:
    return df._jdf.queryExecution().executedPlan().toString()


def joins(text: str) -> list[str]:
    return re.findall(r"(?:SortMergeJoin|ShuffledHashJoin|BroadcastHashJoin|BroadcastNestedLoopJoin|CartesianProduct)[^\n]*", text)


def scans(text: str, table: str) -> list[str]:
    return [line for line in text.splitlines() if "FileScan" in line and table in line]


def test_positions_meet_the_bars_on_an_equality_with_the_small_side_broadcast(spark, sample_run):
    env, settings = sample_run["env"], sample_run["settings"]
    text = plan(analysis.excursions_frame(spark, env, settings, market.bars(spark, env)))
    assert "BroadcastNestedLoopJoin" not in text and "CartesianProduct" not in text  # a range join would be one of these
    to_bars = [j for j in joins(text) if "minute_utc" in j]
    assert len(to_bars) == 1 and to_bars[0].startswith("BroadcastHashJoin") and "Inner, BuildRight" in to_bars[0]  # the positions are the right side: hashed, not the bars
    # The bars are never sorted or shuffled on their way to that join.
    assert not [j for j in joins(text) if j.startswith("SortMergeJoin") and "minute_utc" in j]


def test_only_the_trade_dates_the_positions_touch_are_read(spark, sample_run):
    env, settings = sample_run["env"], sample_run["settings"]
    text = plan(analysis.excursions_frame(spark, env, settings, market.bars(spark, env)))
    bar_scans = scans(text, env.table(market.BARS).split(".")[-1])
    assert bar_scans and all(re.search(r"PartitionFilters: \[[^\]]*trade_date[^\]]* IN ", line) or re.search(r"PartitionFilters: \[[^\]]*trade_date#\d+ (IN|INSET)", line) for line in bar_scans), bar_scans
    # The bar build reads the ticks the same way: the dates a load touches, as a list.
    date = sample_run["table"](market.TICKS).select("trade_date").first()[0]
    tick_scan = scans(plan(sample_run["table"](market.TICKS).where(F.col("trade_date").isin([date])).groupBy().count()), env.table(market.TICKS).split(".")[-1])
    assert tick_scan and all("PartitionFilters: [" in line and "trade_date" in line.split("PartitionFilters: [")[1].split("]")[0] for line in tick_scan)


def test_the_load_test_invents_its_ticks_in_spark_and_the_pipeline_runs_on_them(spark, tmp_path):
    env = scale.scale_env(config.Env(landing_root=str(tmp_path / "landing")))
    settings = steps.load_settings(env)
    result = scale.run(spark, env, settings, days=2, per_day=6000)
    assert result["contracts"] == ["MNQ 2027-03", "NQ 2027-03"] and result["trade_dates"] == 2
    ticks = spark.table(env.table(market.TICKS))
    assert result["ticks"] == ticks.count() == 2 * 2 * 6000
    per_day = {(r["root"], r["trade_date"]): r for r in ticks.groupBy("root", "trade_date").agg(F.count("*").alias("n"), F.countDistinct("ts_utc").alias("times"), F.min("volume").alias("least")).collect()}
    assert len(per_day) == 4 and all(r["n"] == r["times"] == 6000 and r["least"] >= 1 for r in per_day.values())  # no two prints share a time
    assert ticks.where("root = 'NQ' AND last % 0.25 <> 0").count() == 0 and ticks.where("last <= 0").count() == 0
    # A step is one tick at most, so a random walk: consecutive prints are never more than a tick apart.
    moved = ticks.where("root = 'NQ'").withColumn("step", F.abs(F.col("last") - F.lag("last").over(Window.partitionBy("trade_date").orderBy("ts_utc"))))
    assert moved.where("step > 0.25").count() == 0 and moved.where("step = 0.25").count() > 1000
    assert 0 < result["bars"] <= result["ticks"] and result["positions_with_market_data"] > 0
    assert set(result["seconds"]) == {"fills", "ticks_generated_and_written", "bars_built", "analysis"}
    # The same seed gives the same tape, and a second run does not add a second copy of it.
    before = ticks.agg(F.sum("last")).first()[0]
    again = scale.run(spark, env, settings, days=2, per_day=6000)
    assert again["ticks"] == result["ticks"] and again["bars"] == result["bars"] and spark.table(env.table(market.TICKS)).agg(F.sum("last")).first()[0] == before


def test_the_load_test_refuses_to_run_beside_real_data(spark, tmp_path):
    settings = steps.load_settings(config.Env(landing_root=str(tmp_path)))
    with pytest.raises(ValueError, match="scale_ schemas"):
        scale.run(spark, config.Env(landing_root=str(tmp_path)), settings, days=1, per_day=10)
    with pytest.raises(ValueError, match="scale_ schemas"):
        scale.run(spark, scale.scale_env(config.Env(landing_root="/Volumes/journal/landing/files", catalog="journal")), settings, days=1, per_day=10)
    assert scale.scale_env(config.databricks_env("journal_sample", "sample")).table("silver.ticks") == "journal_sample.scale_silver.ticks"
    assert [d.isoformat() for d in scale.weekdays(dt.date(2026, 12, 4), 3)] == ["2026-12-04", "2026-12-07", "2026-12-08"]  # a Friday, then past the weekend
