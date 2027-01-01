"""Tick exports to one-second bars, built one trade date at a time.

This is the part of the journal that is big. A liquid future prints hundreds of
thousands of times a day, so a year of ticks is a few hundred million rows,
against a few thousand fills.

  landing/market/*.txt     NinjaTrader historical tick exports, one file per instrument
     |  each file loaded once (the ledger keeps a hash of its contents)
  silver.ticks             every usable print, typed, appended, partitioned by trade date
     |  only the trade dates that the new files touch are rebuilt
  silver.bars_1s           one row per contract and second: high, low, first, last, volume
  ops.market_builds        which build of each trade date is the current one

Nothing downstream needs a single print. A fill's time is only known to the
second, so one-second bars lose nothing the journal could use, and they are
two orders of magnitude smaller than the ticks.

Bars are never updated in place. Rebuilding a trade date appends a new build
and records it, and readers take the newest build of each date. That works the
same on any table format, keeps every earlier build for audit, and means a
run that loads one new day reads one day of ticks.

Exports overlap, and a tick has no ID. Rather than match ticks between files,
each file's ticks are rolled up to seconds on their own, and for every second
the file that saw the most prints wins. A file cut off part-way through a
second loses that second to the file that has all of it.
"""
from __future__ import annotations

import datetime as dt
import uuid

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from . import exports
from .config import Env
from .ingest import LEDGER, LEDGER_SCHEMA
from .settings import Settings
from .silver import trade_date

TICKS = "silver.ticks"
BARS = "silver.bars_1s"
BUILDS = "ops.market_builds"
REJECTED = "ops.rejected_ticks"
TICK_SCHEMA = (
    "root STRING, contract_month STRING, ts_utc TIMESTAMP, second_utc TIMESTAMP, last DECIMAL(18,6), volume INT, trade_date DATE, "
    "_file_hash STRING, _source_file STRING, _load_id STRING, _ingested_at TIMESTAMP"
)
BAR_SCHEMA = (
    "root STRING, contract_month STRING, second_utc TIMESTAMP, minute_utc TIMESTAMP, high DECIMAL(18,6), low DECIMAL(18,6), first DECIMAL(18,6), "
    "last DECIMAL(18,6), volume BIGINT, ticks BIGINT, trade_date DATE, _build STRING"
)
BUILD_SCHEMA = "root STRING, contract_month STRING, trade_date DATE, build STRING, built_at TIMESTAMP, ticks BIGINT, bars BIGINT"
REJECTED_SCHEMA = "line STRING, reason STRING, _source_file STRING, _load_id STRING"
IGNORED = {"bid": "market_bid", "ask": "market_ask"}
NOT_MARKET, NO_TERMS = "not_market_data", "market_unknown_contract"


def setup(spark, env: Env) -> None:
    for name, schema, partition in ((TICKS, TICK_SCHEMA, "trade_date"), (BARS, BAR_SCHEMA, "trade_date"), (BUILDS, BUILD_SCHEMA, None), (REJECTED, REJECTED_SCHEMA, None)):
        if not spark.catalog.tableExists(env.table(name)):
            writer = spark.createDataFrame([], schema).write
            (writer.partitionBy(partition) if partition else writer).saveAsTable(env.table(name))


def _parse(spark, path: str, root: str, month: str, tick_size, settings: Settings) -> DataFrame:
    """One tick file as rows with a reason when the line cannot be used."""
    line = F.col("value")
    part = lambda n: F.regexp_extract(line, exports.TICK_LINE, n)  # noqa: E731
    is_tick = line.rlike(exports.TICK_LINE)
    stamp = F.try_to_timestamp(F.concat(part(1), F.lit(" "), part(2), F.lit(" "), F.substring(part(3), 1, 6)), F.lit("yyyyMMdd HHmmss SSSSSS"))
    zone = settings.analysis["market"]["time_zone"]
    ts = stamp if zone == "UTC" else F.to_utc_timestamp(stamp, zone)
    last = part(4).try_cast("decimal(18,6)")
    volume = part(7).try_cast("int")
    reason = (
        F.when(~is_tick | ts.isNull() | last.isNull() | volume.isNull(), "not_a_tick_line")
        .when(~(last > 0), "price_above_zero")
        .when(last % F.lit(tick_size).cast("decimal(18,6)") != 0, "price_on_tick")
        .when(~(volume > 0), "volume_above_zero")
    )
    return spark.read.text(path).where(F.trim(line) != "").select(
        line.alias("line"), reason.alias("reason"), F.lit(root).alias("root"), F.lit(month).alias("contract_month"), ts.alias("ts_utc"),
        F.date_trunc("second", ts).alias("second_utc"), last.alias("last"), volume.alias("volume"),
    )


def ingest(spark, env: Env, settings: Settings, load_id: str | None = None, now: dt.datetime | None = None) -> dict:
    """Append the ticks of every market file the ledger has not seen. Returns what was loaded."""
    load_id = load_id or uuid.uuid4().hex
    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    seen = {r["file_hash"] for r in spark.table(env.table(LEDGER)).select("file_hash").collect()}
    ledger, loaded, skipped = [], [], []
    for path in exports.list_market(env.market):
        digest = exports.file_hash(path)
        if digest in seen:
            continue
        seen.add(digest)
        described = exports.market_file(path.name)
        kind = NOT_MARKET if described is None else IGNORED.get(described[0]) or (NO_TERMS if described[1] not in settings.instruments else "ticks")
        if kind != "ticks":
            skipped.append(path.name)
            ledger.append((path.name, digest, kind, [], 0, load_id, now))
            continue
        _kind, root, month = described
        parsed = _parse(spark, str(path), root, month, settings.instruments[root].tick_size, settings).withColumn("_source_file", F.lit(path.name)).withColumn("_load_id", F.lit(load_id))
        (
            parsed.where("reason IS NULL")
            .withColumn("trade_date", trade_date(F.col("ts_utc"), settings))
            .withColumn("_file_hash", F.lit(digest))
            .withColumn("_ingested_at", F.lit(now).cast("timestamp"))
            .select("root", "contract_month", "ts_utc", "second_utc", "last", "volume", "trade_date", "_file_hash", "_source_file", "_load_id", "_ingested_at")
            .write.mode("append").partitionBy("trade_date").saveAsTable(env.table(TICKS))
        )
        parsed.where("reason IS NOT NULL").select("line", "reason", "_source_file", "_load_id").write.mode("append").saveAsTable(env.table(REJECTED))
        # Counted from what was written, so the file is not read a third time. (Nothing here is cached:
        # serverless compute does not allow it.)
        good = spark.table(env.table(TICKS)).where((F.col("_load_id") == load_id) & (F.col("_file_hash") == digest)).count()
        bad = spark.table(env.table(REJECTED)).where((F.col("_load_id") == load_id) & (F.col("_source_file") == path.name)).count()
        loaded.append({"name": path.name, "contract": f"{root} {month}", "ticks": good, "rejected": bad})
        ledger.append((path.name, digest, "ticks", [], good + bad, load_id, now))
    if ledger:
        spark.createDataFrame(ledger, LEDGER_SCHEMA).write.mode("append").saveAsTable(env.table(LEDGER))
    return {"load_id": load_id, "loaded": loaded, "skipped": skipped}


def build_bars(spark, env: Env, load_id: str, now: dt.datetime | None = None) -> dict:
    """Rebuild one-second bars for every trade date the ticks of this load touch, and for no other."""
    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    ticks = spark.table(env.table(TICKS))
    keys = [(r["root"], r["contract_month"], r["trade_date"]) for r in ticks.where(F.col("_load_id") == load_id).select("root", "contract_month", "trade_date").distinct().collect()]
    dates = sorted({k[2] for k in keys})
    if not dates:
        return {"trade_dates": 0, "bars": 0}
    touched = spark.createDataFrame(keys, "root STRING, contract_month STRING, trade_date DATE")
    # The date list lets the engine read only those partitions. The join then narrows to the contracts touched.
    scope = ticks.where(F.col("trade_date").isin(dates)).join(F.broadcast(touched), ["root", "contract_month", "trade_date"], "left_semi")
    in_order = F.struct("ts_utc", "last")
    per_file = scope.groupBy("root", "contract_month", "trade_date", "second_utc", "_file_hash").agg(
        F.max("last").alias("high"), F.min("last").alias("low"), F.min_by("last", in_order).alias("first"), F.max_by("last", in_order).alias("last"),
        F.sum("volume").cast("bigint").alias("volume"), F.count("*").alias("ticks"), F.max("_ingested_at").alias("_loaded"),
    )
    fullest = Window.partitionBy("root", "contract_month", "second_utc").orderBy(F.col("ticks").desc(), F.col("_loaded").desc(), F.col("_file_hash").desc())
    bars = (
        per_file.withColumn("_rank", F.row_number().over(fullest)).where("_rank = 1")
        .withColumn("minute_utc", F.date_trunc("minute", "second_utc")).withColumn("_build", F.lit(load_id))
        .select("root", "contract_month", "second_utc", "minute_utc", "high", "low", "first", "last", "volume", "ticks", "trade_date", "_build")
    )
    bars.write.mode("append").partitionBy("trade_date").saveAsTable(env.table(BARS))
    built = (
        spark.table(env.table(BARS)).where((F.col("_build") == load_id) & F.col("trade_date").isin(dates))
        .groupBy("root", "contract_month", "trade_date").agg(F.sum("ticks").alias("ticks"), F.count("*").alias("bars"))
        .select("root", "contract_month", "trade_date", F.lit(load_id).alias("build"), F.lit(now).cast("timestamp").alias("built_at"), "ticks", "bars")
    )
    built.write.mode("append").saveAsTable(env.table(BUILDS))
    summary = spark.table(env.table(BUILDS)).where(F.col("build") == load_id).agg(F.count("*").alias("dates"), F.sum("bars").alias("bars")).first()
    return {"trade_dates": summary["dates"] or 0, "bars": summary["bars"] or 0}


def current_builds(spark, env: Env) -> DataFrame:
    newest = Window.partitionBy("root", "contract_month", "trade_date").orderBy(F.col("built_at").desc(), F.col("build").desc())
    return spark.table(env.table(BUILDS)).withColumn("_rank", F.row_number().over(newest)).where("_rank = 1").drop("_rank")


def bars(spark, env: Env) -> DataFrame:
    """The current one-second bars: the newest build of every contract and trade date."""
    current = current_builds(spark, env).select("root", "contract_month", "trade_date", F.col("build").alias("_build"))
    return spark.table(env.table(BARS)).join(F.broadcast(current), ["root", "contract_month", "trade_date", "_build"], "left_semi")


def load(spark, env: Env, settings: Settings) -> dict:
    """Ingest new tick files and rebuild the bars they touch."""
    setup(spark, env)
    loaded = ingest(spark, env, settings)
    built = build_bars(spark, env, loaded["load_id"])
    return {**loaded, "built": built}


def facts(spark, env: Env) -> dict:
    ledger = {r["kind"]: r["count"] for r in spark.table(env.table(LEDGER)).groupBy("kind").count().collect()}
    current = bars(spark, env)
    seen = current.agg(F.count("*").alias("seconds"), F.countDistinct("trade_date").alias("dates")).first()
    return {
        "tick_files": ledger.get("ticks", 0),
        "tick_files_skipped": sum(ledger.get(k, 0) for k in (NOT_MARKET, NO_TERMS, *IGNORED.values())),
        "tick_lines": spark.table(env.table(TICKS)).count(),
        "ticks_rejected": spark.table(env.table(REJECTED)).count(),
        "bar_seconds": seen["seconds"] or 0,
        "market_trade_dates": seen["dates"] or 0,
    }
