"""Bronze rows to typed, checked fills and NinjaTrader trades.

Exports overlap: a month-to-date export today repeats yesterday's rows. So the
first job here is to keep one version of everything.

A fill has an ID, which makes that easy: the newest load wins (and the later
file name when two arrive together), and a fill whose content changed between
exports is counted.

A row of NinjaTrader's Trades export has no ID, and two rows can be identical
and both real. A row is therefore identified by its content plus its number
among identical rows in its own file, which survives any amount of overlap.

Every cast is a try: a value that does not parse becomes NULL and is reported
by a rule. Rows that break a rule stay in the silver table, with the names of
the rules they broke, and are left out of everything built from it.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from .config import Env
from .ingest import BRONZE
from .settings import Settings

FILLS = "silver.fills"
NT_TRADES = "silver.nt_trades"
FILL_CONTENT = ["Instrument", "Action", "Quantity", "Price", "Time", "E/X", "Commission"]
MONTHS = "JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split()


def _raw(name: str) -> Column:
    return F.trim(F.col("record")[name])


def _text(name: str) -> Column:
    return F.coalesce(_raw(name), F.lit(""))


def number(raw: Column) -> Column:
    cleaned = F.regexp_replace(raw, ",", "")
    return F.when(cleaned.rlike(r"^-?\d+(\.\d+)?$"), cleaned.try_cast("decimal(18,6)"))


def money(raw: Column) -> Column:
    """'$2.40', '-$98.60' and '($98.60)' as amounts."""
    cleaned = F.regexp_replace(raw, r"[$,]", "")
    value = number(F.regexp_replace(cleaned, r"[()]", ""))
    return F.when(cleaned.rlike(r"^\(.*\)$"), -value).otherwise(value).cast("decimal(18,4)")


def contract(raw: Column) -> tuple[Column, Column]:
    """'NQ MAR27' or 'NQ 03-27' as (root, '2027-03'). Both NULL when it is neither form."""
    text = F.upper(raw)
    named, numbered = r"^([A-Z0-9]+)\s+([A-Z]{3})(\d{2})$", r"^([A-Z0-9]+)\s+(\d{2})-(\d{2})$"
    month_number = F.create_map(*[x for i, m in enumerate(MONTHS) for x in (F.lit(m), F.lit(f"{i + 1:02d}"))])
    named_month = month_number[F.regexp_extract(text, named, 2)]
    numbered_month = F.regexp_extract(text, numbered, 2)
    month = (
        F.when(text.rlike(named) & named_month.isNotNull(), F.concat(F.lit("20"), F.regexp_extract(text, named, 3), F.lit("-"), named_month))
        .when(text.rlike(numbered) & numbered_month.between("01", "12"), F.concat(F.lit("20"), F.regexp_extract(text, numbered, 3), F.lit("-"), numbered_month))
    )
    root = F.when(text.rlike(named), F.regexp_extract(text, named, 1)).when(text.rlike(numbered), F.regexp_extract(text, numbered, 1))
    return F.when(month.isNotNull(), root), month


def instruments_frame(spark, settings: Settings) -> DataFrame:
    rows = [(i.root, i.tick_size, i.point_value) for i in settings.instruments.values()]
    return spark.createDataFrame(rows, "root STRING, tick_size DECIMAL(18,6), point_value DECIMAL(18,6)")


def trade_date(utc: Column, settings: Settings) -> Column:
    """The exchange's trade date: the date in exchange time, the next day from the roll time on, never a weekend."""
    at = F.from_utc_timestamp(utc, settings.exchange_time_zone)
    rolled = F.date_add(F.to_date(at), F.when(F.hour(at) * 60 + F.minute(at) >= settings.roll_minutes, 1).otherwise(0))
    weekday = F.dayofweek(rolled)  # 1 is Sunday, 7 is Saturday
    return F.date_add(rolled, F.when(weekday == 7, 2).when(weekday == 1, 1).otherwise(0))


def build_fills(spark, env: Env, settings: Settings) -> dict:
    bronze = spark.table(env.table(BRONZE)).where(F.col("kind") == "executions")
    version = Window.partitionBy("account", "execution_id")
    content = F.sha2(F.concat_ws("|", *[_text(n) for n in FILL_CONTENT]), 256)
    newest = (
        bronze.select(_text("Account").alias("account"), _text("ID").alias("execution_id"), content.alias("_content"), "record", "_source_file", "_ingested_at")
        .withColumn("versions", F.size(F.collect_set("_content").over(version)))
        .withColumn("_rank", F.row_number().over(version.orderBy(F.col("_ingested_at").desc(), F.col("_source_file").desc(), F.col("_content"))))
        .where(F.col("_rank") == 1)
    )
    root, month = contract(_raw("Instrument"))
    local = F.try_to_timestamp(_raw("Time"), F.lit(settings.spark_time_format))
    typed = newest.select(
        "account", "execution_id",
        F.upper(_raw("Instrument")).alias("instrument"), root.alias("root"), month.alias("contract_month"),
        _raw("Action").alias("action"), _raw("E/X").alias("effect"),
        number(_raw("Quantity")).alias("_qty"), number(_raw("Price")).alias("price"),
        local.alias("fill_time_local"), F.to_utc_timestamp(local, settings.export_time_zone).alias("fill_time_utc"),
        F.when(_text("Commission") == "", F.lit(0).cast("decimal(18,4)")).otherwise(money(_raw("Commission"))).alias("commission"),
        "versions", "_source_file", "_ingested_at",
    ).join(F.broadcast(instruments_frame(spark, settings)), "root", "left")
    rules = [
        ("account_present", F.col("account") != ""),
        ("id_present", F.col("execution_id") != ""),
        ("time_parses", F.col("fill_time_local").isNotNull()),
        ("instrument_known", F.col("tick_size").isNotNull()),
        ("action_is_buy_or_sell", F.coalesce(F.col("action").isin("Buy", "Sell"), F.lit(False))),
        ("effect_is_entry_or_exit", F.coalesce(F.col("effect").isin("Entry", "Exit"), F.lit(False))),
        ("quantity_above_zero", F.coalesce((F.col("_qty") > 0) & (F.col("_qty") == F.floor("_qty")), F.lit(False))),
        ("price_above_zero", F.coalesce(F.col("price") > 0, F.lit(False))),
        # Only judged when the price and the contract are known, so one bad value is reported once.
        ("price_on_tick", F.coalesce(~(F.col("price") > 0) | (F.col("price") % F.col("tick_size") == 0), F.lit(True))),
        ("commission_is_amount", F.coalesce(F.col("commission") >= 0, F.lit(False))),
    ]
    fills = (
        typed.withColumn("failed_rules", F.array_compact(F.array(*[F.when(~ok, F.lit(name)) for name, ok in rules])))
        .withColumn("qty", F.col("_qty").cast("int"))
        .withColumn("trade_date", trade_date(F.col("fill_time_utc"), settings))
        .drop("_qty")
    )
    fills.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(env.table(FILLS))
    saved = spark.table(env.table(FILLS))
    counts = saved.agg(
        F.count("*").alias("fills"),
        F.sum(F.when(F.size("failed_rules") > 0, 1).otherwise(0)).alias("rejected"),
        F.sum(F.when(F.col("versions") > 1, 1).otherwise(0)).alias("changed"),
    ).first()
    return {"rows": bronze.count(), "fills": counts["fills"] or 0, "rejected": counts["rejected"] or 0, "changed": counts["changed"] or 0}


TRADE_KEY = ["account", "instrument", "side", "qty", "entry_price", "exit_price", "entry_time_local", "exit_time_local"]


def _typed_trades(spark, bronze: DataFrame, settings: Settings) -> DataFrame:
    root, _month = contract(_raw("Instrument"))
    fmt = F.lit(settings.spark_time_format)
    typed = bronze.select(
        _text("Account").alias("account"), F.upper(_raw("Instrument")).alias("instrument"), root.alias("root"),
        _raw("Market pos.").alias("side"), number(_raw("Qty")).alias("_qty"),
        number(_raw("Entry price")).alias("entry_price"), number(_raw("Exit price")).alias("exit_price"),
        F.try_to_timestamp(_raw("Entry time"), fmt).alias("entry_time_local"), F.try_to_timestamp(_raw("Exit time"), fmt).alias("exit_time_local"),
        money(_raw("Profit")).alias("profit"), money(_raw("Commission")).alias("commission"),
        money(_raw("MAE")).alias("mae"), money(_raw("MFE")).alias("mfe"),
        "_source_file", "_ingested_at",
    ).join(F.broadcast(instruments_frame(spark, settings)), "root", "left")
    usable = F.coalesce(
        (F.col("account") != "") & F.col("tick_size").isNotNull() & F.col("side").isin("Long", "Short") & (F.col("_qty") > 0)
        & F.col("entry_time_local").isNotNull() & F.col("exit_time_local").isNotNull()
        & (F.col("entry_price") % F.col("tick_size") == 0) & (F.col("exit_price") % F.col("tick_size") == 0)
        & F.col("profit").isNotNull() & F.col("commission").isNotNull(),
        F.lit(False),
    )
    return typed.withColumn("usable", usable).withColumn("qty", F.col("_qty").cast("int")).drop("_qty")


def trade_checks(spark, bronze: DataFrame, settings: Settings) -> dict:
    """Counts over every Trades row as exported: how many cannot be used, and whether MAE and MFE say anything.

    NinjaTrader fills MAE and MFE from price history. With none loaded it writes the size of the
    result into both, which says nothing about how far the trade went against you.
    """
    stats = _typed_trades(spark, bronze, settings).agg(
        F.count("*").alias("rows"),
        F.sum(F.when(~F.col("usable"), 1).otherwise(0)).alias("rejected"),
        F.sum(F.when(F.col("mae").isNotNull() & F.col("mfe").isNotNull(), 1).otherwise(0)).alias("excursion_rows"),
        F.sum(F.when(F.col("mae") == F.col("mfe"), 1).otherwise(0)).alias("excursion_same"),
    ).first()
    return {k: stats[k] or 0 for k in ("rows", "rejected", "excursion_rows", "excursion_same")}


def build_nt_trades(spark, env: Env, settings: Settings) -> dict:
    bronze = spark.table(env.table(BRONZE)).where(F.col("kind") == "trades")
    in_file = Window.partitionBy("_source_file", *TRADE_KEY).orderBy("profit", "commission")
    across = Window.partitionBy(*TRADE_KEY, "copy").orderBy(F.col("_ingested_at").desc(), F.col("_source_file").desc())
    trades = (
        _typed_trades(spark, bronze, settings).where("usable")
        .withColumn("copy", F.row_number().over(in_file))
        .withColumn("_rank", F.row_number().over(across))
        .where(F.col("_rank") == 1)
        .select(*TRADE_KEY, "copy", "root", "profit", "commission", "mae", "mfe", "_source_file", "_ingested_at")
    )
    trades.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(env.table(NT_TRADES))
    return {"trades": spark.table(env.table(NT_TRADES)).count()}
