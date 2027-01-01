"""Fills to lots, positions, decisions and account balances, in sets.

Nothing here loops over fills and nothing is a Python function run per row.
Each step is a window over an account's fills in time order, or one join.

How an account's book is kept (the `book` function):

  1. Entries add contracts and exits remove them, so a running total of signed
     quantity is the position, as long as the data starts from flat.
  2. It does not always start from flat. An export that begins in the middle
     of a position opens with an exit that has no entry behind it, and the
     running total goes below zero. The lowest the total has ever been, when
     that is below zero, is exactly the number of exit contracts with nothing
     to close. Adding that back gives the true position:

         position = running total - min(0, lowest running total so far)

     and the amount by which the lowest point drops on a fill is the part of
     that fill that has nothing to close. (This is how a queue that cannot go
     below empty is written without a loop.)
  3. Number every entry contract 1, 2, 3 ... in time order, and every exit
     contract that closes something the same way. First in first out means
     entry contract n is closed by exit contract n. So an entry fill covers a
     range of numbers, an exit fill covers a range, and each overlap between
     an entry's range and an exit's range is one lot.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from .config import Env
from .settings import Settings, alias, minutes
from .silver import FILLS, NT_TRADES, TRADE_KEY

BOOK = "silver.book"
LOTS = "gold.lots"
UNMATCHED = "gold.unmatched_exits"
ALL_POSITIONS = "silver.positions"  # every account, including those left out of the results
POSITIONS = "gold.positions"
DECISIONS = "gold.decisions"
ACCOUNTS = "gold.accounts"
ACCOUNT_DAYS = "gold.account_days"
COMPARISON = "ops.comparison"
ACCOUNT_STATUS = "ops.account_status"
DEFAULT_COOL_OFF = 60


def _in_order(time: str = "fill_time_utc", id_: str = "execution_id") -> list[Column]:
    # Time, then the execution ID as a number: NinjaTrader's times stop at the second.
    return [F.col(time), F.length(id_), F.col(id_)]


def _save(df: DataFrame, spark, env: Env, name: str) -> DataFrame:
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(env.table(name))
    return spark.table(env.table(name))


# --------------------------------------------------------------------------- the book


def book(fills: DataFrame) -> DataFrame:
    """Usable fills with the position after each one and the contract numbers each one covers."""
    in_book = Window.partitionBy("account", "instrument").orderBy(*_in_order())
    so_far = in_book.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    is_entry = F.col("effect") == "Entry"
    return (
        fills.withColumn("running_total", F.sum(F.when(is_entry, F.col("qty")).otherwise(-F.col("qty"))).over(so_far))
        .withColumn("shortfall", -F.least(F.lit(0), F.min("running_total").over(so_far)))
        .withColumn("unmatched_qty", F.col("shortfall") - F.coalesce(F.lag("shortfall").over(in_book), F.lit(0)))
        .withColumn("opening_qty", F.when(is_entry, F.col("qty")).otherwise(0))
        .withColumn("closing_qty", F.when(is_entry, 0).otherwise(F.col("qty") - F.col("unmatched_qty")))
        .withColumn("open_after", F.col("running_total") + F.col("shortfall"))
        .withColumn("entry_to", F.sum("opening_qty").over(so_far))
        .withColumn("entry_from", F.col("entry_to") - F.col("opening_qty"))
        .withColumn("exit_to", F.sum("closing_qty").over(so_far))
        .withColumn("exit_from", F.col("exit_to") - F.col("closing_qty"))
    )


def lots(book_: DataFrame) -> DataFrame:
    """One row for every (entry fill, exit fill) pair that share contracts, first in first out."""
    entries = book_.where("opening_qty > 0").select(
        "account", "instrument", "root", "point_value", F.col("action").alias("entry_action"),
        F.col("execution_id").alias("entry_execution_id"), F.col("price").alias("entry_price"),
        F.col("fill_time_utc").alias("entry_time_utc"), F.col("fill_time_local").alias("entry_time_local"),
        F.col("commission").alias("entry_commission"), F.col("qty").alias("entry_fill_qty"), "entry_from", "entry_to",
    )
    exits = book_.where("closing_qty > 0").select(
        F.col("account").alias("x_account"), F.col("instrument").alias("x_instrument"),
        F.col("execution_id").alias("exit_execution_id"), F.col("price").alias("exit_price"),
        F.col("fill_time_utc").alias("exit_time_utc"), F.col("fill_time_local").alias("exit_time_local"), F.col("trade_date"),
        F.col("commission").alias("exit_commission"), F.col("qty").alias("exit_fill_qty"), "exit_from", "exit_to",
    )
    overlap = (
        (F.col("account") == F.col("x_account")) & (F.col("instrument") == F.col("x_instrument"))
        & (F.col("entry_from") < F.col("exit_to")) & (F.col("exit_from") < F.col("entry_to"))
    )
    qty = F.least("entry_to", "exit_to") - F.greatest("entry_from", "exit_from")
    sign = F.when(F.col("entry_action") == "Buy", 1).otherwise(-1)
    return (
        entries.join(exits, overlap)
        .withColumn("qty", qty.cast("int"))
        .withColumn("side", F.when(F.col("entry_action") == "Buy", "Long").otherwise("Short"))
        .withColumn("points", (F.col("exit_price") - F.col("entry_price")) * sign)
        .withColumn("gross", (F.col("points") * F.col("qty") * F.col("point_value")).cast("decimal(18,4)"))
        .withColumn(
            "commission",
            (F.col("entry_commission") * F.col("qty") / F.col("entry_fill_qty") + F.col("exit_commission") * F.col("qty") / F.col("exit_fill_qty")).cast("decimal(18,6)"),
        )
        .withColumn("net", (F.col("gross") - F.col("commission")).cast("decimal(18,6)"))
        .select(
            "account", "instrument", "root", "side", "qty", "entry_execution_id", "exit_execution_id", "entry_price", "exit_price",
            "entry_time_utc", "exit_time_utc", "entry_time_local", "exit_time_local", "trade_date", "points", "gross", "commission", "net",
        )
    )


def positions(book_: DataFrame, settings: Settings) -> DataFrame:
    """Everything in one account and instrument from flat back to flat, as one row."""
    moving = book_.where("opening_qty + closing_qty > 0")  # an exit with nothing to close belongs to no position
    in_book = Window.partitionBy("account", "instrument").orderBy(*_in_order())
    before = in_book.rowsBetween(Window.unboundedPreceding, -1)
    went_flat = F.when(F.col("open_after") == 0, 1).otherwise(0)
    numbered = moving.withColumn("position_number", F.coalesce(F.sum(went_flat).over(before), F.lit(0)))
    order = F.struct(*_in_order())
    is_entry, is_exit = F.col("opening_qty") > 0, F.col("closing_qty") > 0
    grouped = numbered.groupBy("account", "instrument", "position_number").agg(
        F.first("root").alias("root"), F.first("contract_month").alias("contract_month"), F.first("tick_size").alias("tick_size"), F.first("point_value").alias("point_value"),
        F.min_by("execution_id", order).alias("first_execution_id"),
        F.min_by("action", order).alias("_first_action"),
        F.min("fill_time_utc").alias("opened_utc"), F.min("fill_time_local").alias("opened_local"),
        F.max(F.when(is_exit, F.col("fill_time_utc"))).alias("_last_exit_utc"),
        F.min_by("trade_date", order).alias("opened_trade_date"), F.max_by("trade_date", order).alias("_last_trade_date"),
        F.max_by("open_after", order).alias("open_qty"),
        F.max("open_after").cast("int").alias("peak_contracts"),
        F.sum("opening_qty").cast("int").alias("contracts"), F.sum("closing_qty").cast("int").alias("closed_contracts"),
        F.sum(F.col("opening_qty") * F.col("price")).alias("_entry_value"), F.sum(F.col("closing_qty") * F.col("price")).alias("_exit_value"),
        F.sum(F.when(is_entry, F.col("commission")).otherwise(F.col("commission") * F.col("closing_qty") / F.col("qty"))).cast("decimal(18,6)").alias("commission"),
        F.sum(F.when(is_entry, 1).otherwise(0)).cast("int").alias("entry_fills"), F.sum(F.when(is_exit, 1).otherwise(0)).cast("int").alias("exit_fills"),
        F.collect_set(F.when(is_entry, F.col("action"))).alias("_entry_actions"), F.collect_set(F.when(is_exit, F.col("action"))).alias("_exit_actions"),
    )
    closed = F.col("open_qty") == 0
    sign = F.when(F.col("_first_action") == "Buy", 1).otherwise(-1)
    at = F.from_utc_timestamp(F.col("opened_utc"), settings.regular_session["time_zone"])
    clock = F.hour(at) * 60 + F.minute(at)
    regular = (clock >= minutes(settings.regular_session["start"])) & (clock < minutes(settings.regular_session["end"])) & F.dayofweek(at).between(2, 6)
    ticks = ((F.col("_exit_value") - F.col("_entry_value")) * sign / (F.col("contracts") * F.col("tick_size"))).cast("decimal(28,10)")
    out = (
        grouped.withColumn("side", F.when(sign == 1, "Long").otherwise("Short"))
        .withColumn("status", F.when(closed, "closed").otherwise("open"))
        .withColumn("mixed_sides", (F.size("_entry_actions") > 1) | F.arrays_overlap("_entry_actions", "_exit_actions"))
        .withColumn("avg_entry", (F.col("_entry_value") / F.col("contracts")).cast("decimal(28,10)"))
        .withColumn("avg_exit", F.when(F.col("closed_contracts") > 0, (F.col("_exit_value") / F.col("closed_contracts")).cast("decimal(28,10)")))
        .withColumn("gross", F.when(closed, ((F.col("_exit_value") - F.col("_entry_value")) * sign * F.col("point_value")).cast("decimal(18,4)")).otherwise(F.lit(0).cast("decimal(18,4)")))
        .withColumn("net", F.when(closed, (F.col("gross") - F.col("commission")).cast("decimal(18,6)")).otherwise(F.lit(0).cast("decimal(18,6)")))
        .withColumn("ticks", F.when(closed, ticks))
        .withColumn("closed_utc", F.when(closed, F.col("_last_exit_utc")))
        .withColumn("seconds_held", F.when(closed, F.col("_last_exit_utc").cast("long") - F.col("opened_utc").cast("long")))
        .withColumn("trade_date", F.when(closed, F.col("_last_trade_date")).otherwise(F.col("opened_trade_date")))
        .withColumn("session", F.when(regular, "regular").otherwise("overnight"))
        .withColumn("half_hour", F.format_string("%02d:%02d", F.hour(at), F.when(F.minute(at) < 30, 0).otherwise(30)))
        .withColumn("exit_kind", F.when(closed, exit_kind(F.col("ticks"), settings.playbook)))
    )
    return out.drop(*[c for c in out.columns if c.startswith("_")], "position_number", "tick_size", "point_value")


def exit_kind(ticks: Column, plan: dict) -> Column:
    """Where a position ended relative to the plan, judged from prices alone."""
    target, stop = plan.get("target_ticks"), plan.get("stop_ticks")
    kind = F.when(ticks == 0, "scratch")
    if target is None:
        kind = kind.when(ticks > 0, "win")
    else:
        reach = float(target) - float(plan.get("target_tolerance_ticks", 0))
        kind = kind.when(ticks >= F.lit(reach), "target").when(ticks > 0, "before_target")
    if stop is None:
        return kind.otherwise("loss")
    limit = float(stop) + float(plan.get("stop_slippage_ticks", 0))
    return kind.when(-ticks < F.lit(float(stop)), "before_stop").when(-ticks <= F.lit(limit), "stop").otherwise("past_stop")


# --------------------------------------------------------------------------- NinjaTrader comparison


def comparison(lots_: DataFrame, nt_trades: DataFrame) -> DataFrame:
    """The journal's lots beside NinjaTrader's trades, one row per distinct trade."""
    mine = lots_.select(
        "account", "instrument", "side", "qty", "entry_price", "exit_price", "entry_time_local", "exit_time_local", "net", "commission",
    ).groupBy(*TRADE_KEY).agg(F.count("*").alias("journal_count"), F.sum("net").alias("journal_net"), F.sum("commission").alias("journal_commission"))
    theirs = nt_trades.groupBy(*TRADE_KEY).agg(
        F.count("*").alias("ninjatrader_count"), F.sum("profit").alias("ninjatrader_profit"), F.sum("commission").alias("ninjatrader_commission")
    )
    both = mine.join(theirs, [mine[k].eqNullSafe(theirs[k]) for k in TRADE_KEY], "full_outer")
    keys = [F.coalesce(mine[k], theirs[k]).alias(k) for k in TRADE_KEY]
    same = (
        (F.col("journal_count") == F.col("ninjatrader_count"))
        & (F.abs(F.col("journal_net") - F.col("ninjatrader_profit")) < 0.005)
        & (F.abs(F.col("journal_commission") - F.col("ninjatrader_commission")) < 0.005)
    )
    verdict = (
        F.when(F.col("journal_count").isNull(), "only_in_ninjatrader")
        .when(F.col("ninjatrader_count").isNull(), "only_in_journal")
        .when(same, "matching")
        .otherwise("differing")
    )
    trades = F.when(verdict == "differing", F.greatest("journal_count", "ninjatrader_count")).otherwise(F.coalesce("journal_count", "ninjatrader_count"))
    return both.select(
        *keys, "journal_count", "ninjatrader_count", "journal_net", "ninjatrader_profit", "journal_commission", "ninjatrader_commission",
        verdict.alias("verdict"), trades.alias("trades"),
    )


def account_status(spark, comparison_: DataFrame, lots_: DataFrame, fills: DataFrame, unmatched: DataFrame, nt_trades: DataFrame) -> DataFrame:
    """Each account's verdict.

    reconciled    every trade is the same on both sides
    held          there are differences and a known cause (a rejected fill or an exit with no entry): left out of the results
    unexplained   there are differences and no known cause: left out of the results, and the run fails
    not_compared  NinjaTrader's Trades export has nothing for this account
    """
    pivot = comparison_.groupBy("account").agg(
        *[F.sum(F.when(F.col("verdict") == v, F.col("trades")).otherwise(0)).alias(v) for v in ("matching", "differing", "only_in_journal", "only_in_ninjatrader")]
    )
    rejected = fills.where("size(failed_rules) > 0 AND account <> ''").groupBy("account").agg(F.count("*").alias("rejected_fills"))
    orphaned = unmatched.groupBy("account").agg(F.sum("unmatched_qty").alias("unmatched_contracts"))
    in_nt = nt_trades.select("account").distinct().withColumn("in_ninjatrader", F.lit(True))
    accounts = lots_.select("account").union(pivot.select("account")).union(rejected.select("account")).union(orphaned.select("account")).distinct()
    joined = accounts.join(pivot, "account", "left").join(rejected, "account", "left").join(orphaned, "account", "left").join(in_nt, "account", "left").fillna(
        0, ["matching", "differing", "only_in_journal", "only_in_ninjatrader", "rejected_fills", "unmatched_contracts"]
    )
    differences = F.col("differing") + F.col("only_in_journal") + F.col("only_in_ninjatrader")
    excused = (F.col("rejected_fills") > 0) | (F.col("unmatched_contracts") > 0)
    status = (
        F.when(F.col("in_ninjatrader").isNull(), F.when(F.col("rejected_fills") > 0, "held").otherwise("not_compared"))
        .when(differences == 0, "reconciled")
        .when(excused, "held")
        .otherwise("unexplained")
    )
    return joined.withColumn("status", status).withColumn("counted", ~F.col("status").isin("held", "unexplained")).drop("in_ninjatrader")


# --------------------------------------------------------------------------- what came before, and the plan


def annotate(positions_: DataFrame, settings: Settings) -> DataFrame:
    """For each counted position: what came before it in its account, its number in the day, and the plan rules it broke."""
    plan = settings.playbook
    cool_off = int(plan.get("cool_off_seconds_after_loss", DEFAULT_COOL_OFF))
    in_account = Window.partitionBy("account").orderBy(*_in_order("opened_utc", "first_execution_id"))
    in_day = Window.partitionBy("account", "opened_trade_date").orderBy(*_in_order("opened_utc", "first_execution_id"))
    previous = lambda c: F.lag(c).over(in_account)  # noqa: E731
    gap = F.col("opened_utc").cast("long") - previous("closed_utc").cast("long")
    first = previous("status").isNull() | (previous("status") != "closed") | (previous("trade_date") != F.col("opened_trade_date"))
    after = (
        F.when(first, "first of the day")
        .when(previous("net") >= 0, "after a win")
        .when(gap < cool_off, "after a loss, re-entered fast")
        .otherwise("after a loss, waited")
    )
    out = positions_.withColumn("after", after).withColumn("number_in_day", F.row_number().over(in_day))
    broken = []
    if "max_contracts" in plan:
        broken.append(F.when(F.col("peak_contracts") > int(plan["max_contracts"]), F.lit("size_within_plan")))
    if "entry_window" in plan:
        window = plan["entry_window"]
        at = F.from_utc_timestamp(F.col("opened_utc"), window["time_zone"])
        clock = F.hour(at) * 60 + F.minute(at)
        broken.append(F.when(~((clock >= minutes(window["start"])) & (clock < minutes(window["end"]))), F.lit("entry_in_window")))
    if "cool_off_seconds_after_loss" in plan:
        broken.append(F.when(F.col("after") == "after a loss, re-entered fast", F.lit("cool_off_after_loss")))
    if "max_positions_per_day" in plan:
        broken.append(F.when(F.col("number_in_day") > int(plan["max_positions_per_day"]), F.lit("max_positions_per_day")))
    broken.append(F.when(F.col("exit_kind") == "past_stop", F.lit("loss_within_stop")))
    return out.withColumn("broken_rules", F.array_compact(F.array(*broken)))


def tag_decisions(positions_: DataFrame, settings: Settings) -> DataFrame:
    """Give every position the decision it belongs to.

    Sort the positions of one instrument and direction by the time they opened.
    A gap longer than the copy window starts a new group. Inside a group an
    account's first position goes with the other accounts' first positions, its
    second with their second, so one account is never counted twice in one
    decision. A decision is named after its leader: the position that opened first.
    """
    by_opening = Window.partitionBy("instrument", "side").orderBy(F.col("opened_utc"), F.col("account"), F.length("first_execution_id"), F.col("first_execution_id"))
    gap = F.col("opened_utc").cast("long") - F.lag("opened_utc").over(by_opening).cast("long")
    starts_group = F.when(gap.isNull() | (gap > settings.copy_window_seconds), 1).otherwise(0)
    grouped = positions_.withColumn("_group", F.sum(starts_group).over(by_opening.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
    turn = Window.partitionBy("instrument", "side", "_group", "account").orderBy(*_in_order("opened_utc", "first_execution_id"))
    members = Window.partitionBy("instrument", "side", "_group", "_turn")
    return (
        grouped.withColumn("_turn", F.row_number().over(turn))
        .withColumn("decision", F.concat_ws(":", F.min_by("account", _lead()).over(members), F.min_by("first_execution_id", _lead()).over(members)))
        .drop("_group", "_turn")
    )


def _lead() -> Column:
    """What a decision's leader is chosen by: the position that opened first. A function, because a column needs a running session."""
    return F.struct(F.col("opened_utc"), F.length("first_execution_id"), F.col("first_execution_id"), F.col("account"))


def decision_table(tagged: DataFrame) -> DataFrame:
    """One row per decision: what its leader did, and the money across every account it was copied to."""
    leader = lambda c: F.min_by(c, _lead())  # noqa: E731
    all_closed = F.min(F.when(F.col("status") == "closed", 1).otherwise(0)) == 1
    return tagged.groupBy("decision").agg(
        leader("instrument").alias("instrument"), leader("root").alias("root"), leader("contract_month").alias("contract_month"), leader("side").alias("side"),
        F.when(all_closed, "closed").otherwise("open").alias("status"),
        leader("account").alias("leader_account"), leader("first_execution_id").alias("leader_first_execution_id"),
        leader("avg_entry").alias("leader_avg_entry"), leader("net").alias("leader_net"), leader("ticks").alias("leader_ticks"),
        leader("opened_trade_date").alias("opened_trade_date"),
        leader("opened_utc").alias("opened_utc"), leader("opened_local").alias("opened_local"),
        F.when(all_closed, F.max("closed_utc")).alias("closed_utc"),
        leader("trade_date").alias("trade_date"), leader("session").alias("session"), leader("half_hour").alias("half_hour"),
        F.count("*").cast("int").alias("accounts"), F.sum("contracts").cast("int").alias("contracts"),
        F.sum("gross").alias("gross"), F.sum("commission").alias("commission"), F.sum("net").alias("net"),
        F.when(all_closed, (F.sum(F.col("ticks") * F.col("contracts")) / F.sum("contracts")).cast("decimal(28,10)")).alias("ticks"),
        leader("exit_kind").alias("exit_kind"), leader("after").alias("after"), leader("seconds_held").alias("seconds_held"),
        (F.max("avg_entry") - F.min("avg_entry")).alias("_entry_spread"),
        F.array_sort(F.array_distinct(F.flatten(F.collect_list("broken_rules")))).alias("broken_rules"),
    )


def with_entry_spread(decisions_: DataFrame, instruments: DataFrame) -> DataFrame:
    in_day = Window.partitionBy("trade_date").orderBy("opened_utc", "decision")
    return (
        decisions_.join(F.broadcast(instruments.select("root", "tick_size")), "root", "left")
        .withColumn("entry_spread_ticks", (F.col("_entry_spread") / F.col("tick_size")).cast("decimal(28,10)"))
        .withColumn("number_in_day", F.row_number().over(in_day))
        .drop("_entry_spread", "tick_size")
    )


# --------------------------------------------------------------------------- accounts


def rules_frame(spark, settings: Settings) -> DataFrame:
    rows = [
        (account, *[None if rules.get(k) is None else float(rules[k]) for k in ("starting_balance", "trailing_drawdown", "daily_loss_limit")])
        for account, rules in settings.accounts.items()
    ]
    return spark.createDataFrame(rows, "account STRING, starting_balance DOUBLE, trailing_drawdown DOUBLE, daily_loss_limit DOUBLE")


def accounts(spark, positions_: DataFrame, settings: Settings) -> tuple[DataFrame, DataFrame]:
    """(one row per account and trade date, one row per account): the closed-trade balance through time."""
    closed = positions_.where("status = 'closed'").join(F.broadcast(rules_frame(spark, settings)), "account", "left")
    for rule in ("starting_balance", "trailing_drawdown", "daily_loss_limit"):  # an account's own line first, then the line for every account
        for_all = settings.every_account.get(rule)
        closed = closed.withColumn(rule, F.coalesce(F.col(rule), F.lit(None if for_all is None else float(for_all)).cast("double")))
    start = F.coalesce(F.col("starting_balance"), F.lit(0.0)).cast("decimal(18,6)")
    through_time = Window.partitionBy("account").orderBy(*_in_order("closed_utc", "first_execution_id")).rowsBetween(Window.unboundedPreceding, Window.currentRow)
    running = (
        closed.withColumn("balance", start + F.sum("net").over(through_time))
        .withColumn("high", F.greatest(start, F.max("balance").over(through_time)))
        .withColumn("fall", F.col("high") - F.col("balance"))
    )
    days = running.groupBy("account", "trade_date").agg(
        F.count("*").alias("positions"), F.sum("net").alias("net"), F.sum("commission").alias("commission"),
        F.max_by("balance", F.struct(*_in_order("closed_utc", "first_execution_id"))).alias("closing_balance"), F.max("fall").alias("deepest_fall"),
    )
    daily = days.groupBy("account").agg(F.count("*").alias("days"), F.min("net").alias("worst_day"))
    summary = (
        running.groupBy("account").agg(
            F.count("*").alias("positions"), F.sum("net").alias("net"), F.sum("commission").alias("commission"),
            (F.max("high") - F.first(start)).alias("peak"), F.max("fall").alias("deepest_fall"),
            F.first("trailing_drawdown").alias("trailing_drawdown"), F.first("daily_loss_limit").alias("daily_loss_limit"),
        )
        .join(daily, "account")
        .withColumn(
            "breaches",
            F.array_compact(F.array(
                F.when(F.col("deepest_fall") >= F.col("trailing_drawdown"), F.lit("trailing_drawdown")),
                F.when(-F.col("worst_day") >= F.col("daily_loss_limit"), F.lit("daily_loss_limit")),
            )),
        )
    )
    return days, summary


# --------------------------------------------------------------------------- the whole gold layer


def build(spark, env: Env, settings: Settings) -> dict:
    """Rebuild every table from the silver fills. Each step is saved before the next reads it, which keeps every query small."""
    from .silver import instruments_frame  # a frame, not a calculation

    fills = spark.table(env.table(FILLS))
    usable = fills.where("size(failed_rules) = 0")
    kept = _save(book(usable), spark, env, BOOK)
    lots_ = _save(lots(kept), spark, env, LOTS)
    unmatched = _save(
        kept.where("unmatched_qty > 0").select("account", "instrument", "execution_id", "fill_time_local", "qty", F.col("unmatched_qty").cast("int").alias("unmatched_qty")),
        spark, env, UNMATCHED,
    )
    nt_trades = spark.table(env.table(NT_TRADES))
    compared = _save(comparison(lots_, nt_trades), spark, env, COMPARISON)
    status = _save(account_status(spark, compared, lots_, fills, unmatched, nt_trades), spark, env, ACCOUNT_STATUS)
    measured = positions(kept, settings).join(F.broadcast(status.select("account", "counted")), "account", "left")
    measured = _save(measured.withColumn("counted", F.coalesce("counted", F.lit(True))), spark, env, ALL_POSITIONS)
    tagged = _save(tag_decisions(annotate(measured.where("counted"), settings), settings), spark, env, POSITIONS)
    _save(with_entry_spread(decision_table(tagged), instruments_frame(spark, settings)), spark, env, DECISIONS)
    days, summary = accounts(spark, spark.table(env.table(POSITIONS)), settings)
    _save(days, spark, env, ACCOUNT_DAYS)
    _save(summary, spark, env, ACCOUNTS)
    return {name: spark.table(env.table(name)).count() for name in (LOTS, UNMATCHED, POSITIONS, DECISIONS)}


__all__ = ["alias", "build"]
