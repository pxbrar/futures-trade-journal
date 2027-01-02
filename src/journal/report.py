"""The facts a report needs, read back from the tables and views the Spark job wrote.

Every number here is an aggregate computed by Spark, in PySpark or in the SQL
views under sql/. Nothing is imported from reference.py or reference_market.py:
the two calculations only meet in text.py, which prints them.
"""
from __future__ import annotations

from decimal import Decimal

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from . import analysis, gold, ingest, market, silver, stats
from .config import Env
from .settings import Settings, alias

ZERO = Decimal("0")
RULE_ORDER = ["as traded", "max_decisions_per_day", "stop_after_consecutive_losses", "stop_after_daily_loss"]
EMPTY = {
    "count": 0, "wins": 0, "losses": 0, "flat": 0, "net": ZERO, "largest_win": ZERO, "largest_loss": ZERO, "longest_losing_run": 0,
    "win_rate": None, "average_win": None, "average_loss": None, "payoff": None, "expectancy": None, "profit_factor": None, "breakeven_win_rate": None,
    "win_rate_low": None, "win_rate_high": None,
}


def _dec(value) -> Decimal | None:
    return None if value is None else value if isinstance(value, Decimal) else Decimal(str(value))


def _interval(wins: int, n: int) -> tuple[float | None, float | None]:
    """The 95% Wilson interval for a win rate."""
    if not n:
        return None, None
    z, p = 1.959963984540054, wins / n
    centre = (p + z * z / (2 * n)) / (1 + z * z / n)
    half = z * ((p * (1 - p) / n + z * z / (4 * n * n)) ** 0.5) / (1 + z * z / n)
    return centre - half, centre + half


def performance(df: DataFrame, order: list[Column]) -> dict:
    """Headline numbers for rows that have a `net`, in PySpark. (The same numbers by decision come from SQL: sql/30_breakdowns.sql.)"""
    df = df.withColumn("_all", F.lit("all"))
    won, lost = F.col("net") > 0, F.col("net") < 0
    in_time = Window.partitionBy("_all").orderBy(*order).rowsBetween(Window.unboundedPreceding, Window.currentRow)
    # A run of losses is a stretch with no result at or above zero inside it: number the stretches, then measure them.
    stretches = df.withColumn("_stretch", F.sum(F.when(lost, 0).otherwise(1)).over(in_time)).where(lost)
    longest = stretches.groupBy("_all", "_stretch").agg(F.count("*").alias("_length")).groupBy("_all").agg(F.max("_length").alias("longest_losing_run"))
    totals = df.groupBy("_all").agg(
        F.count("*").alias("count"), F.sum(F.when(won, 1).otherwise(0)).alias("wins"), F.sum(F.when(lost, 1).otherwise(0)).alias("losses"),
        F.sum("net").alias("net"), F.max(F.when(won, F.col("net"))).alias("largest_win"), F.min(F.when(lost, F.col("net"))).alias("largest_loss"),
        F.avg(F.when(won, F.col("net"))).alias("average_win"), (-F.avg(F.when(lost, F.col("net")))).alias("average_loss"),
        F.sum(F.when(won, F.col("net"))).alias("_won"), (-F.sum(F.when(lost, F.col("net")))).alias("_lost"),
    )
    count = F.col("count").cast("decimal(18,0)")
    r = (
        totals.join(longest, "_all", "left")
        .withColumn("win_rate", F.col("wins").cast("decimal(18,0)") / count)
        .withColumn("expectancy", F.col("net") / count)
        .withColumn("payoff", F.col("average_win") / F.col("average_loss"))
        .withColumn("profit_factor", F.col("_won") / F.col("_lost"))
        .withColumn("breakeven_win_rate", F.col("average_loss") / (F.col("average_win") + F.col("average_loss")))
        .first()
    )
    if r is None:
        return dict(EMPTY)
    low, high = _interval(r["wins"], r["count"])
    return {
        "count": r["count"], "wins": r["wins"], "losses": r["losses"], "flat": r["count"] - r["wins"] - r["losses"],
        "net": _dec(r["net"]), "largest_win": _dec(r["largest_win"]) or ZERO, "largest_loss": _dec(r["largest_loss"]) or ZERO,
        "longest_losing_run": r["longest_losing_run"] or 0, "win_rate": _dec(r["win_rate"]), "average_win": _dec(r["average_win"]),
        "average_loss": _dec(r["average_loss"]), "payoff": _dec(r["payoff"]), "expectancy": _dec(r["expectancy"]),
        "profit_factor": _dec(r["profit_factor"]), "breakeven_win_rate": _dec(r["breakeven_win_rate"]), "win_rate_low": low, "win_rate_high": high,
    }


def breakdowns(spark, env: Env) -> dict[str, list[dict]]:
    """Every breakdown of the results, from the SQL view, as {breakdown: rows in group order}."""
    out: dict[str, list[dict]] = {}
    for r in spark.table(env.table("marts.breakdowns")).collect():
        out.setdefault(r["breakdown"], []).append({
            "group": r["grp"], "count": r["decisions"], "wins": r["wins"], "losses": r["losses"], "flat": r["flat"], "net": _dec(r["net"]),
            "largest_win": _dec(r["largest_win"]) or ZERO, "largest_loss": _dec(r["largest_loss"]) or ZERO, "longest_losing_run": r["longest_losing_run"],
            "win_rate": _dec(r["win_rate"]), "average_win": _dec(r["average_win"]), "average_loss": _dec(r["average_loss"]), "payoff": _dec(r["payoff"]),
            "expectancy": _dec(r["expectancy"]), "profit_factor": _dec(r["profit_factor"]), "breakeven_win_rate": _dec(r["breakeven_win_rate"]),
            "win_rate_low": r["win_rate_low"], "win_rate_high": r["win_rate_high"],
        })
    return {name: sorted(rows, key=lambda r: str(r["group"])) for name, rows in out.items()}


def rules_checked(settings: Settings) -> list[str]:
    plan, names = settings.playbook, []
    for line, rule in (("max_contracts", "size_within_plan"), ("entry_window", "entry_in_window"), ("cool_off_seconds_after_loss", "cool_off_after_loss"),
                       ("max_positions_per_day", "max_positions_per_day"), ("stop_ticks", "loss_within_stop")):
        if line in plan:
            names.append(rule)
    return names


def busiest_contract(closed_positions: DataFrame) -> tuple[str, Decimal] | None:
    """The contract traded most, and what one contract of it costs in commission for a round trip."""
    r = closed_positions.groupBy("root").agg(F.sum("contracts").alias("contracts"), F.sum("commission").alias("commission")).orderBy(F.desc("contracts"), "root").first()
    return (r["root"], _dec(r["commission"]) / r["contracts"]) if r else None


def plan_breakeven(busiest: tuple[str, Decimal] | None, settings: Settings) -> dict | None:
    plan = settings.playbook
    if "target_ticks" not in plan or "stop_ticks" not in plan:
        return None
    target, stop = Decimal(str(plan["target_ticks"])), Decimal(str(plan["stop_ticks"]))
    out = {"target_ticks": target, "stop_ticks": stop, "before_costs": stop / (stop + target), "after_costs": None, "root": None}
    if busiest:
        tick_value = settings.instruments[busiest[0]].tick_value
        out.update(root=busiest[0], commission_per_contract=busiest[1], after_costs=(stop * tick_value + busiest[1]) / ((stop + target) * tick_value))
    return out


def heat(spark, env: Env, settings: Settings) -> dict:
    """What the excursions say, over the leader position of every closed decision that has market data."""
    bands = [int(b) for b in settings.analysis["excursions"]["heat_bands"]]
    target = settings.playbook.get("target_ticks")
    measured = spark.table(env.table("marts.fact_decision")).where("has_market_data")
    winner, loser = F.col("leader_net") > 0, F.col("leader_net") < 0
    r = measured.agg(
        F.count("*").alias("measured"), F.sum(F.when(winner, 1).otherwise(0)).alias("winners"), F.sum(F.when(loser, 1).otherwise(0)).alias("losers"),
        F.median(F.when(winner, F.col("mae_ticks"))).alias("winner_heat"), F.median(F.when(loser, F.col("mfe_ticks"))).alias("loser_best"),
        F.median(F.when(winner & (F.col("mfe_ticks") > 0), F.col("leader_ticks") / F.col("mfe_ticks"))).alias("captured"),
        *[F.sum(F.when(winner & (F.col("mae_ticks") <= b), 1).otherwise(0)).alias(f"within_{b}") for b in bands],
        (F.sum(F.when(loser & (F.col("mfe_ticks") * 2 >= float(target)), 1).otherwise(0)) if target is not None else F.lit(None)).alias("ahead"),
    ).first()
    return {
        "measured": r["measured"], "winners": r["winners"] or 0, "losers": r["losers"] or 0, "winner_heat_median": _dec(r["winner_heat"]),
        "loser_best_median": _dec(r["loser_best"]), "winner_captured_median": _dec(r["captured"]),
        "winners_within": [{"ticks": b, "winners": r[f"within_{b}"] or 0} for b in bands],
        "losers_ahead_half_target": None if target is None else (r["ahead"] or 0),
    }


def monte_carlo(spark, env: Env, settings: Settings) -> dict | None:
    rule = settings.analysis["monte_carlo"]
    if not spark.catalog.tableExists(env.table(stats.PATHS)) or spark.table(env.table("silver.monte_carlo_nets")).count() == 0:
        return None
    paths = spark.table(env.table(stats.PATHS))
    r = paths.agg(
        F.count("*").alias("paths"), F.percentile("final", [0.05, 0.25, 0.5, 0.75, 0.95]).alias("final"), F.percentile("deepest_fall", [0.5, 0.95]).alias("fall"),
        F.sum(F.when(F.col("final") > 0, 1).otherwise(0)).alias("ahead"),
        F.sum(F.when(F.col("outcome") == "passed", 1).otherwise(0)).alias("passed"), F.sum(F.when(F.col("outcome") == "failed", 1).otherwise(0)).alias("failed"),
    ).first()
    out = {
        "paths": r["paths"], "decisions": int(rule["decisions"]), "drawn_from": spark.table(env.table("silver.monte_carlo_nets")).count(),
        "final": dict(zip((5, 25, 50, 75, 95), r["final"])), "ended_ahead": r["ahead"] / r["paths"], "deepest_fall": dict(zip((50, 95), r["fall"])), "evaluation": None,
    }
    evaluation = rule.get("evaluation") or {}
    if evaluation.get("profit_target") is not None:
        out["evaluation"] = {
            "profit_target": float(evaluation["profit_target"]), "trailing_drawdown": float(evaluation["trailing_drawdown"]),
            "passed": r["passed"] / r["paths"], "failed": r["failed"] / r["paths"], "neither": (r["paths"] - r["passed"] - r["failed"]) / r["paths"],
        }
    return out


def recent(spark, env: Env) -> dict:
    """Recent form, falls from a high and time in a trade, read from the SQL views in sql/70_form.sql."""
    t = lambda name: spark.table(env.table(name))  # noqa: E731
    latest_window = t("marts.form").first()
    form = None if latest_window is None else {
        "window": latest_window["window_size"], "last_decisions": latest_window["last_decisions"], "last_wins": latest_window["last_wins"], "last_net": _dec(latest_window["last_net"]),
        "best_net": _dec(latest_window["best_net"]), "best_ended_at": latest_window["best_ended_at"], "worst_net": _dec(latest_window["worst_net"]), "worst_ended_at": latest_window["worst_ended_at"],
    }
    stretches = [
        {"rank": (r["deepest_rank"], r["longest_rank"]), "first_below": r["first_below"], "lowest_at": r["lowest_at"], "last_below": r["last_below"],
         "decisions_below": r["decisions_below"], "depth": _dec(r["depth"]), "recovered": r["recovered"]}
        for r in t("marts.drawdowns").where("deepest_rank = 1 OR longest_rank = 1").collect()
    ]
    picked = lambda which: next(({k: v for k, v in x.items() if k != "rank"} for x in stretches if x["rank"][which] == 1), None)  # noqa: E731
    latest = t("marts.equity").orderBy(F.col("number").desc()).select("fall_from_high").first()
    drawdowns = {"count": t("marts.drawdowns").count(), "deepest": picked(0), "longest": picked(1), "now_below": _dec(latest["fall_from_high"]) if latest else ZERO}
    hold_times = {
        r["outcome"]: {"decisions": r["decisions"], "quarter_under": r["quarter_under"], "half_under": r["half_under"],
                       "three_quarters_under": r["three_quarters_under"], "longest": r["longest"]}
        for r in t("marts.hold_times").collect()
    }
    return {"form": form, "drawdowns": drawdowns, "hold_times": hold_times}


def facts(spark, env: Env, settings: Settings) -> dict:
    t = lambda name: spark.table(env.table(name))  # noqa: E731
    kinds = {r["kind"]: r["count"] for r in t(ingest.LEDGER).groupBy("kind").count().collect()}
    bronze_rows = {r["kind"]: r["count"] for r in t(ingest.BRONZE).groupBy("kind").count().collect()}
    fills = t(silver.FILLS)
    f = fills.agg(
        F.count("*").alias("keys"), F.sum(F.when(F.size("failed_rules") > 0, 1).otherwise(0)).alias("rejected"),
        F.sum(F.when(F.col("versions") > 1, 1).otherwise(0)).alias("changed"),
    ).first()
    usable = fills.where("size(failed_rules) = 0")
    u = usable.agg(
        F.count("*").alias("fills"), F.countDistinct("account").alias("accounts"),
        # Formatted by Spark: a timestamp collected into Python arrives in the machine's own time zone, not the session's.
        F.date_format(F.min("fill_time_local"), "yyyy-MM-dd HH:mm:ss").alias("first"), F.date_format(F.max("fill_time_local"), "yyyy-MM-dd HH:mm:ss").alias("last"),
        F.countDistinct("trade_date").alias("trade_dates"), F.array_sort(F.collect_set("instrument")).alias("instruments"),
    ).first()
    lots = t(gold.LOTS).agg(F.count("*").alias("lots"), F.sum("net").alias("net")).first()
    trade_checks = silver.trade_checks(spark, t(ingest.BRONZE).where("kind = 'trades'"), settings)
    compare = {r["verdict"]: r["trades"] for r in t(gold.COMPARISON).groupBy("verdict").agg(F.sum("trades").alias("trades")).collect()}
    status = t(gold.ACCOUNT_STATUS).select("account", "status").collect()
    by_status: dict[str, int] = {}
    for r in status:
        by_status[r["status"]] = by_status.get(r["status"], 0) + 1
    positions, decisions = t(gold.POSITIONS), t(gold.DECISIONS)
    closed_positions, closed_decisions = positions.where("status = 'closed'"), decisions.where("status = 'closed'")
    d = closed_decisions.agg(
        F.count("*").alias("decisions"), F.sum(F.when(F.col("accounts") > 1, 1).otherwise(0)).alias("copied"), F.max("accounts").alias("largest"),
        F.median("seconds_held").alias("median_seconds"), F.avg(F.when(F.col("accounts") > 1, F.col("entry_spread_ticks"))).alias("spread"),
    ).first()
    p = closed_positions.agg(F.count("*").alias("positions"), F.sum("gross").alias("gross"), F.sum("commission").alias("commission"), F.sum("contracts").alias("contracts")).first()
    rules = {r["rule"]: r["times"] for r in t("marts.plan_rules").collect()}
    evaluated = {
        r["account"]: {
            "basis": r["basis"], "status": r["status"], "status_on": None if r["status_on"] is None else r["status_on"].isoformat(),
            "made": _dec(r["made"]), "profit_target": _dec(r["profit_target"]), "trailing_drawdown": _dec(r["trailing_drawdown"]),
            "days": r["days"], "min_trading_days": r["min_trading_days"], "room": _dec(r["room"]), "deepest_fall": _dec(r["deepest_fall"]),
            "room_live": _dec(r["room_live"]), "closest_live": _dec(r["closest_live"]), "closest_on": None if r["closest_on"] is None else r["closest_on"].isoformat(),
        }
        for r in t(stats.EVALUATIONS).collect()
    }
    account_rows = []
    for r in t(gold.ACCOUNTS).orderBy("account").collect():
        account_rows.append({
            "account": r["account"], "alias": alias(r["account"]), "positions": r["positions"], "days": r["days"], "net": _dec(r["net"]),
            "commission": _dec(r["commission"]), "peak": _dec(r["peak"]), "deepest_fall": _dec(r["deepest_fall"]), "worst_day": _dec(r["worst_day"]),
            "breaches": list(r["breaches"]), "evaluation": evaluated.get(r["account"]),
        })
    tables = breakdowns(spark, env)
    busiest = busiest_contract(closed_positions)
    verdicts = {r["verdict"]: r["count"] for r in t(analysis.FILL_CHECK).groupBy("verdict").count().collect()}
    hits = t(analysis.REPLAY_HITS).agg(F.count("*").alias("n"), F.avg("leader_ticks").alias("ticks")).first()
    replay_rows = [
        {"target": r["target"], "stop": r["stop"], "decisions": r["decisions"], "targets": r["targets"], "stops": r["stops"], "same_second": r["same_second"],
         "timeouts": r["timeouts"], "win_rate": _dec(r["win_rate"]), "expectancy_ticks": _dec(r["expectancy_ticks"])}
        for r in t(analysis.REPLAY).orderBy("target", "stop").collect()
    ]
    day_rules = [
        {"rule": r["rule"], "value": _dec(r["value"]), "decisions": r["decisions"], "dropped": r["dropped"], "wins": r["wins"], "net": _dec(r["net"]),
         "win_rate": Decimal(r["wins"]) / r["decisions"] if r["decisions"] else None}
        for r in sorted(t(stats.DAY_RULES).collect(), key=lambda r: (RULE_ORDER.index(r["rule"]), r["value"] or 0))
    ]
    return {
        "files": sum(kinds.get(k, 0) for k in ("executions", "trades")),
        "files_skipped": kinds.get(ingest.NOT_AN_EXPORT, 0),
        "fill_rows": bronze_rows.get("executions", 0),
        "fill_repeats": bronze_rows.get("executions", 0) - (f["keys"] or 0),
        "fill_conflicts": f["changed"] or 0,
        "fills": u["fills"] or 0,
        "fills_rejected": f["rejected"] or 0,
        "accounts": u["accounts"] or 0,
        "instruments": list(u["instruments"] or []),
        "first_fill": u["first"],
        "last_fill": u["last"],
        "trade_dates": u["trade_dates"] or 0,
        "lots": lots["lots"] or 0,
        "lots_net": _dec(lots["net"]) or ZERO,
        "unmatched_exits": t(gold.UNMATCHED).count(),
        "open_contracts": t(gold.ALL_POSITIONS).where("status = 'open'").agg(F.sum("open_qty")).first()[0] or 0,
        "nt_rows": bronze_rows.get("trades", 0),
        "nt_trades": t(silver.NT_TRADES).count(),
        "nt_rejected": trade_checks["rejected"],
        "nt_excursion_rows": trade_checks["excursion_rows"],
        "nt_excursion_same": trade_checks["excursion_same"],
        "compare": {k: compare.get(k, 0) for k in ("matching", "differing", "only_in_journal", "only_in_ninjatrader")},
        "account_status": by_status,
        "accounts_left_out": sorted(alias(r["account"]) for r in status if r["status"] in ("held", "unexplained")),
        "unexplained_accounts": sorted(alias(r["account"]) for r in status if r["status"] == "unexplained"),
        "positions": p["positions"] or 0,
        "positions_open": positions.where("status = 'open'").count(),
        "decisions": d["decisions"] or 0,
        "decisions_copied": d["copied"] or 0,
        "largest_copy": d["largest"] or 0,
        "by_decision": {k: v for k, v in (tables.get("all") or [dict(EMPTY)])[0].items() if k != "group"},
        "by_position": performance(closed_positions, [F.col("opened_utc"), F.col("account"), F.col("first_execution_id")]),
        "gross": _dec(p["gross"]) or ZERO,
        "commission": _dec(p["commission"]) or ZERO,
        "contracts": p["contracts"] or 0,
        "plan": plan_breakeven(busiest, settings),
        "plan_name": settings.playbook.get("name"),
        "exit_kinds": tables.get("exit_kind", []),
        "half_hours": tables.get("half_hour", []),
        "sides": tables.get("side", []),
        "sessions": tables.get("session", []),
        "after": tables.get("after", []),
        "dates": tables.get("trade_date", []),
        "copies": tables.get("accounts", []),
        "rules": dict(sorted(rules.items())),
        "rules_checked": rules_checked(settings),
        "account_table": account_rows,
        "median_seconds_held": _dec(d["median_seconds"]),
        "copy_spread_ticks": _dec(d["spread"]),
        **recent(spark, env),
        **market.facts(spark, env),
        "fills_inside": verdicts.get("inside", 0),
        "fills_outside": verdicts.get("outside", 0),
        "fills_no_market": verdicts.get("no_market_data", 0),
        "heat": heat(spark, env, settings),
        "replay": replay_rows,
        "replayed": hits["n"] or 0,
        "as_traded_ticks": _dec(hits["ticks"]),
        "commission_ticks": busiest[1] / settings.instruments[busiest[0]].tick_value if busiest else None,
        "plan_cell": [settings.playbook.get("target_ticks"), settings.playbook.get("stop_ticks")],
        "alignment": tables.get("alignment", []),
        "volatility_bands": tables.get("volatility_band", []),
        "conditions": tables.get("conditions", []),
        "condition_breaches": {r["breach"]: r["times"] for r in sorted(t("marts.entry_conditions").collect(), key=lambda r: r["breach"])},
        "number_in_day": tables.get("number_in_day", []),
        "day_rules": day_rules,
        "monte_carlo": monte_carlo(spark, env, settings),
    }


def decision_rows(spark, env: Env) -> list[dict]:
    """Every closed decision in time order, for the running-total chart."""
    rows = (
        spark.table(env.table(gold.DECISIONS)).where("status = 'closed'").orderBy("opened_utc", "decision")
        .select(F.date_format("opened_local", "yyyy-MM-dd HH:mm:ss").alias("when"), F.col("trade_date").cast("string").alias("trade_date"), "net", "accounts")
        .collect()
    )
    return [{"when": r["when"], "trade_date": r["trade_date"], "net": _dec(r["net"]), "accounts": r["accounts"]} for r in rows]
