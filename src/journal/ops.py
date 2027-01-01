"""The run's own checks, as a table.

Every check has a severity. A failed `fail` check stops the run. A failed
`warn` check is reported and the run goes on. A check with nothing to judge
(no market data loaded, say) is recorded as skipped, so its absence is visible.
The current run's checks replace ops.checks, and every run's are appended to
ops.check_history.
"""
from __future__ import annotations

import datetime as dt

from pyspark.sql import functions as F

from . import analysis, gold, market, silver
from .config import Env
from .settings import Settings, alias

CHECKS = "ops.checks"
HISTORY = "ops.check_history"
SCHEMA = "name STRING, severity STRING, status STRING, observed STRING, checked_at TIMESTAMP"


def evaluate(spark, env: Env, settings: Settings, opinion: dict | None = None, now: dt.datetime | None = None) -> list[dict]:
    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    t = lambda name: spark.table(env.table(name))  # noqa: E731
    checks: list[dict] = []

    def add(name: str, severity: str, passed: bool | None, observed: str) -> None:
        checks.append({"name": name, "severity": severity, "status": "skip" if passed is None else "pass" if passed else "fail", "observed": observed})

    accounts = {r["status"]: [alias(a) for a in r["accounts"]] for r in t(gold.ACCOUNT_STATUS).groupBy("status").agg(F.sort_array(F.collect_list("account")).alias("accounts")).collect()}
    unexplained, held = accounts.get("unexplained", []), accounts.get("held", [])
    add("trades_match_ninjatrader", "fail", not unexplained, f"differ with no known cause: {', '.join(unexplained)}" if unexplained else f"{len(accounts.get('reconciled', []))} accounts reconciled")
    add("no_account_held", "warn", not held, f"left out of the results: {', '.join(held)}" if held else "none held")
    rejected = t(silver.FILLS).where("size(failed_rules) > 0").count()
    add("no_fill_rejected", "warn", rejected == 0, f"{rejected} fills rejected")
    orphans = t(gold.UNMATCHED).count()
    add("no_exit_without_entry", "warn", orphans == 0, f"{orphans} exits with no entry in the data")

    verdicts = {r["verdict"]: r["count"] for r in t(analysis.FILL_CHECK).groupBy("verdict").count().collect()}
    inside, outside = verdicts.get("inside", 0), verdicts.get("outside", 0)
    least = float(settings.analysis["market"]["fills_inside_market_at_least"])
    add("fills_where_the_market_traded", "fail", None if inside + outside == 0 else inside / (inside + outside) >= least,
        "no market data loaded" if inside + outside == 0 else f"{inside} of {inside + outside} fills with market data are inside the prints around them")
    bad_ticks = t(market.REJECTED).count()
    add("no_tick_rejected", "warn", None if inside + outside == 0 and bad_ticks == 0 else bad_ticks == 0, f"{bad_ticks} tick lines rejected")
    seen = t(analysis.EXCURSIONS).agg(F.count("*").alias("all"), F.sum(F.when(F.col("covered"), 1).otherwise(0)).alias("covered")).first()
    add("positions_have_market_data", "warn", None if inside + outside == 0 else (seen["covered"] or 0) == seen["all"],
        f"{seen['covered'] or 0} of {seen['all']} closed positions have market data")
    if opinion is not None:
        add("two_calculations_agree", "fail", not opinion["different"], f"{len(opinion['different'])} of {opinion['lines']} report lines differ")

    rows = [(c["name"], c["severity"], c["status"], c["observed"], now) for c in checks]
    frame = spark.createDataFrame(rows, SCHEMA)
    frame.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(env.table(CHECKS))
    frame.write.mode("append").saveAsTable(env.table(HISTORY))
    return checks


def gate(spark, env: Env) -> None:
    """Fail the run when a check that must pass did not."""
    failing = spark.table(env.table(CHECKS)).where("severity = 'fail' AND status = 'fail'").orderBy("name").collect()
    if failing:
        raise RuntimeError("; ".join(f"{r['name'].replace('_', ' ')}: {r['observed']}" for r in failing))
