"""The run, step by step. Notebooks and tests both call these.

  fills      new grid exports to bronze and silver, then the book: lots, positions, decisions, accounts
  ticks      new tick exports to one-second bars, for the trade dates they touch
  analyse    fills against the market, excursions, replay, entry context, day rules, Monte Carlo, SQL views
  report     (in the notebook) the report, the second calculation, the checks, the gate

`fills` and `ticks` do not depend on each other, so a job can run them side by side.
"""
from __future__ import annotations

from . import analysis, gold, ingest, market, marts, ops, reference, report, silver, stats, text
from . import settings as settings_module
from .config import Env
from .settings import Settings


def setup(spark, env: Env) -> None:
    ingest.setup(spark, env)
    market.setup(spark, env)


def load_settings(env: Env) -> Settings:
    """The repository's settings, with any file in the landing folder's config/ taking the place of its namesake."""
    return settings_module.load(private=env.private_config)


def fills(spark, env: Env, settings: Settings) -> dict:
    loaded = ingest.ingest(spark, env)
    rows = silver.build_fills(spark, env, settings)
    trades = silver.build_nt_trades(spark, env, settings)
    tables = gold.build(spark, env, settings)
    return {"loaded": loaded, "fills": rows, "ninjatrader": trades, "tables": tables}


def ticks(spark, env: Env, settings: Settings) -> dict:
    return market.load(spark, env, settings)


def analyse(spark, env: Env, settings: Settings) -> dict:
    checked = analysis.build(spark, env, settings)
    stats.build(spark, env, settings)
    views = marts.build(spark, env, settings)
    return {"fills_against_market": checked, "sql": views}


def run(spark, env: Env, settings: Settings) -> dict:
    """Everything, in order."""
    return {**fills(spark, env, settings), "market": ticks(spark, env, settings), "analysis": analyse(spark, env, settings)}


def second_opinion(spark, env: Env, settings: Settings, title: str = "") -> dict:
    """Print the Spark job's report and the plain-Python report, and list the lines where they differ.

    The plain-Python side reads the export and tick files themselves, not a table, so it needs
    every loaded file still to be in the landing folder.
    """
    spark_text = text.render(report.facts(spark, env, settings), title)
    python_text = text.render(reference.facts(env.exports, settings, market=env.market), title)
    a, b = spark_text.splitlines(), python_text.splitlines()
    different = [(x, y) for x, y in zip(a, b) if x != y]
    if len(a) != len(b):
        different.append((f"{len(a)} lines", f"{len(b)} lines"))
    return {"spark": spark_text, "python": python_text, "lines": len(a), "different": different}


def check(spark, env: Env, settings: Settings, opinion: dict | None = None) -> list[dict]:
    return ops.evaluate(spark, env, settings, opinion)


def gate(spark, env: Env, opinion: dict | None = None, settings: Settings | None = None) -> None:
    """Evaluate the checks and fail the run when one that must pass did not."""
    ops.evaluate(spark, env, settings or load_settings(env), opinion)
    ops.gate(spark, env)
