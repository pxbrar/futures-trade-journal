"""The market-data layer in Spark, against the plain-Python calculation and the planted cases."""
import pathlib
import shutil
from decimal import Decimal as D

import pytest

from journal import analysis, config, gold, ingest, market, ops, reference, report, sample, stats, steps, text
from journal import reference_market as rm


def close(a, b, within="0.000001"):
    return (a is None and b is None) or (a is not None and b is not None and abs(D(str(a)) - D(str(b))) < D(within))


@pytest.fixture(scope="module")
def python_market(sample_run):
    return rm.read_bars(sample_run["env"].market, sample_run["settings"])


# --------------------------------------------------------------------------- ticks to bars


def test_tick_lines_that_cannot_be_used_are_kept_aside_with_the_reason(sample_run):
    rejected = {r["line"]: r["reason"] for r in sample_run["table"](market.REJECTED).collect()}
    assert rejected == {
        "this is not a tick": "not_a_tick_line",
        "20261201 133000 0000000;20000.10;20000.00;20000.10;1": "price_on_tick",
        "20261201 133001 0000000;20000.00;19999.75;20000.00;0": "volume_above_zero",
    }
    planted = sample_run["planted"]["ticks"]
    used = planted["NQ 03-27.Last.txt"] - 3 + planted["NQ 03-27.Last 2026-12-18.txt"] + planted["MNQ 03-27.Last.txt"]
    assert sample_run["table"](market.TICKS).count() == used == sample_run["spark_facts"]["tick_lines"]


def test_every_one_second_bar_is_the_same_in_both(sample_run, python_market):
    mine = {(r["root"], r["contract_month"], r["second"]): r for r in market.bars(sample_run["table"](market.BARS).sparkSession, sample_run["env"])
            .selectExpr("root", "contract_month", "date_format(second_utc, 'yyyy-MM-dd HH:mm:ss') AS second", "high", "low", "first", "last", "volume", "ticks").collect()}
    theirs = {(root, month, second.strftime("%Y-%m-%d %H:%M:%S")): bar for (root, month), bars in python_market["bars"].items() for second, bar in bars.items()}
    assert mine.keys() == theirs.keys() and len(mine) > 100_000
    for key, bar in theirs.items():
        r = mine[key]
        assert (r["high"], r["low"], r["first"], r["last"], r["volume"], r["ticks"]) == (bar["high"], bar["low"], bar["first"], bar["last"], bar["volume"], bar["ticks"]), key


def test_where_two_tick_files_overlap_the_fuller_one_supplies_each_second(sample_run):
    # Both NQ files hold 10 and 11 December. The first was cut off at 10:30 on the 11th, so the second is fuller from then on.
    ticks = sample_run["table"](market.TICKS).where("root = 'NQ' AND trade_date IN ('2026-12-10', '2026-12-11')")
    per_file = {r["_source_file"]: r["count"] for r in ticks.groupBy("_source_file").count().collect()}
    assert per_file["NQ 03-27.Last 2026-12-18.txt"] > per_file["NQ 03-27.Last.txt"] > 0
    spark = ticks.sparkSession
    current = market.bars(spark, sample_run["env"]).where("root = 'NQ' AND trade_date IN ('2026-12-10', '2026-12-11')").agg({"ticks": "sum"}).first()[0]
    assert current == per_file["NQ 03-27.Last 2026-12-18.txt"]  # every second came from one file, and no tick was counted twice


def test_only_the_trade_dates_a_new_file_touches_are_rebuilt(spark, tmp_path):
    env = config.Env(landing_root=str(tmp_path / "landing"), schema_prefix="builds_")
    staging = tmp_path / "staging"
    sample.write_landing(staging / "exports", staging / "market")
    pathlib.Path(env.market).mkdir(parents=True)
    steps.setup(spark, env)
    settings = steps.load_settings(env)
    shutil.copy(staging / "market" / "NQ 03-27.Last.txt", pathlib.Path(env.market) / "NQ 03-27.Last.txt")
    first = steps.ticks(spark, env, settings)
    assert first["built"]["trade_dates"] == 9 and [f["rejected"] for f in first["loaded"]] == [3]
    shutil.copy(staging / "market" / "NQ 03-27.Last 2026-12-18.txt", pathlib.Path(env.market) / "NQ 03-27.Last 2026-12-18.txt")
    second = steps.ticks(spark, env, settings)
    assert second["built"]["trade_dates"] == 7  # 10 to 18 December: two dates rebuilt, five new
    builds = {str(r["trade_date"]): r["n"] for r in spark.table(env.table(market.BUILDS)).groupBy("trade_date").agg({"build": "count"}).withColumnRenamed("count(build)", "n").collect()}
    assert {d for d, n in builds.items() if n == 2} == {"2026-12-10", "2026-12-11"} and len(builds) == 14
    untouched = spark.table(env.table(market.BUILDS)).where("trade_date < '2026-12-10'").select("build").distinct().collect()
    assert [r["build"] for r in untouched] == [first["load_id"]]
    # Readers see one build of each date: the newest. The earlier build of 10 and 11 December is still stored.
    expected = rm.read_bars(env.market, settings)
    assert market.bars(spark, env).count() == expected["bar_seconds"] < spark.table(env.table(market.BARS)).count()
    assert steps.ticks(spark, env, settings)["built"] == {"trade_dates": 0, "bars": 0}  # nothing new, nothing rebuilt


# --------------------------------------------------------------------------- fills, positions and decisions against the market


def test_every_fill_is_judged_against_the_market_the_same_way_in_both(sample_run):
    mine = {(r["account"], r["execution_id"]): r["verdict"] for r in sample_run["table"](analysis.FILL_CHECK).collect()}
    assert mine == sample_run["python_facts"]["_fill_verdicts"]
    outside = [k for k, v in mine.items() if v == "outside"]
    # One fill is outside: a limit order filled at its own price while the thinner micro tape skipped over it.
    assert len(outside) == 1 and outside[0][0] == "SIM-0204" and "no_market_data" not in mine.values()


def test_excursions_are_the_same_in_both_and_the_planted_cases_read_as_written(sample_run):
    mine = {(r["account"], r["first_execution_id"]): r for r in sample_run["table"](analysis.EXCURSIONS).collect()}
    theirs = sample_run["python_facts"]["_excursions"]
    assert mine.keys() == theirs.keys()
    for key, e in theirs.items():
        r = mine[key]
        assert r["covered"] == e["covered"] and r["seconds_seen"] == e["seconds"] and close(r["mfe_ticks"], e["mfe"]) and close(r["mae_ticks"], e["mae"]), key
    cases = sample_run["planted"]["cases"]
    gap = mine[(cases["gap_through_stop"]["account"], cases["gap_through_stop"]["first_id"])]
    assert (gap["mae_ticks"], gap["mfe_ticks"]) == (D("31"), D("0"))  # never ahead, and 31 ticks down at the fill
    overnight = mine[(cases["overnight"]["account"], cases["overnight"]["first_id"])]
    assert (overnight["mfe_ticks"], overnight["mae_ticks"]) == (D("16"), D("0"))  # a straight line to the target


def test_the_replay_grid_is_the_same_in_both(sample_run):
    mine = {(r["target"], r["stop"]): r for r in sample_run["table"](analysis.REPLAY).collect()}
    theirs = {(r["target"], r["stop"]): r for r in sample_run["python_facts"]["replay"]}
    assert mine.keys() == theirs.keys() and len(mine) == 6 * 7
    for key, cell in theirs.items():
        r = mine[key]
        assert (r["decisions"], r["targets"], r["stops"], r["same_second"], r["timeouts"]) == tuple(cell[k] for k in ("decisions", "targets", "stops", "same_second", "timeouts")), key
        assert close(r["expectancy_ticks"], cell["expectancy_ticks"]) and r["targets"] + r["stops"] + r["timeouts"] == r["decisions"]
    # A wider stop is hit no more often, and a further target is reached no more often.
    assert mine[(16, 24)]["stops"] >= mine[(16, 40)]["stops"] and mine[(8, 24)]["targets"] >= mine[(32, 24)]["targets"]


def test_entry_context_is_the_same_in_both(sample_run):
    mine = {r["decision"]: r for r in sample_run["table"](analysis.CONTEXT).collect()}
    theirs = {d["key"]: d for d in sample_run["python_facts"]["_decisions"]}
    assert mine.keys() == theirs.keys()
    for key, d in theirs.items():
        r = mine[key]
        assert (r["trend"], r["alignment"], r["volatility_band"], r["conditions"], list(r["condition_breaches"])) == (
            d["trend"], d["alignment"], d["volatility_band"], d["conditions"], d["condition_breaches"]), key
        assert (r["volatility_rank"] is None and d["volatility_rank"] is None) or abs(r["volatility_rank"] - d["volatility_rank"]) < 1e-9
    assert {r["alignment"] for r in mine.values()} >= {"with the trend", "against the trend", "no clear trend"}


def test_the_minute_features_never_look_ahead(sample_run):
    # Build the features again from bars that stop at 10:00 Toronto on one day. Every minute before then must be unchanged.
    spark = sample_run["table"](analysis.MINUTES).sparkSession
    env, settings = sample_run["env"], sample_run["settings"]
    full = {r["m"]: (r["trend"], r["rank_at_or_below"], r["rank_of"]) for r in sample_run["table"](analysis.MINUTES)
            .where("root = 'NQ' AND trade_date = '2026-12-03' AND minute_utc < '2026-12-03 15:00:00'").selectExpr("date_format(minute_utc, 'HH:mm') AS m", "*").collect()}
    cut_env = config.Env(landing_root=env.landing_root, schema_prefix="cut_")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cut_env.table('gold')}")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cut_env.table('silver')}")
    bars = market.bars(spark, env).where("root = 'NQ' AND trade_date = '2026-12-03' AND second_utc < '2026-12-03 15:00:00'")
    cut = analysis.minute_features(spark, cut_env, settings, bars, bars.select("root", "contract_month", "trade_date").distinct())
    again = {r["m"]: (r["trend"], r["rank_at_or_below"], r["rank_of"]) for r in cut.selectExpr("date_format(minute_utc, 'HH:mm') AS m", "*").collect()}
    assert again == full and len(full) == 90


# --------------------------------------------------------------------------- day rules, Monte Carlo, SQL, checks


def test_day_rules_and_monte_carlo_are_the_same_in_both(sample_run):
    assert text.render(sample_run["spark_facts"]).split("ONE ACCOUNT TAKING")[1] == text.render(sample_run["python_facts"]).split("ONE ACCOUNT TAKING")[1]
    a, b = sample_run["spark_facts"]["monte_carlo"], sample_run["python_facts"]["monte_carlo"]
    assert (a["paths"], a["decisions"], a["drawn_from"]) == (b["paths"], b["decisions"], b["drawn_from"]) == (2000, 100, sample_run["spark_facts"]["decisions"])
    for p in (5, 25, 50, 75, 95):
        assert a["final"][p] == pytest.approx(b["final"][p], abs=1e-6)
    assert a["evaluation"] == pytest.approx(b["evaluation"]) and a["ended_ahead"] == b["ended_ahead"]
    paths = sample_run["table"](stats.PATHS)
    assert paths.count() == 2000 and paths.where("deepest_fall < 0").count() == 0 and {r["outcome"] for r in paths.select("outcome").distinct().collect()} <= {"passed", "failed", "neither"}


def test_each_account_against_its_evaluation_rules_is_the_same_in_both(spark, sample_run):
    import dataclasses

    ours = {a["account"]: a["evaluation"] for a in sample_run["spark_facts"]["account_table"]}
    theirs = {a["account"]: a["evaluation"] for a in sample_run["python_facts"]["account_table"]}
    assert ours == theirs and ours["SIM-0204"] is None  # SIM-0204 has no rules
    assert (ours["SIM-0102"]["status"], ours["SIM-0102"]["status_on"]) == ("failed", "2026-12-08")  # the planted losing day
    assert ours["SIM-0101"]["basis"] == "live" and ours["SIM-0101"]["room_live"] <= ours["SIM-0101"]["room"]  # open profit can only raise the high
    # The estimate is never more generous than the closed trades: the least room by the tape is at most the limit less the deepest closed fall.
    assert all(e["closest_live"] <= e["trailing_drawdown"] - e["deepest_fall"] for e in ours.values() if e and e["closest_live"] is not None)
    # Other rules for every account, so that each outcome is reached on both bases.
    positions, went = sample_run["python_facts"]["_positions"], sample_run["python_facts"]["_excursions"]
    seen = set()
    for rules in ({"starting_balance": 50000, "profit_target": 300, "trailing_drawdown": 900, "min_trading_days": 3}, {"profit_target": 1500}, {"trailing_drawdown": 250}):
        settings = dataclasses.replace(sample_run["settings"], accounts={}, every_account=rules)
        expected = rm.evaluation(positions, went, settings)
        got = {r["account"]: r.asDict() for r in stats.evaluations(spark, sample_run["env"], settings).collect()}
        assert set(got) == set(expected) and len(got) >= 4
        for account, e in expected.items():
            g = got[account]
            iso = lambda d: None if d is None else d.isoformat()  # noqa: E731
            assert (g["basis"], g["status"], iso(g["status_on"]), g["days"], g["min_trading_days"], iso(g["closest_on"])) == (e["basis"], e["status"], e["status_on"], e["days"], e["min_trading_days"], e["closest_on"])
            for k in ("made", "profit_target", "trailing_drawdown", "room", "room_live", "deepest_fall", "closest_live"):
                assert close(g[k], e[k]), (account, k, g[k], e[k])
            seen.add((e["basis"], e["status"]))
    assert {status for _basis, status in seen} == {"open", "passed", "failed"} and {basis for basis, _status in seen} == {"live"}  # the sample's ticks cover every trade


def test_an_account_with_a_trade_the_ticks_do_not_cover_is_judged_on_closed_trades(spark, tmp_path):
    import dataclasses

    env = config.Env(landing_root=str(tmp_path / "landing"), schema_prefix="oneday_")
    sample.write_landing(env.exports, env.market)
    for file in pathlib.Path(env.market).iterdir():
        if file.name != "NQ 03-27.Last 2026-12-18.txt":  # keep one day of ticks out of fourteen
            file.unlink()
    steps.setup(spark, env)
    settings = dataclasses.replace(steps.load_settings(env), accounts={}, every_account={"starting_balance": 50000, "profit_target": 300, "trailing_drawdown": 900})
    steps.run(spark, env, settings)
    went = spark.table(env.table(analysis.EXCURSIONS))
    assert 0 < went.where("covered").count() < went.count()
    ours = {a["account"]: a["evaluation"] for a in report.facts(spark, env, settings)["account_table"]}
    theirs = {a["account"]: a["evaluation"] for a in reference.facts(env.exports, settings, market=env.market)["account_table"]}
    assert ours == theirs
    # An account that only traded on the covered day counts open profit. Every other account has trades the ticks do not reach.
    assert {e["basis"] for e in ours.values()} == {"closed", "live"} and all((e["room_live"] is None) == (e["basis"] == "closed") for e in ours.values())
    assert {e["status"] for e in ours.values()} >= {"passed", "failed"}


def test_the_sql_views_agree_with_each_other_and_with_the_tables(sample_run):
    view = lambda name: sample_run["table"](f"marts.{name}")  # noqa: E731
    facts = sample_run["spark_facts"]
    headline = view("headline").first()
    assert headline["decisions"] == facts["decisions"] == view("fact_decision").count() and close(headline["net"], facts["by_decision"]["net"])
    low, high = reference.wilson(headline["wins"], headline["decisions"])
    assert headline["win_rate_low"] == pytest.approx(low) and headline["win_rate_high"] == pytest.approx(high)
    # Every breakdown splits the same decisions, so each one's groups add back up to the whole.
    for r in view("breakdowns").groupBy("breakdown").agg({"decisions": "sum", "net": "sum"}).collect():
        assert r["sum(decisions)"] == headline["decisions"] and close(r["sum(net)"], headline["net"]), r["breakdown"]
    last = view("equity").orderBy("number", ascending=False).first()
    assert close(last["total"], headline["net"]) and last["number"] == headline["decisions"] and view("equity").where("fall_from_high < 0").count() == 0
    followers = view("copy_slippage")
    copies = sample_run["table"](gold.POSITIONS).where("status = 'closed'").count() - view("fact_position").where("is_leader AND status = 'closed'").count()
    assert followers.where("seconds_behind < 0 OR seconds_behind > 5").count() == 0 and followers.count() >= copies > 50
    rules = {r["rule"]: r["times"] for r in view("plan_rules").collect()}
    assert rules == facts["rules"] and {r["breach"] for r in view("entry_conditions").collect()} == {"volatility_too_high", "not_with_trend"}


def test_form_falls_and_hold_times_in_sql_are_the_same_as_plain_python(spark, sample_run):
    import dataclasses

    from journal import marts

    ours, theirs = sample_run["spark_facts"], sample_run["python_facts"]
    assert ours["form"] == theirs["form"] and ours["drawdowns"] == theirs["drawdowns"] and ours["hold_times"] == theirs["hold_times"]
    assert ours["form"]["window"] == 20 and ours["drawdowns"]["count"] >= 2 and set(ours["hold_times"]) >= {"won", "lost"}
    closed = [d for d in theirs["_decisions"] if d["status"] == "closed"]
    # The rolling view row by row: every window, not only the three the report prints.
    rolling = sample_run["table"]("marts.rolling").orderBy("number").collect()
    assert len(rolling) == len(closed)
    for row in rolling:
        window = closed[max(0, row["number"] - 20):row["number"]]
        assert (row["in_window"], row["wins_in_window"]) == (len(window), sum(1 for d in window if d["net"] > 0)) and close(row["net_in_window"], sum(d["net"] for d in window))
    # Every stretch below a high is one row, none overlap, and together they are every decision below a high.
    stretches = sample_run["table"]("marts.drawdowns").orderBy("first_below").collect()
    below = sample_run["table"]("marts.equity").where("fall_from_high > 0").count()
    assert sum(r["decisions_below"] for r in stretches) == below and all(a["last_below"] < b["first_below"] for a, b in zip(stretches, stretches[1:]))
    assert all(r["recovered"] for r in stretches[:-1]) and sorted(r["deepest_rank"] for r in stretches) == list(range(1, len(stretches) + 1))
    # Other window sizes, one of them longer than the decisions there are. The views are put back afterwards.
    env, base = sample_run["env"], sample_run["settings"]
    try:
        for window in (2, 7, len(closed) + 50):
            marts.build(spark, env, dataclasses.replace(base, analysis={**base.analysis, "form": {"window": window}}))
            assert report.recent(spark, env)["form"] == reference.form(closed, window)
    finally:
        marts.build(spark, env, base)
    assert report.recent(spark, env)["form"] == theirs["form"]


def test_the_dimensions_cover_every_fact_and_lineage_counts_every_layer(sample_run):
    view = lambda name: sample_run["table"](f"marts.{name}")  # noqa: E731
    positions, facts = view("fact_position"), sample_run["spark_facts"]
    # Every fact row finds its date, its instrument and its account, and no dimension has a key twice.
    assert positions.where("trade_date IS NOT NULL").join(view("dim_date"), "trade_date", "left_anti").count() == 0
    assert positions.join(view("dim_instrument"), ["root", "instrument", "contract_month"], "left_anti").count() == 0
    assert positions.join(view("dim_account"), "account", "left_anti").count() == 0
    for name, key in (("dim_date", "trade_date"), ("dim_instrument", "instrument"), ("dim_account", "account")):
        assert view(name).groupBy(key).count().where("count > 1").count() == 0, name
    dates = view("dim_date").orderBy("trade_date").collect()
    assert [r["trading_day"] for r in dates] == list(range(1, len(dates) + 1)) and {r["weekday_number"] for r in dates} <= {1, 2, 3, 4, 5}
    assert {r["weekday"] for r in dates if r["weekday_number"] == 1} == {"Monday"}
    accounts = {r["account"]: r for r in view("dim_account").collect()}
    assert accounts["SIM-0909"]["counted"] is False and accounts["SIM-0909"]["positions"] is None and accounts["SIM-0101"]["shown_as"] == "…0101"
    assert {r["root"]: r["tick_value"] for r in view("dim_instrument").collect()} == {"NQ": D("5"), "MNQ": D("0.5")}
    lineage = {r["layer"]: r["row_count"] for r in view("lineage").orderBy("step").collect()}
    assert len(lineage) == 10 and lineage["lots"] == facts["lots"] and lineage["decisions closed"] == facts["decisions"] and lineage["ticks"] == facts["tick_lines"]
    assert lineage["fills that pass every rule"] == facts["fills"] and lineage["fills, newest version of each"] == facts["fills"] + facts["fills_rejected"]
    assert lineage["export rows kept as they arrived"] >= lineage["fills, newest version of each"] and lineage["decisions"] >= lineage["decisions closed"]


def test_the_sql_files_name_only_schemas_the_runner_knows():
    from journal import marts
    statements = marts.statements(config.Env(landing_root="/nowhere", catalog="journal"))
    assert len(statements) >= 9 and all(s.upper().startswith("CREATE OR REPLACE VIEW JOURNAL.MARTS.") for _name, s in statements)
    assert all("${" not in s for _name, s in statements)


def test_checks_are_recorded_and_only_a_failed_must_pass_check_stops_the_run(spark, sample_run):
    env, settings = sample_run["env"], sample_run["settings"]
    checks = {c["name"]: c for c in ops.evaluate(spark, env, settings, {"different": [], "lines": 210})}
    assert {n: (c["severity"], c["status"]) for n, c in checks.items()} == {
        "trades_match_ninjatrader": ("fail", "pass"), "no_account_held": ("warn", "fail"), "no_fill_rejected": ("warn", "fail"),
        "no_exit_without_entry": ("warn", "fail"), "fills_where_the_market_traded": ("fail", "pass"), "no_tick_rejected": ("warn", "fail"),
        "positions_have_market_data": ("warn", "pass"), "two_calculations_agree": ("fail", "pass"),
    }
    ops.gate(spark, env)  # warnings do not stop it
    before = sample_run["table"](ops.HISTORY).count()
    ops.evaluate(spark, env, settings, {"different": [("a", "b")], "lines": 210})
    assert sample_run["table"](ops.HISTORY).count() == before + 8 and sample_run["table"](ops.CHECKS).count() == 8
    with pytest.raises(RuntimeError, match="two calculations agree: 1 of 210 report lines differ"):
        ops.gate(spark, env)
    ops.evaluate(spark, env, settings, {"different": [], "lines": 210})


def test_the_wrong_export_time_zone_is_caught_by_the_market(spark, tmp_path):
    # Read the same fills as if NinjaTrader's clock were on Chicago time. Every fill lands an hour away from its prints.
    env = config.Env(landing_root=str(tmp_path / "landing"), schema_prefix="zone_")
    sample.write_landing(env.exports, env.market)
    pathlib.Path(env.private_config).mkdir(parents=True)
    source = (config_folder() / "settings.yml").read_text(encoding="utf-8")
    (pathlib.Path(env.private_config) / "settings.yml").write_text(source.replace("export_time_zone: America/Toronto", "export_time_zone: America/Chicago"), encoding="utf-8")
    steps.setup(spark, env)
    settings = steps.load_settings(env)
    assert settings.export_time_zone == "America/Chicago"
    steps.run(spark, env, settings)
    verdicts = {r["verdict"]: r["count"] for r in spark.table(env.table(analysis.FILL_CHECK)).groupBy("verdict").count().collect()}
    assert verdicts.get("inside", 0) < verdicts.get("outside", 0)
    with pytest.raises(RuntimeError, match="fills where the market traded"):
        steps.gate(spark, env, settings=settings)
    facts = report.facts(spark, env, settings)
    assert text.render(facts) == text.render(reference.facts(env.exports, settings, market=env.market))  # both calculations see the same wrong picture


def config_folder():
    return pathlib.Path(__file__).resolve().parents[1] / "config"


def test_with_no_tick_files_everything_still_runs_and_says_so(spark, tmp_path):
    env = config.Env(landing_root=str(tmp_path / "landing"), schema_prefix="nomarket_")
    sample.write_landing(env.exports)
    steps.setup(spark, env)
    settings = steps.load_settings(env)
    steps.run(spark, env, settings)
    facts = report.facts(spark, env, settings)
    assert (facts["tick_files"], facts["bar_seconds"], facts["fills_inside"], facts["replayed"], facts["replay"]) == (0, 0, 0, 0, [])
    assert facts["fills_no_market"] == facts["fills"] and {r["group"] for r in facts["conditions"]} == {"not known"} and facts["heat"]["measured"] == 0
    checks = {c["name"]: c["status"] for c in steps.check(spark, env, settings)}
    assert checks["fills_where_the_market_traded"] == "skip" and checks["positions_have_market_data"] == "skip"
    assert spark.table(env.table(ingest.LEDGER)).where("kind = 'ticks'").count() == 0
    evaluated = {a["account"]: a["evaluation"] for a in facts["account_table"] if a["evaluation"]}
    assert evaluated == {a["account"]: a["evaluation"] for a in reference.facts(env.exports, settings)["account_table"] if a["evaluation"]}
    assert {e["basis"] for e in evaluated.values()} == {"closed"} and all(e["room_live"] is None for e in evaluated.values())  # no ticks, so closed trades only
