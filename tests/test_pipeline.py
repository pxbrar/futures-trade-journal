"""The whole job on the sample exports: the planted cases, and Spark against plain Python."""
import datetime as dt
import pathlib
import shutil
from decimal import Decimal as D

import pytest

from journal import config, gold, ingest, reference, report, sample, silver, steps, text


def close(a, b, within="0.000001"):
    return (a is None and b is None) or (a is not None and b is not None and abs(D(str(a)) - D(str(b))) < D(within))


# --------------------------------------------------------------------------- two calculations, one answer


def test_spark_and_plain_python_print_the_same_report(sample_run):
    a = text.render(sample_run["spark_facts"], "sample").splitlines()
    b = text.render(sample_run["python_facts"], "sample").splitlines()
    assert [pair for pair in zip(a, b) if pair[0] != pair[1]] == [] and len(a) == len(b) > 200


def test_every_lot_is_the_same_in_both(sample_run):
    mine = {(r["account"], r["entry_execution_id"], r["exit_execution_id"]): r for r in sample_run["table"](gold.LOTS).collect()}
    theirs = {(lot.account, lot.entry.execution_id, lot.exit.execution_id): lot for lot in sample_run["python_facts"]["_lots"]}
    assert mine.keys() == theirs.keys() and len(mine) > 200
    for key, lot in theirs.items():
        row = mine[key]
        assert row["qty"] == lot.qty and row["side"] == lot.side and row["gross"] == lot.gross and close(row["net"], lot.net) and close(row["commission"], lot.commission)


def test_every_position_is_the_same_in_both(sample_run):
    mine = {(r["account"], r["first_execution_id"]): r for r in sample_run["table"](gold.POSITIONS).collect()}
    theirs = {p.key: p for p in sample_run["python_facts"]["_positions"]}
    assert mine.keys() == theirs.keys() and len(mine) > 200
    for key, p in theirs.items():
        r = mine[key]
        same = (
            (r["status"], r["side"], r["contracts"], r["peak_contracts"], r["exit_kind"] or "", r["after"], r["number_in_day"], r["decision"], list(r["broken_rules"]),
             r["opened_trade_date"], r["trade_date"], r["session"], r["half_hour"], r["seconds_held"], r["mixed_sides"])
            == (p.status, p.side, p.contracts, p.peak, p.exit_kind, p.after, p.ordinal_in_day, p.decision, p.broken_rules,
                p.opened_trade_date, p.trade_date, p.session, p.half_hour, p.seconds_held, p.mixed_sides)
        )
        assert same, key
        assert close(r["net"], p.net) and close(r["ticks"], p.ticks) and close(r["avg_entry"], p.avg_entry)


def test_every_decision_is_the_same_in_both(sample_run):
    mine = {r["decision"]: r for r in sample_run["table"](gold.DECISIONS).collect()}
    theirs = {d["key"]: d for d in sample_run["python_facts"]["_decisions"]}
    assert mine.keys() == theirs.keys() and len(mine) > 100
    for key, d in theirs.items():
        r = mine[key]
        assert (r["status"], r["accounts"], r["contracts"], r["exit_kind"] or "", r["after"], list(r["broken_rules"]), r["trade_date"], r["half_hour"], r["number_in_day"]) == (
            d["status"], d["accounts"], d["contracts"], d["exit_kind"], d["after"], d["broken_rules"], d["trade_date"], d["half_hour"], d["number_in_day"]), key
        assert close(r["net"], d["net"]) and close(r["ticks"], d["ticks"]) and close(r["entry_spread_ticks"], d["entry_spread_ticks"]) and close(r["leader_net"], d["leader_net"])


def test_the_run_prints_both_reports_and_passes_its_gate(spark, sample_run):
    opinion = steps.second_opinion(spark, sample_run["env"], sample_run["settings"], "sample")
    assert opinion["different"] == [] and opinion["lines"] > 200
    steps.gate(spark, sample_run["env"], opinion, sample_run["settings"])


# --------------------------------------------------------------------------- the planted cases


def lots_of(sample_run, case):
    planted = sample_run["planted"]["cases"][case]
    rows = sample_run["table"](gold.LOTS).where(f"account = '{planted['account']}'").collect()
    return sorted((r for r in rows if r["entry_execution_id"] in planted["ids"]), key=lambda r: (r["entry_execution_id"], r["exit_execution_id"]))


def position_of(sample_run, case, table=gold.POSITIONS):
    planted = sample_run["planted"]["cases"][case]
    (row,) = sample_run["table"](table).where(f"account = '{planted['account']}' AND first_execution_id = '{planted['first_id']}'").collect()
    return row


def test_scale_in_is_three_lots_and_one_position_too_large_for_the_plan(sample_run):
    lots = lots_of(sample_run, "scale_in")
    assert [(r["qty"], r["points"], r["gross"]) for r in lots] == [(1, D("4.50"), D("90.00")), (2, D("4.25"), D("170.00")), (2, D("4.00"), D("160.00"))]
    position = position_of(sample_run, "scale_in")
    assert (position["contracts"], position["peak_contracts"], position["entry_fills"], position["exit_fills"]) == (5, 5, 3, 1)
    assert position["net"] == D("404.50") and position["ticks"] == D("16.8") and position["exit_kind"] == "target"
    assert {"size_within_plan", "entry_in_window"} <= set(position["broken_rules"])  # 5 contracts, at 13:00


def test_partial_exits_and_identical_rows(sample_run):
    assert [(r["qty"], r["points"]) for r in lots_of(sample_run, "partial_exit")] == [(1, D("4.00")), (1, D("3.75"))]
    twins = lots_of(sample_run, "identical_rows")
    assert len(twins) == 2 and twins[0]["exit_execution_id"] != twins[1]["exit_execution_id"]
    assert {(r["entry_price"], r["exit_price"], r["entry_time_local"], r["exit_time_local"]) for r in twins}.__len__() == 1
    # NinjaTrader shows those two as identical rows. Both are kept, on both sides, and they match.
    account, entry, exit_ = twins[0]["account"], twins[0]["entry_price"], twins[0]["exit_price"]
    where = f"account = '{account}' AND entry_price = {entry} AND exit_price = {exit_} AND qty = 1"
    (row,) = sample_run["table"](gold.COMPARISON).where(where).collect()
    assert (row["journal_count"], row["ninjatrader_count"], row["verdict"], row["trades"]) == (2, 2, "matching", 2)
    assert [r["copy"] for r in sample_run["table"](silver.NT_TRADES).where(where).orderBy("copy").collect()] == [1, 2]


def test_one_big_exit_closes_three_entries(sample_run):
    assert [(r["qty"], r["points"]) for r in lots_of(sample_run, "big_fill")] == [(1, D("4.50")), (1, D("4.25")), (8, D("4.00"))]
    assert position_of(sample_run, "big_fill")["peak_contracts"] == 10


def test_an_evening_position_belongs_to_the_next_trade_date(sample_run):
    position = position_of(sample_run, "overnight")
    assert position["opened_trade_date"] == dt.date(2026, 12, 9) and position["trade_date"] == dt.date(2026, 12, 9)  # opened 8 December, 20:15 Toronto
    assert position["session"] == "overnight" and position["half_hour"] == "20:00"


def test_a_stop_the_market_jumped_through_is_past_the_stop(sample_run):
    position = position_of(sample_run, "gap_through_stop")
    assert position["ticks"] == D("-31") and position["exit_kind"] == "past_stop" and "loss_within_stop" in position["broken_rules"]


def test_copied_positions_are_one_decision(sample_run):
    decisions = sample_run["table"](gold.DECISIONS)
    copied = decisions.where("accounts = 3")
    assert copied.count() > 30 and copied.where("trade_date < '2026-12-10'").count() == 0  # copying starts on 10 December
    positions = sample_run["table"](gold.POSITIONS)
    assert positions.groupBy("decision", "account").count().where("count > 1").count() == 0  # never the same account twice in a decision
    # SIM-0103 only ever copies. On a quiet tape a follower's first print can come more than the copy window
    # after the leader's, and then it is not recognised as a copy: that happens once in the sample.
    alone = positions.where("account = 'SIM-0103' AND status = 'closed'").join(copied, "decision", "left_anti")
    assert alone.count() == 1


def test_back_to_back_copied_decisions_stay_apart(sample_run):
    leader = position_of(sample_run, "copied_back_to_back")
    members = sample_run["table"](gold.POSITIONS).where(f"decision = '{leader['decision']}'").collect()
    assert sorted(m["account"] for m in members) == ["SIM-0101", "SIM-0102", "SIM-0103"]
    # The followers entered one tick higher a second later. The second decision, four seconds on and six ticks higher, is not in here.
    assert sorted(m["avg_entry"] - leader["avg_entry"] for m in members) == [D("0"), D("0.25"), D("0.25")]


def test_an_exit_with_no_entry_is_set_aside_and_the_account_still_reconciles(sample_run):
    planted = sample_run["planted"]["cases"]["orphan_exit"]
    (row,) = sample_run["table"](gold.UNMATCHED).collect()
    assert (row["account"], row["execution_id"], row["unmatched_qty"]) == (planted["account"], planted["first_id"], 1)
    (status,) = sample_run["table"](gold.ACCOUNT_STATUS).where(f"account = '{planted['account']}'").collect()
    assert status["status"] == "reconciled" and status["unmatched_contracts"] == 1 and status["counted"]


def test_an_open_position_is_kept_but_is_not_a_result(sample_run):
    position = position_of(sample_run, "open_position")
    assert (position["status"], position["open_qty"], position["net"], position["exit_kind"], position["closed_utc"]) == ("open", 2, D("0"), None, None)
    assert sample_run["spark_facts"]["positions_open"] == 1
    assert sample_run["table"](gold.DECISIONS).where(f"decision = '{position['decision']}'").first()["status"] == "open"


def test_account_rules(sample_run):
    accounts = {r["account"]: r for r in sample_run["table"](gold.ACCOUNTS).collect()}
    assert "daily_loss_limit" in accounts["SIM-0102"]["breaches"] and list(accounts["SIM-0204"]["breaches"]) == []  # SIM-0204 has no rules at all
    stops = [r for r in sample_run["table"](gold.POSITIONS).where("account = 'SIM-0102' AND opened_trade_date = '2026-12-08' AND half_hour = '12:00'").collect()]
    assert len(stops) == 6 and {r["net"] for r in stops} == {D("-246.20")} and {r["exit_kind"] for r in stops} == {"stop"}  # six full stops, two contracts
    day = sample_run["table"](gold.ACCOUNT_DAYS).where("account = 'SIM-0102' AND trade_date = '2026-12-08'").first()
    assert day["net"] <= D("-1477.20") and day["net"] == accounts["SIM-0102"]["worst_day"]
    expected = {a["account"]: a for a in sample_run["python_facts"]["account_table"]}
    for account, row in accounts.items():
        assert close(row["net"], expected[account]["net"]) and close(row["deepest_fall"], expected[account]["deepest_fall"]) and list(row["breaches"]) == expected[account]["breaches"]


def test_rules_for_every_account_reach_accounts_with_no_line_of_their_own(spark, sample_run):
    import dataclasses

    from journal import reference

    settings = dataclasses.replace(sample_run["settings"], every_account={"starting_balance": 25000, "trailing_drawdown": 50}, accounts={"SIM-0101": {"trailing_drawdown": 1000000}})
    _, summary = gold.accounts(spark, sample_run["table"](gold.POSITIONS), settings)
    got = {r["account"]: r for r in summary.collect()}
    assert list(got["SIM-0101"]["breaches"]) == [] and "trailing_drawdown" in got["SIM-0204"]["breaches"]  # SIM-0204 is named in no file
    expected = {a["account"]: a for a in reference.facts(sample_run["env"].exports, settings)["account_table"]}
    assert set(expected) <= set(got)
    for account, row in expected.items():
        assert list(got[account]["breaches"]) == row["breaches"] and close(got[account]["deepest_fall"], row["deepest_fall"]) and close(got[account]["peak"], row["peak"])


def test_plan_rules(sample_run):
    positions = sample_run["table"](gold.POSITIONS)
    busy = positions.where("account = 'SIM-0101' AND opened_trade_date = '2026-12-14'")
    assert busy.count() > 8 and busy.where("array_contains(broken_rules, 'max_positions_per_day')").count() == busy.count() - 8  # the plan allows 8
    fast = positions.where("array_contains(broken_rules, 'cool_off_after_loss')")
    assert fast.count() > 0 and fast.where("after <> 'after a loss, re-entered fast'").count() == 0
    past = positions.where("array_contains(broken_rules, 'loss_within_stop')")
    assert past.count() > 0 and past.where("ticks >= -28").count() == 0  # stop 24 plus 4 of slippage


def test_overlapping_exports_add_nothing_twice(sample_run):
    facts = sample_run["spark_facts"]
    assert facts["fill_repeats"] > 50 and facts["fill_rows"] - facts["fill_repeats"] == facts["fills"] + facts["fills_rejected"]
    assert sample_run["table"](silver.FILLS).groupBy("account", "execution_id").count().where("count > 1").count() == 0
    assert facts["nt_rows"] > facts["nt_trades"] == facts["lots"]


def test_a_fill_that_changed_between_exports_keeps_its_newest_version(sample_run):
    planted = sample_run["planted"]["cases"]["changed_fill"]
    (row,) = sample_run["table"](silver.FILLS).where(f"account = '{planted['account']}' AND execution_id = '{planted['first_id']}'").collect()
    assert row["versions"] == 2 and row["commission"] == D("1.55") and row["_source_file"].startswith("NinjaTrader Grid 2026-12-18")
    assert sample_run["spark_facts"]["fill_conflicts"] == 1


def test_rejected_fills_hold_their_account_out_of_the_results(sample_run):
    fills = sample_run["table"](silver.FILLS).where("account = 'SIM-0909'")
    rejected = {r["execution_id"]: list(r["failed_rules"]) for r in fills.where("size(failed_rules) > 0").collect()}
    cases = sample_run["planted"]["cases"]
    assert rejected == {cases["rejected_off_tick"]["ids"][1]: ["price_on_tick"], cases["rejected_unknown_contract"]["ids"][0]: ["instrument_known"],
                        cases["rejected_unknown_contract"]["ids"][1]: ["instrument_known"]}
    (status,) = sample_run["table"](gold.ACCOUNT_STATUS).where("account = 'SIM-0909'").collect()
    assert (status["status"], status["counted"], status["matching"], status["only_in_journal"], status["only_in_ninjatrader"], status["rejected_fills"]) == ("held", False, 1, 1, 1, 3)
    assert sample_run["table"](gold.POSITIONS).where("account = 'SIM-0909'").count() == 0
    # Still there to look at. With the second exit rejected, its entry never closes: the third round trip's
    # exit closes it instead (first in first out), and one contract is left open. That is why the account is held.
    kept = sample_run["table"](gold.ALL_POSITIONS).where("account = 'SIM-0909'").orderBy("opened_utc").collect()
    assert [(r["status"], r["contracts"], r["open_qty"], r["counted"]) for r in kept] == [("closed", 1, 0, False), ("open", 2, 1, False)]
    assert sample_run["spark_facts"]["accounts_left_out"] == ["…0909"]


def test_files_that_are_not_exports_are_recorded_and_skipped(sample_run):
    ledger = {r["file_name"]: r["kind"] for r in sample_run["table"](ingest.LEDGER).collect()}
    assert ledger == {
        "NinjaTrader Grid 2026-12-11 04-30 PM Executions.csv": "executions", "NinjaTrader Grid 2026-12-11 04-30 PM Trades.csv": "trades",
        "NinjaTrader Grid 2026-12-18 04-30 PM Executions.csv": "executions", "NinjaTrader Grid 2026-12-18 04-30 PM Trades.csv": "trades",
        "watchlist.csv": "not_an_export", "NQ 03-27.Last.txt": "ticks", "NQ 03-27.Last 2026-12-18.txt": "ticks", "MNQ 03-27.Last.txt": "ticks",
        "NQ 03-27.Bid.txt": "market_bid", "notes.txt": "not_market_data",
    }
    assert sample_run["table"](ingest.BRONZE).where("_source_file = 'watchlist.csv'").count() == 0


def test_ninjatrader_excursion_columns_are_reported_as_unusable(sample_run):
    facts = sample_run["spark_facts"]
    assert facts["nt_excursion_rows"] == facts["nt_rows"] == facts["nt_excursion_same"]
    assert "MAE and MFE columns: not usable" in text.render(facts)


# --------------------------------------------------------------------------- runs after the first


def fresh(spark, tmp_path, prefix):
    env = config.Env(landing_root=str(tmp_path / "landing"), schema_prefix=prefix)
    sample.write_landing(env.exports)
    steps.setup(spark, env)
    return env, steps.load_settings(env)


def test_a_second_run_and_a_renamed_copy_add_nothing(spark, tmp_path):
    env, settings = fresh(spark, tmp_path, "again_")
    steps.run(spark, env, settings)
    before, rows = text.render(report.facts(spark, env, settings)), spark.table(env.table(ingest.BRONZE)).count()
    exports = pathlib.Path(env.exports)
    shutil.copy(exports / "NinjaTrader Grid 2026-12-18 04-30 PM Executions.csv", exports / "the same export saved again.csv")
    second = steps.run(spark, env, settings)
    assert second["loaded"]["loaded"] == [] and second["loaded"]["skipped"] == []
    assert spark.table(env.table(ingest.BRONZE)).count() == rows
    assert text.render(report.facts(spark, env, settings)) == before


def test_exports_can_arrive_one_run_at_a_time(spark, tmp_path):
    env = config.Env(landing_root=str(tmp_path / "landing"), schema_prefix="later_")
    staging = tmp_path / "staging"
    sample.write_landing(staging)
    exports = pathlib.Path(env.exports)
    exports.mkdir(parents=True)
    steps.setup(spark, env)
    settings = steps.load_settings(env)
    for name in sorted(p.name for p in staging.iterdir() if "2026-12-11" in p.name):
        shutil.copy(staging / name, exports / name)
    steps.run(spark, env, settings)
    first = report.facts(spark, env, settings)
    assert first["fill_repeats"] == 0 and first["fill_conflicts"] == 0 and first["accounts_left_out"] == []
    assert text.render(first) == text.render(reference.facts(exports, settings))
    for name in sorted(p.name for p in staging.iterdir() if "2026-12-18" in p.name):
        shutil.copy(staging / name, exports / name)
    steps.run(spark, env, settings)
    assert text.render(report.facts(spark, env, settings)).replace("not a NinjaTrader export: 0", "not a NinjaTrader export: 1") == text.render(reference.facts(staging, settings))


def test_a_difference_nothing_explains_fails_the_run(spark, tmp_path):
    env, settings = fresh(spark, tmp_path, "bad_")
    path = pathlib.Path(env.exports) / "NinjaTrader Grid 2026-12-18 04-30 PM Trades.csv"
    lines = path.read_bytes().decode("utf-8").split("\r\n")
    n = next(i for i, line in enumerate(lines) if ",SIM-0204," in line and "2026-12-17" in line)
    parts = lines[n].split(",")
    parts[7] = f"{D(parts[7]) + D('0.25'):.2f}"  # NinjaTrader now says this trade closed one tick away from where the fill says
    lines[n] = ",".join(parts)
    path.write_bytes("\r\n".join(lines).encode("utf-8"))
    steps.run(spark, env, settings)
    (status,) = spark.table(env.table(gold.ACCOUNT_STATUS)).where("account = 'SIM-0204'").collect()
    assert (status["status"], status["only_in_journal"], status["only_in_ninjatrader"], status["counted"]) == ("unexplained", 1, 1, False)
    with pytest.raises(RuntimeError, match="trades match ninjatrader: differ with no known cause: …0204"):
        steps.gate(spark, env, settings=settings)
    assert report.facts(spark, env, settings)["unexplained_accounts"] == ["…0204"]


def test_without_a_trades_export_the_results_are_still_built_but_not_compared(spark, tmp_path):
    env, settings = fresh(spark, tmp_path, "alone_")
    for path in pathlib.Path(env.exports).glob("*Trades.csv"):
        path.unlink()
    steps.run(spark, env, settings)
    status = {r["account"]: r["status"] for r in spark.table(env.table(gold.ACCOUNT_STATUS)).collect()}
    assert status == {"SIM-0101": "not_compared", "SIM-0102": "not_compared", "SIM-0103": "not_compared", "SIM-0204": "not_compared", "SIM-0909": "held"}
    facts = report.facts(spark, env, settings)
    assert facts["nt_trades"] == 0 and facts["decisions"] > 100
    steps.gate(spark, env, settings=settings)
    assert text.render(facts) == text.render(reference.facts(env.exports, settings))
