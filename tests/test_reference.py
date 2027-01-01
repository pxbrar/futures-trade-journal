"""The plain-Python calculation against examples small enough to work by hand. No Spark."""
import datetime as dt
from decimal import Decimal as D

from journal import reference, settings

S = settings.load()
T0 = dt.datetime(2026, 12, 16, 9, 35, 0)


def fill(n, effect, action, qty, price, seconds=0, account="SIM-0101", commission="1.55", instrument="NQ MAR27"):
    local = T0 + dt.timedelta(seconds=seconds)
    return reference.Fill(account=account, execution_id=str(1000 + n), instrument=instrument, root=instrument.split()[0], action=action, effect=effect,
                          qty=qty, price=D(price), local=local, utc=S.to_utc(local), commission=D(commission) * qty)


def test_three_entries_one_exit_by_hand():
    # Buy 1 at 100.00, 2 at 100.25, 2 at 100.50, then sell all 5 at 104.50. NQ pays $20 a point.
    kept = reference.keep_positions([
        fill(1, "Entry", "Buy", 1, "100.00"), fill(2, "Entry", "Buy", 2, "100.25"), fill(3, "Entry", "Buy", 2, "100.50"),
        fill(4, "Exit", "Sell", 5, "104.50", seconds=9),
    ], S)
    assert [(lot.qty, lot.points, lot.gross) for lot in kept["lots"]] == [(1, D("4.50"), D("90.00")), (2, D("4.25"), D("170.00")), (2, D("4.00"), D("160.00"))]
    # Commission: $1.55 a contract on the way in and again on the way out.
    assert [lot.commission for lot in kept["lots"]] == [D("3.10"), D("6.20"), D("6.20")]
    assert sum(lot.net for lot in kept["lots"]) == D("404.50")
    (position,) = kept["positions"]
    assert (position.status, position.contracts, position.peak, position.side) == ("closed", 5, 5, "Long")
    assert position.avg_entry == D("100.30") and position.avg_exit == D("104.50")
    assert position.gross == D("420.00") and position.net == D("404.50")
    assert position.ticks == D("16.8")  # 4.20 points a contract, a quarter point a tick
    assert position.seconds_held == 9


def test_first_in_first_out_across_partial_exits():
    # Short 2 at 200.00 and 1 more at 199.00. Cover 1 at 198.00, then 2 at 197.00.
    kept = reference.keep_positions([
        fill(1, "Entry", "Sell", 2, "200.00"), fill(2, "Entry", "Sell", 1, "199.00", seconds=1),
        fill(3, "Exit", "Buy", 1, "198.00", seconds=5), fill(4, "Exit", "Buy", 2, "197.00", seconds=8),
    ], S)
    pairs = [(lot.entry.execution_id, lot.exit.execution_id, lot.qty, lot.points) for lot in kept["lots"]]
    assert pairs == [("1001", "1003", 1, D("2.00")), ("1001", "1004", 1, D("3.00")), ("1002", "1004", 1, D("2.00"))]
    assert len(kept["positions"]) == 1 and kept["positions"][0].peak == 3


def test_an_exit_with_no_entry_is_set_aside_not_guessed_at():
    # The export starts in the middle of a position: the first fill is an exit of 2. Then a normal round trip.
    kept = reference.keep_positions([
        fill(1, "Exit", "Sell", 2, "100.00"),
        fill(2, "Entry", "Buy", 1, "101.00", seconds=10), fill(3, "Exit", "Sell", 3, "102.00", seconds=20),
    ], S)
    assert [(u["execution_id"], u["qty"]) for u in kept["unmatched"]] == [("1001", 2), ("1003", 2)]
    (lot,) = kept["lots"]
    assert (lot.entry.execution_id, lot.exit.execution_id, lot.qty) == ("1002", "1003", 1)
    # Only the part of the exit that closed something pays commission into the lot: one contract of three.
    assert lot.commission == D("1.55") + D("1.55")
    assert [p.status for p in kept["positions"]] == ["closed"]


def test_an_open_position_is_not_a_result():
    kept = reference.keep_positions([fill(1, "Entry", "Buy", 2, "100.00"), fill(2, "Exit", "Sell", 1, "101.00", seconds=5)], S)
    (position,) = kept["positions"]
    assert position.status == "open" and position.open_qty == 1 and position.net == 0 and position.exit_kind == ""
    assert kept["open_contracts"] == 1 and len(kept["lots"]) == 1


def test_where_a_position_ended_against_the_plan():
    plan = {"target_ticks": 20, "target_tolerance_ticks": 1, "stop_ticks": 70, "stop_slippage_ticks": 4}
    kinds = {ticks: reference.exit_kind(D(ticks), plan) for ticks in ("20", "19", "18.5", "0", "-1", "-69.75", "-70", "-74", "-74.25")}
    assert kinds == {"20": "target", "19": "target", "18.5": "before_target", "0": "scratch", "-1": "before_stop", "-69.75": "before_stop",
                     "-70": "stop", "-74": "stop", "-74.25": "past_stop"}
    assert reference.exit_kind(D("5"), {}) == "win" and reference.exit_kind(D("-5"), {}) == "loss"


def test_copied_positions_become_one_decision_and_an_account_is_never_counted_twice():
    fills = []
    n = 0
    # Two decisions four seconds apart. Each is in three accounts, the followers one second behind the leader.
    for start, price in ((0, "300.00"), (4, "303.00")):
        for behind, account in ((0, "SIM-0101"), (1, "SIM-0102"), (1, "SIM-0103")):
            n += 2
            fills += [fill(n, "Entry", "Buy", 1, price, seconds=start + behind, account=account), fill(n + 1, "Exit", "Sell", 1, str(D(price) + 1), seconds=start + behind + 2, account=account)]
    positions = reference.keep_positions(fills, S)["positions"]
    reference.annotate(positions, S)
    decisions = reference.decide(positions, S)
    assert len(positions) == 6 and [(d["accounts"], d["contracts"]) for d in decisions] == [(3, 3), (3, 3)]
    assert [d["key"].split(":")[0] for d in decisions] == ["SIM-0101", "SIM-0101"]  # the leader opened first
    assert decisions[0]["net"] == 3 * (D("20.00") - D("3.10"))


def test_headline_numbers_by_hand():
    p = reference.performance([{"net": D(x)} for x in ("100", "-50", "-50", "200", "0", "-100")])
    assert (p["count"], p["wins"], p["losses"], p["flat"]) == (6, 2, 3, 1)
    assert p["win_rate"] == D(2) / 6 and p["net"] == D("100") and p["expectancy"] == D("100") / 6
    assert p["average_win"] == D("150") and p["average_loss"] == D("200") / 3
    assert p["profit_factor"] == D("1.5") and p["longest_losing_run"] == 2
    # Break even when wins x average win = losses x average loss: p = loss / (win + loss).
    assert p["breakeven_win_rate"] == (D("200") / 3) / (D("150") + D("200") / 3)


def test_the_plan_needs_this_win_rate():
    # Target 16 ticks, stop 24: before costs you must win 24 of every 40.
    positions = reference.keep_positions([fill(1, "Entry", "Buy", 1, "100.00"), fill(2, "Exit", "Sell", 1, "104.00", seconds=5)], S)["positions"]
    plan = reference.plan_breakeven(positions, S)
    assert plan["before_costs"] == D("0.6")
    # After costs: a win pays 16 x $5 - $3.10, a loss costs 24 x $5 + $3.10, so p = 123.10 / 200.
    assert plan["after_costs"] == D("123.10") / D("200")


def test_rules_for_every_account_and_an_accounts_own_line():
    import dataclasses

    s = dataclasses.replace(S, every_account={"starting_balance": 50000, "trailing_drawdown": 300}, accounts={"SIM-0102": {"trailing_drawdown": 1000}})
    assert s.account_rules("SIM-0101") == {"starting_balance": 50000, "trailing_drawdown": 300}
    assert s.account_rules("SIM-0102") == {"starting_balance": 50000, "trailing_drawdown": 1000}  # its own line first, the rest from every account
    # The same loss in three accounts: 16 points on one NQ contract is $320, and $3.10 commission makes $323.10.
    fills = []
    for n, account in enumerate(["SIM-0101", "SIM-0102", "SIM-0103"]):
        fills += [fill(10 * n + 1, "Entry", "Buy", 1, "100.00", account=account), fill(10 * n + 2, "Exit", "Sell", 1, "84.00", seconds=30, account=account)]
    table = {a["account"]: a for a in reference.account_table(reference.keep_positions(fills, s)["positions"], s)}
    assert {a["deepest_fall"] for a in table.values()} == {D("323.10")}
    assert table["SIM-0101"]["breaches"] == ["trailing_drawdown"] and table["SIM-0103"]["breaches"] == ["trailing_drawdown"]  # neither is named anywhere
    assert table["SIM-0102"]["breaches"] == []
    no_rules = {a["account"]: a for a in reference.account_table(reference.keep_positions(fills, S)["positions"], dataclasses.replace(S, accounts={}))}
    assert all(a["breaches"] == [] for a in no_rules.values())


def test_recent_form_falls_from_a_high_and_hold_times_by_hand():
    results = [("100", 10), ("-50", 20), ("-80", 30), ("200", 40), ("-30", 50), ("-30", 60), ("10", 70)]
    closed = [{"net": D(net), "seconds_held": seconds} for net, seconds in results]
    # Windows of three end at decisions 3 to 7 with nets -30, 70, 90, 140 and -50.
    assert reference.form(closed, 3) == {"window": 3, "last_decisions": 3, "last_wins": 1, "last_net": D("-50"),
                                         "best_net": D("140"), "best_ended_at": 6, "worst_net": D("-50"), "worst_ended_at": 7}
    short = reference.form(closed, 8)  # fewer decisions than the window: the last line still reads, and there is no full window to rank
    assert (short["last_decisions"], short["last_wins"], short["last_net"], short["best_ended_at"], short["worst_net"]) == (7, 3, D("120"), None, None)
    # Running total 100, 50, -30, 170, 140, 110, 120. Highs 100, 100, 100, 170, 170, 170, 170. So below a high at 2 to 3 and at 5 to 7.
    falls = reference.drawdowns(closed)
    assert falls["count"] == 2 and falls["now_below"] == D("50")
    assert falls["deepest"] == {"first_below": 2, "lowest_at": 3, "last_below": 3, "decisions_below": 2, "depth": D("130"), "recovered": True}
    assert falls["longest"] == {"first_below": 5, "lowest_at": 6, "last_below": 7, "decisions_below": 3, "depth": D("60"), "recovered": False}
    assert reference.form([], 3) is None and reference.drawdowns([]) == {"count": 0, "deepest": None, "longest": None, "now_below": D("0")}
    # Percentiles interpolate between neighbours: a quarter of the way from 10 to 20 to 30 to 40 is 17.5.
    assert [reference.percentile([10, 20, 30, 40], p) for p in (0.25, 0.5, 0.75)] == [17.5, 25.0, 32.5] and reference.percentile([7], 0.75) == 7.0
    held = reference.hold_times(closed)
    assert held["won"] == {"decisions": 3, "quarter_under": 25.0, "half_under": 40.0, "three_quarters_under": 55.0, "longest": 70}  # 10, 40, 70
    assert held["lost"] == {"decisions": 4, "quarter_under": 27.5, "half_under": 40.0, "three_quarters_under": 52.5, "longest": 60}  # 20, 30, 50, 60
