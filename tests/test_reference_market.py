"""The market-data analysis in plain Python, against examples small enough to work by hand. No Spark."""
import datetime as dt
from decimal import Decimal as D

import pytest

from journal import reference, settings
from journal import reference_market as rm

S = settings.load()
T0 = dt.datetime(2026, 12, 16, 14, 35, 0)  # UTC: 09:35 in Toronto


def bars(prints):
    """{second: bar} from (seconds after T0, high, low) or (seconds, price)."""
    out = {}
    for row in prints:
        seconds, high, low = row if len(row) == 3 else (row[0], row[1], row[1])
        out[T0 + dt.timedelta(seconds=seconds)] = {"high": D(str(high)), "low": D(str(low)), "first": D(str(low)), "last": D(str(high)), "volume": 1, "ticks": 1}
    return {("NQ", "2027-03"): out}


def position(side, entry, exit_, held, account="SIM-0101", n=1):
    fills = [reference.Fill(account=account, execution_id=str(1000 + n), instrument="NQ MAR27", root="NQ", action="Buy" if side == "Long" else "Sell", effect="Entry",
                            qty=1, price=D(entry), local=T0, utc=T0, commission=D("1.55")),
             reference.Fill(account=account, execution_id=str(1001 + n), instrument="NQ MAR27", root="NQ", action="Sell" if side == "Long" else "Buy", effect="Exit",
                            qty=1, price=D(exit_), local=T0 + dt.timedelta(seconds=held), utc=T0 + dt.timedelta(seconds=held), commission=D("1.55"))]
    (p,) = reference.keep_positions(fills, S)["positions"]
    return p


def decision_for(p):
    reference.annotate([p], S)
    (d,) = reference.decide([p], S)
    return d, {d["key"]: p}


# --------------------------------------------------------------------------- tick files


def write(path, lines):
    path.write_text("\r\n".join(lines) + "\r\n", encoding="utf-8")


def test_ticks_roll_up_to_seconds_and_the_fuller_file_wins_each_second(tmp_path):
    write(tmp_path / "NQ 03-27.Last.txt", [
        "20261216 143500 1000000;100.00;99.75;100.00;2", "20261216 143500 5000000;100.50;100.25;100.50;1", "20261216 143500 9000000;99.75;99.50;99.75;3",
        "20261216 143501 2000000;100.25;100.00;100.25;1",  # this file was cut off here: the next one has two more prints in this second
        "not a tick", "20261216 143502 0000000;100.10;100.00;100.10;1", "20261216 143503 0000000;100.00;99.75;100.00;0",
    ])
    write(tmp_path / "NQ 03-27.Last later.txt", [
        "20261216 143501 2000000;100.25;100.00;100.25;1", "20261216 143501 6000000;101.00;100.75;101.00;4", "20261216 143501 6000000;100.75;100.50;100.75;1",
    ])
    write(tmp_path / "NQ 03-27.Bid.txt", ["20261216 143500 1000000;1.00;1.00;1.00;1"])
    write(tmp_path / "ZZ 03-27.Last.txt", ["20261216 143500 1000000;1.00;1.00;1.00;1"])
    market = rm.read_bars(tmp_path, S)
    assert (market["tick_files"], market["tick_files_skipped"], market["tick_lines"], market["ticks_rejected"], market["bar_seconds"]) == (2, 2, 7, 3, 2)
    nq = market["bars"][("NQ", "2027-03")]
    first = nq[T0]
    assert (first["high"], first["low"], first["first"], first["last"], first["volume"], first["ticks"]) == (D("100.50"), D("99.75"), D("100.00"), D("99.75"), 6, 3)
    second = nq[T0 + dt.timedelta(seconds=1)]
    # Three prints from the later file, not one from the first. Two of them share a time: the higher price counts as the later.
    assert (second["ticks"], second["volume"], second["high"], second["low"], second["first"], second["last"]) == (3, 6, D("101.00"), D("100.25"), D("100.25"), D("101.00"))


# --------------------------------------------------------------------------- fills against the market


def test_a_fill_is_inside_outside_or_has_no_market_data():
    market = bars([(-1, 100.50, 100.00), (0, 101.00, 100.50), (2, 101.25, 101.00)])[("NQ", "2027-03")]
    fill = lambda n, price, seconds: reference.Fill("SIM-0101", str(n), "NQ MAR27", "NQ", "Buy", "Entry", 1, D(price), T0, T0 + dt.timedelta(seconds=seconds), D("1.55"))  # noqa: E731
    checked = rm.check_fills([fill(1, "100.25", 0), fill(2, "99.75", 0), fill(3, "99.50", 0), fill(4, "101.50", 0), fill(5, "100.00", 60)], {("NQ", "2027-03"): market}, S)
    # Two seconds either side, one tick of slack: the prints seen run from 100.00 to 101.25.
    assert checked["verdicts"] == {("SIM-0101", "1"): "inside", ("SIM-0101", "2"): "inside", ("SIM-0101", "3"): "outside", ("SIM-0101", "4"): "inside",
                                   ("SIM-0101", "5"): "no_market_data"}
    assert (checked["fills_inside"], checked["fills_outside"], checked["fills_no_market"]) == (3, 1, 1)


# --------------------------------------------------------------------------- excursions


def test_how_far_a_position_went_uses_only_the_seconds_between_its_fills():
    p = position("Long", "100.00", "101.00", held=10)
    market = bars([(0, 105.00, 95.00), (3, 100.75, 99.00), (6, 102.50, 100.25), (10, 110.00, 90.00), (12, 120.00, 80.00)])
    (e,) = rm.excursions([p], market, S).values()
    # The entry and exit seconds are left out: the fill happened somewhere inside them. Best 102.50, worst 99.00.
    assert e == {"covered": True, "mfe": D("10"), "mae": D("4"), "seconds": 2}
    short = position("Short", "100.00", "101.00", held=10, n=5)
    (e,) = rm.excursions([short], market, S).values()
    assert (e["mfe"], e["mae"]) == (D("4"), D("10"))  # the same prints, the other way round
    (e,) = rm.excursions([p], bars([(0, 100, 100), (10, 101, 101)]), S).values()
    assert (e["mfe"], e["mae"], e["seconds"]) == (D("4"), D("0"), 0)  # nothing in between: only its own result
    (e,) = rm.excursions([p], {}, S).values()
    assert e == {"covered": False, "mfe": None, "mae": None, "seconds": 0}


# --------------------------------------------------------------------------- replay


def replay_cell(result, target, stop):
    (cell,) = [r for r in result["replay"] if (r["target"], r["stop"]) == (target, stop)]
    return cell


def test_replay_takes_whichever_comes_first_and_needs_the_market_to_trade_through():
    d, leaders = decision_for(position("Long", "100.00", "100.25", held=2))
    # Ticks from the entry at 100.00: +8 is 102.00, +12 is 103.00, -12 is 97.00, -16 is 96.00.
    market = bars([(1, 100.50, 100.00), (5, 102.00, 100.50), (9, 102.25, 101.00), (20, 101.00, 96.50), (30, 103.50, 100.00), (40, 100.00, 95.00)])
    result = rm.replay([d], leaders, market, S)
    assert result["replayed"] == 1 and result["as_traded_ticks"] == D("1")
    # Target 8: 102.00 at five seconds only touches it. 102.25 at nine seconds trades through. No stop has been reached by then.
    assert {k: replay_cell(result, 8, 12)[k] for k in ("targets", "stops", "timeouts")} == {"targets": 1, "stops": 0, "timeouts": 0}
    assert replay_cell(result, 8, 12)["expectancy_ticks"] == D("8")
    # Target 12 is first passed at 30 seconds (103.50). A 12-tick stop (97.00) went at 20 seconds, before it.
    assert (replay_cell(result, 12, 12)["stops"], replay_cell(result, 12, 12)["expectancy_ticks"]) == (1, D("-12"))
    # A 16-tick stop (96.00) was not reached until 40 seconds, after the target at 30.
    assert (replay_cell(result, 12, 16)["targets"], replay_cell(result, 12, 16)["expectancy_ticks"]) == (1, D("12"))
    # Target 16 (104.00) is never passed, and a 24-tick stop (94.00) never reached: closed at the last price seen, 100.00.
    assert (replay_cell(result, 16, 24)["timeouts"], replay_cell(result, 16, 24)["expectancy_ticks"]) == (1, D("0"))


def test_replay_counts_target_and_stop_in_the_same_second_as_the_stop_and_skips_entries_with_no_data():
    d, leaders = decision_for(position("Short", "100.00", "99.75", held=2))
    result = rm.replay([d], leaders, bars([(3, 103.00, 97.00)]), S)  # a short: 97.00 is +12, 103.00 is -12
    cell = replay_cell(result, 8, 12)
    assert (cell["targets"], cell["stops"], cell["same_second"], cell["expectancy_ticks"]) == (0, 1, 1, D("-12"))
    assert rm.replay([d], leaders, bars([(400, 103.00, 97.00)]), S) == {"replay": [], "replayed": 0, "as_traded_ticks": None}  # nothing within a minute of the entry


# --------------------------------------------------------------------------- context


def test_trend_and_volatility_rank_use_only_completed_minutes():
    start = dt.datetime(2026, 12, 16, 14, 0, 0)
    one_contract = {}
    for minute in range(60):  # a steady climb of one point a minute, each minute one point wide, then a wide last minute
        wide = 8 if minute == 59 else 1
        one_contract[start + dt.timedelta(minutes=minute)] = {"high": D(100 + minute + wide), "low": D(100 + minute), "first": D(100 + minute), "last": D(100 + minute + 1), "volume": 1, "ticks": 1}
    features = rm.minute_features(one_contract, S)
    assert features[start + dt.timedelta(minutes=19)]["trend"] is None  # fewer than 21 minutes so far
    assert features[start + dt.timedelta(minutes=30)]["trend"] == "up"
    assert features[start + dt.timedelta(minutes=37)]["volatility_rank"] is None  # the ten-minute total exists from the tenth minute: 29 of them so far
    assert features[start + dt.timedelta(minutes=38)]["_rank"] == (30, 30)  # 30 totals, all the same, so all are at or below
    assert features[start + dt.timedelta(minutes=59)]["_rank"] == (51, 51) and features[start + dt.timedelta(minutes=59)]["volatility_rank"] == 100.0
    assert rm.below((30, 30), 40) is False and rm.below((11, 30), 40) is True and rm.below((12, 30), 40) is False and rm.below(None, 40) is None

    entry = start + dt.timedelta(minutes=45, seconds=20)
    p = position("Long", "145.00", "146.00", held=5)
    p.opened = entry
    d, leaders = decision_for(p)
    seen = rm.context([d], leaders, {("NQ", "2027-03"): one_contract}, S)[d["key"]]
    # The minute before the entry: trend up, and volatility at the top of its range. The sample plan wants rank below 40 and with the trend.
    assert (seen["trend"], seen["alignment"], seen["volatility_band"], seen["conditions"], seen["condition_breaches"]) == ("up", "with the trend", "80 or above", "not met", ["volatility_too_high"])
    nothing = rm.context([d], leaders, {}, S)[d["key"]]
    assert (nothing["alignment"], nothing["volatility_band"], nothing["conditions"]) == ("not known", "not known", "not known")


def test_the_weighted_average_is_what_it_says():
    # Span 3: decay 1/2. Over closes 10, 20, 30 the weights are 1/4, 1/2, 1: (2.5 + 10 + 30) / 1.75.
    assert rm._average([10.0, 20.0, 30.0], 3) == pytest.approx(42.5 / 1.75)
    assert rm._average([5.0] * 50, 9) == pytest.approx(5.0)


# --------------------------------------------------------------------------- day rules, Monte Carlo


def decisions_from(days):
    out = []
    for day, nets in days.items():
        for n, net in enumerate(nets, start=1):
            out.append({"status": "closed", "trade_date": day, "leader_net": D(net), "net": D(net), "number_in_day": n})
    return out


def test_day_rules_by_hand():
    # Day one: win, loss, loss, win, loss. Day two: loss, win.
    rows = {(r["rule"], None if r["value"] is None else int(r["value"])): r for r in rm.day_rules(decisions_from({1: [100, -50, -50, 300, -200], 2: [-250, 100]}), S)}
    assert (rows[("as traded", None)]["decisions"], rows[("as traded", None)]["net"]) == (7, D("-50"))
    assert (rows[("max_decisions_per_day", 2)]["decisions"], rows[("max_decisions_per_day", 2)]["net"]) == (4, D("-100"))  # 100 - 50, -250 + 100
    assert (rows[("stop_after_consecutive_losses", 1)]["decisions"], rows[("stop_after_consecutive_losses", 1)]["net"]) == (3, D("-200"))  # 100 - 50, then -250
    assert (rows[("stop_after_consecutive_losses", 2)]["decisions"], rows[("stop_after_consecutive_losses", 2)]["net"]) == (5, D("-150"))  # day one stops after its second loss
    # Down 200 at some point: day one never is before its last trade, day two is after its first.
    assert (rows[("stop_after_daily_loss", 200)]["decisions"], rows[("stop_after_daily_loss", 200)]["net"]) == (6, D("-150"))
    assert rows[("stop_after_daily_loss", 200)]["dropped"] == 1 and rows[("stop_after_daily_loss", 200)]["wins"] == 2


def test_monte_carlo_draws_are_fixed_by_the_seed_and_the_percentile_is_linear():
    assert [rm.draw(7, 0, step, 10) for step in range(5)] == [rm.draw(7, 0, step, 10) for step in range(5)]
    assert len({rm.draw(7, path, 0, 1000) for path in range(50)}) > 40 and all(0 <= rm.draw(7, 3, s, 10) < 10 for s in range(100))
    assert rm.percentile([1.0, 2.0, 3.0, 4.0], 0.5) == 2.5 and rm.percentile([1.0, 2.0, 3.0, 4.0], 0.25) == 1.75 and rm.percentile([5.0], 0.95) == 5.0
    always_win = rm.monte_carlo(decisions_from({1: [100, 100]}), S)
    assert always_win["final"] == {p: 10000.0 for p in (5, 25, 50, 75, 95)} and always_win["ended_ahead"] == 1.0 and always_win["deepest_fall"][95] == 0.0
    assert always_win["evaluation"]["passed"] == 1.0  # the sample's evaluation passes at 3,000
    always_lose = rm.monte_carlo(decisions_from({1: [-100]}), S)
    assert always_lose["evaluation"] == {"profit_target": 3000.0, "trailing_drawdown": 2500.0, "passed": 0.0, "failed": 1.0, "neither": 0.0}
    assert rm.monte_carlo([], S) is None


def test_the_interval_for_a_win_rate():
    low, high = reference.wilson(50, 100)
    assert low == pytest.approx(0.4038, abs=0.0005) and high == pytest.approx(0.5962, abs=0.0005)  # the textbook value for 50 of 100
    low, high = reference.wilson(0, 10)
    assert low == pytest.approx(0.0, abs=1e-12) and 0.25 < high < 0.31


# --------------------------------------------------------------------------- each account against its evaluation rules


def trades(account, rows):
    """Closed one-lot long positions from (day, seconds after T0, entry, exit, seconds held). Execution IDs follow the order given."""
    fills = []
    for n, (day, seconds, entry, exit_, held) in enumerate(rows):
        opened = T0 + dt.timedelta(days=day, seconds=seconds)
        for effect, action, price, at in (("Entry", "Buy", entry, opened), ("Exit", "Sell", exit_, opened + dt.timedelta(seconds=held))):
            fills.append(reference.Fill(account=account, execution_id=str(2000 + 2 * n + (effect == "Exit")), instrument="NQ MAR27", root="NQ", action=action, effect=effect,
                                        qty=1, price=D(price), local=at, utc=at, commission=D("1.55")))
    return reference.keep_positions(fills, S)["positions"]


def test_an_evaluation_passes_on_a_day_that_closes_at_the_target_once_enough_days_are_traded():
    import dataclasses

    s = dataclasses.replace(S, accounts={}, every_account={"starting_balance": 50000, "profit_target": 500, "trailing_drawdown": 400, "min_trading_days": 2})
    # One NQ contract: $20 a point, $3.10 commission a round trip.
    positions = (
        trades("SIM-0101", [(0, 0, "100.00", "115.00", 30), (0, 60, "100.00", "111.00", 30), (1, 0, "100.00", "100.50", 30)])  # +296.90, +216.90, then +6.90 the next day
        + trades("SIM-0102", [(0, 0, "100.00", "79.00", 30), (1, 0, "100.00", "150.00", 30)])  # -423.10, then +996.90 the next day
        + trades("SIM-0103", [(0, 0, "100.00", "95.00", 30)])  # -103.10
    )
    got = rm.evaluation(positions, {}, s)
    first, second = T0.date().isoformat(), (T0 + dt.timedelta(days=1)).date().isoformat()
    # SIM-0101 is past the target on its first day, but one day is not two. It passes when the second day closes above the target.
    assert (got["SIM-0101"]["status"], got["SIM-0101"]["status_on"], got["SIM-0101"]["made"], got["SIM-0101"]["days"]) == ("passed", second, D("520.70"), 2)
    assert got["SIM-0101"]["room"] == D("400.00") and got["SIM-0101"]["basis"] == "closed" and got["SIM-0101"]["room_live"] is None
    # SIM-0102 fell $423.10 from its high on the first day. What it made afterwards does not undo that.
    assert (got["SIM-0102"]["status"], got["SIM-0102"]["status_on"], got["SIM-0102"]["made"], got["SIM-0102"]["deepest_fall"]) == ("failed", first, D("573.80"), D("423.10"))
    assert (got["SIM-0103"]["status"], got["SIM-0103"]["status_on"], got["SIM-0103"]["made"], got["SIM-0103"]["room"]) == ("open", None, D("-103.10"), D("296.90"))
    # One day is enough when no minimum is set, and an account with neither a target nor a drawdown is not evaluated.
    no_minimum = dataclasses.replace(s, every_account={"starting_balance": 50000, "profit_target": 500})
    assert (rm.evaluation(positions, {}, no_minimum)["SIM-0101"]["status_on"], rm.evaluation(positions, {}, no_minimum)["SIM-0102"]["status"]) == (first, "passed")
    assert rm.evaluation(positions, {}, dataclasses.replace(s, every_account={"starting_balance": 50000})) == {}


def test_open_profit_raises_the_high_a_trailing_drawdown_is_measured_from():
    import dataclasses

    s = dataclasses.replace(S, accounts={}, every_account={"starting_balance": 50000, "profit_target": 1000, "trailing_drawdown": 400})
    positions = trades("SIM-0101", [(0, 0, "100.00", "101.00", 60), (0, 120, "100.00", "96.00", 60)])  # +16.90, then -83.10
    # The first trade was 12 points ahead before it closed 1 ahead. The second was 9 points behind before it closed 4 behind.
    market = bars([(10, "112.00", "99.00"), (130, "100.25", "91.00")])
    went = rm.excursions(positions, market, s)
    assert [(went[p.key]["mfe"], went[p.key]["mae"]) for p in positions] == [(D("48"), D("4")), (D("1"), D("36"))]
    live = rm.evaluation(positions, went, s)["SIM-0101"]
    # High: 50,000 + 12 points = 50,240. Worst point of the second trade: 50,016.90 - 9 points = 49,836.90. That is 403.10 below the high,
    # which is 3.10 past a limit of 400. It is an estimate, so it is reported and the status stays with the closed trades, which only fell 83.10.
    assert (live["basis"], live["status"], live["status_on"], live["deepest_fall"]) == ("live", "open", None, D("83.10"))
    assert (live["closest_live"], live["closest_on"]) == (D("-3.10"), T0.date().isoformat())
    assert live["room"] == D("316.90") and live["room_live"] == D("93.80")  # 400 less the fall from each high to the balance now, 49,933.80
    # Without ticks there is no estimate at all.
    closed = rm.evaluation(positions, rm.excursions(positions, {}, s), s)["SIM-0101"]
    assert (closed["basis"], closed["status"], closed["deepest_fall"], closed["room"]) == ("closed", "open", D("83.10"), D("316.90"))
    assert (closed["room_live"], closed["closest_live"], closed["closest_on"]) == (None, None, None)
    # A fall on closed trades is a fact and does fail the account: the same two trades against a limit of 80.
    strict = dataclasses.replace(s, every_account={"starting_balance": 50000, "profit_target": 1000, "trailing_drawdown": 80})
    failed = rm.evaluation(positions, went, strict)["SIM-0101"]
    assert (failed["status"], failed["status_on"], failed["closest_live"]) == ("failed", T0.date().isoformat(), D("-323.10"))
