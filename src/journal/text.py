"""The run as plain text, one fact per line.

Both calculations print through this file: the Spark job builds the facts from
its tables, the plain-Python check builds them from its own loops, and the two
printouts can be compared line by line.
"""
from __future__ import annotations

import datetime as dt
from decimal import ROUND_HALF_UP, Decimal

KIND_WORDS = {
    "target": "at the target", "before_target": "in profit, before the target", "scratch": "at the entry price",
    "before_stop": "at a loss, before the stop", "stop": "at the stop", "past_stop": "past the stop",
    "win": "in profit", "loss": "at a loss",
}
RULE_WORDS = {
    "size_within_plan": "position larger than the plan allows",
    "entry_in_window": "opened outside the plan's hours",
    "cool_off_after_loss": "opened too soon after a loss",
    "max_positions_per_day": "more positions in a day than the plan allows",
    "loss_within_stop": "loss went past the stop by more than the allowed slippage",
}
CONDITION_WORDS = {"volatility_too_high": "volatility rank at or above the plan's limit", "not_with_trend": "not with the trend"}
AFTER_ORDER = ["first of the day", "after a win", "after a loss, waited", "after a loss, re-entered fast"]
ALIGNMENT_ORDER = ["with the trend", "against the trend", "no clear trend", "not known"]
CONDITIONS_ORDER = ["met", "not met", "not known", "no conditions set"]
NUMBER_ORDER = ["1st", "2nd", "3rd", "4th or later"]
CHECK_WORDS = {
    "trades_match_ninjatrader": "every trade matches NinjaTrader", "no_account_held": "no account left out", "no_fill_rejected": "no fill rejected",
    "no_exit_without_entry": "no exit without an entry", "fills_where_the_market_traded": "fills are where the market traded",
    "no_tick_rejected": "no tick line rejected", "positions_have_market_data": "every position has market data",
    "two_calculations_agree": "the two calculations agree",
}


def _d(value) -> Decimal | None:
    if value is None:
        return None
    return value if isinstance(value, Decimal) else Decimal(str(value))


def money(value) -> str:
    value = _d(value)
    if value is None:
        return "n/a"
    q = value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return f"-${-q:,.2f}" if q < 0 else f"${q:,.2f}"


def pct(value) -> str:
    value = _d(value)
    return "n/a" if value is None else f"{(value * 100).quantize(Decimal('0.1'), rounding=ROUND_HALF_UP)}%"


def num(value, places: str = "0.01") -> str:
    value = _d(value)
    return "n/a" if value is None else f"{value.quantize(Decimal(places), rounding=ROUND_HALF_UP)}"


def signed(value, places: str = "0.01") -> str:
    value = _d(value)
    if value is None:
        return "n/a"
    q = value.quantize(Decimal(places), rounding=ROUND_HALF_UP)
    return f"+{q}" if q > 0 else f"{q}"


def when(value) -> str:
    return "n/a" if value is None else value.strftime("%Y-%m-%d %H:%M:%S") if isinstance(value, dt.datetime) else str(value)


def band_order(rows: list[dict]) -> list[str]:
    """Volatility bands in rising order: 'below 40', '40 to 80', '80 or above', 'not known'."""
    rank = lambda name: 0 if name.startswith("below") else 1 if " to " in name else 2 if name.endswith("above") else 3  # noqa: E731
    return sorted((str(r["group"]) for r in rows), key=rank)


def rule_words(rule: str, value) -> str:
    if rule == "max_decisions_per_day":
        return f"at most {num(value, '1')} decisions a day"
    if rule == "stop_after_consecutive_losses":
        return f"stop for the day after {num(value, '1')} {'loss' if _d(value) == 1 else 'losses in a row'}"
    if rule == "stop_after_daily_loss":
        return f"stop for the day once down {money(value)}"
    return "as traded"


def _performance(label: str, p: dict) -> list[str]:
    return [
        f"{label}: {p['count']}, won {p['wins']}, lost {p['losses']}, flat {p['flat']}",
        f"  win rate: {pct(p['win_rate'])}, with this few the true rate is plausibly between {pct(p['win_rate_low'])} and {pct(p['win_rate_high'])}",
        f"  average win: {money(p['average_win'])}, average loss: {money(p['average_loss'])}, win to loss: {num(p['payoff'])}",
        f"  win rate needed to break even at those averages: {pct(p['breakeven_win_rate'])}",
        f"  net: {money(p['net'])}, per {label.split()[0].rstrip('s')}: {money(p['expectancy'])}, profit factor: {num(p['profit_factor'])}",
        f"  largest win: {money(p['largest_win'])}, largest loss: {money(p['largest_loss'])}, longest run of losses: {p['longest_losing_run']}",
    ]


def ordered(rows: list[dict], order: list[str] | None) -> list[dict]:
    order = order or []
    return sorted(rows, key=lambda r: (order.index(str(r["group"])) if str(r["group"]) in order else len(order), str(r["group"])))


def _table(title: str, rows: list[dict], words: dict | None = None, order: list[str] | None = None) -> list[str]:
    lines = [title]
    for r in ordered(rows, order or (list(words) if words else None)):
        name = (words or {}).get(str(r["group"]), str(r["group"]))
        lines.append(f"  {name}: {r['count']}, win rate {pct(r['win_rate'])}, net {money(r['net'])}, each {money(r['expectancy'])}")
    return lines


def by_the_tape(e: dict) -> str:
    """The open-profit estimate in words, or nothing when there is none. It is an estimate and it says so when it matters."""
    if e.get("closest_live") is None or e.get("closest_on") is None or e["status"] == "failed":  # a failure on closed trades needs no estimate beside it
        return ""
    if e["closest_live"] > 0:
        return f"By the tape the closest it came was {money(e['closest_live'])} above the threshold, on {e['closest_on']}."
    return f"By the tape it was {money(-e['closest_live'])} past the threshold for a moment on {e['closest_on']}: an estimate, and the account's own record decides."


def evaluation_line(e: dict) -> str:
    """One account against its evaluation rules, in words. Both reports use this. The status is from closed trades."""
    if e["status"] == "failed":
        head = f"failed on {e['status_on']}: its deepest fall from a high on closed trades was {money(e['deepest_fall'])} against a limit of {money(e['trailing_drawdown'])}."
    else:
        net = f"net {money(e['made'])}" + ("" if e["profit_target"] is None else f" against a target of {money(e['profit_target'])}")
        days = f"{e['days']} trading {'day' if e['days'] == 1 else 'days'}" + (f" ({e['min_trading_days']} needed)" if e["min_trading_days"] else "")
        if e["status"] == "passed":
            head = f"passed on {e['status_on']}: {net}, {days}."
        else:
            room = ""
            if e["room"] is not None:
                room = f", {money(e['room'])} above the trailing threshold on closed trades"
                if e["room_live"] is not None:
                    room += f" and {money(e['room_live'])} with open profit counted"
            head = f"open: {net}, {days}{room}."
    return " ".join(x for x in (head, by_the_tape(e)) if x)


OUTCOME_ORDER = ["won", "lost", "flat"]


def form_lines(f: dict) -> list[str]:
    """Recent form, falls from a high and time in a trade. These come from SQL in the job and from loops in plain Python."""
    lines = []
    recent = f.get("form")
    if recent:
        lines += ["", "RECENT FORM", f"last {recent['last_decisions']} decisions: won {recent['last_wins']} ({pct(Decimal(recent['last_wins']) / recent['last_decisions'])}), net {money(recent['last_net'])}"]
        if recent["best_ended_at"] is not None:
            lines.append(f"best {recent['window']} in a row: net {money(recent['best_net'])}, ending at decision {recent['best_ended_at']}")
            lines.append(f"worst {recent['window']} in a row: net {money(recent['worst_net'])}, ending at decision {recent['worst_ended_at']}")
    falls = f.get("drawdowns")
    if falls and falls["count"]:
        deepest, longest = falls["deepest"], falls["longest"]
        lines += ["", "FALLS FROM A HIGH", f"times below a high: {falls['count']}, below the high now by {money(falls['now_below'])}"]
        lines.append(
            f"deepest: {money(deepest['depth'])}, below from decision {deepest['first_below']} to {deepest['last_below']}, lowest at {deepest['lowest_at']}, "
            f"{'back at the high afterwards' if deepest['recovered'] else 'not back at the high yet'}"
        )
        lines.append(f"longest: {longest['decisions_below']} decisions below a high, from decision {longest['first_below']}, {'back at the high afterwards' if longest['recovered'] else 'not back at the high yet'}")
    held = f.get("hold_times") or {}
    if held:
        lines += ["", "TIME IN A TRADE, SECONDS"]
        for outcome in [o for o in OUTCOME_ORDER if o in held]:
            h = held[outcome]
            lines.append(f"  {outcome}: {h['decisions']}, a quarter within {num(h['quarter_under'], '0.1')}, half within {num(h['half_under'], '0.1')}, "
                         f"three quarters within {num(h['three_quarters_under'], '0.1')}, longest {h['longest']}")
    return lines


def render(f: dict, title: str = "", checks: list[dict] | None = None) -> str:
    c = f["compare"]
    status = ", ".join(f"{n} {s.replace('_', ' ')}" for s, n in sorted(f["account_status"].items())) or "none"
    lines = [
        f"FUTURES TRADE JOURNAL{', ' + title if title else ''}",
        f"plan: {f['plan_name'] or 'none'}",
        "",
        "WHAT WAS READ",
        f"files read: {f['files']}, not a NinjaTrader export: {f['files_skipped']}",
        f"fill rows: {f['fill_rows']}, repeated across exports: {f['fill_repeats']}, changed between exports: {f['fill_conflicts']}",
        f"fills used: {f['fills']}, rejected: {f['fills_rejected']}",
        f"accounts: {f['accounts']}, instruments: {', '.join(f['instruments']) or 'none'}",
        f"first fill: {when(f['first_fill'])}, last fill: {when(f['last_fill'])}",
        f"trade dates: {f['trade_dates']}",
        "",
        "DOES IT AGREE WITH NINJATRADER",
        f"lots built from fills: {f['lots']}, net {money(f['lots_net'])}",
        f"NinjaTrader trade rows: {f['nt_rows']}, as trades {f['nt_trades']}, rejected {f['nt_rejected']}",
        f"the same on both sides: {c['matching']}, differing: {c['differing']}, only in the journal: {c['only_in_journal']}, only in NinjaTrader: {c['only_in_ninjatrader']}",
        f"accounts: {status}",
        f"left out of the results below: {', '.join(f['accounts_left_out']) or 'none'}",
        f"exits with no entry in the data: {f['unmatched_exits']}, contracts still open: {f['open_contracts']}",
    ]
    if f["nt_excursion_rows"]:
        usable = "not usable" if f["nt_excursion_same"] * 2 > f["nt_excursion_rows"] else "usable"
        lines.append(f"NinjaTrader's MAE and MFE columns: {usable}, identical on {f['nt_excursion_same']} of {f['nt_excursion_rows']} rows")
    lines += [
        "",
        "MARKET DATA",
        f"tick files read: {f['tick_files']}, not usable market data: {f['tick_files_skipped']}",
        f"tick lines used: {f['tick_lines']}, rejected: {f['ticks_rejected']}",
        f"seconds with prints: {f['bar_seconds']}, trade dates covered: {f['market_trade_dates']}",
        f"fills at a price the market traded around that second: {f['fills_inside']}, outside it: {f['fills_outside']}, no market data then: {f['fills_no_market']}",
        "",
        "RESULTS",
        f"closed positions: {f['positions']}, decisions: {f['decisions']}, copied to more than one account: {f['decisions_copied']}, most accounts in one decision: {f['largest_copy']}",
        f"positions still open: {f['positions_open']}",
        f"contracts: {f['contracts']}, before commission: {money(f['gross'])}, commission: {money(f['commission'])}",
    ]
    lines += _performance("decisions", f["by_decision"])
    lines += _performance("positions", f["by_position"])
    lines.append(f"median seconds in a trade: {num(f['median_seconds_held'], '1')}")
    lines.append(f"average gap between copied entries, in ticks: {num(f['copy_spread_ticks'])}")
    lines += form_lines(f)
    if f["plan"]:
        plan = f["plan"]
        lines += ["", "THE PLAN"]
        lines.append(f"target {num(plan['target_ticks'], '1')} ticks, stop {num(plan['stop_ticks'], '1')} ticks")
        lines.append(f"win rate the plan needs to break even: {pct(plan['before_costs'])} before commission, {pct(plan['after_costs'])} after")
    lines += [""] + _table("HOW DECISIONS ENDED", f["exit_kinds"], KIND_WORDS)
    lines += [""] + _table("BY NUMBER IN THE DAY", f["number_in_day"], order=NUMBER_ORDER)
    lines += [""] + _table("BY HALF HOUR OF ENTRY", f["half_hours"])
    lines += [""] + _table("BY DIRECTION", f["sides"])
    lines += [""] + _table("BY SESSION", f["sessions"])
    lines += [""] + _table("BY WHAT CAME BEFORE", f["after"], order=AFTER_ORDER)
    lines += [""] + _table("BY NUMBER OF ACCOUNTS", f["copies"])
    lines += [""] + _table("BY TRADE DATE", f["dates"])
    lines += ["", "PLAN RULES"]
    for rule in f["rules_checked"]:
        lines.append(f"  {RULE_WORDS[rule]}: {f['rules'].get(rule, 0)}")
    if not f["rules_checked"]:
        lines.append("  none set")

    lines += ["", "ENTRY CONDITIONS, MEASURED FROM ONE-MINUTE BARS"] + _table("were the plan's conditions met", f["conditions"], order=CONDITIONS_ORDER)[1:]
    for breach, times in f["condition_breaches"].items():
        lines.append(f"  missed, {CONDITION_WORDS.get(breach, breach)}: {times}")
    lines += _table("BY TREND AT ENTRY", f["alignment"], order=ALIGNMENT_ORDER)
    lines += _table("BY VOLATILITY RANK AT ENTRY", f["volatility_bands"], order=band_order(f["volatility_bands"]))

    heat = f["heat"]
    lines += ["", "HOW FAR TRADES WENT, IN TICKS, ONE ACCOUNT PER DECISION"]
    lines.append(f"decisions with market data: {heat['measured']} of {f['decisions']}")
    lines.append(f"winners: {heat['winners']}, median worst point against them: {num(heat['winner_heat_median'])}, median share of the best point kept: {pct(heat['winner_captured_median'])}")
    for band in heat["winners_within"]:
        lines.append(f"  winners never more than {band['ticks']} ticks against: {band['winners']}")
    lines.append(f"losers: {heat['losers']}, median best point in their favour: {num(heat['loser_best_median'])}")
    if heat["losers_ahead_half_target"] is not None:
        lines.append(f"  losers that were first ahead by half the target or more: {heat['losers_ahead_half_target']}")

    lines += ["", "THE SAME ENTRIES WITH OTHER TARGETS AND STOPS, TICKS PER CONTRACT"]
    lines.append(f"decisions replayed: {f['replayed']}, as traded: {signed(f['as_traded_ticks'])} each, commission: {num(f['commission_ticks'])} a contract")
    for r in f["replay"]:
        lines.append(
            f"  target {r['target']}, stop {r['stop']}: target first {r['targets']}, stop first {r['stops']}, neither {r['timeouts']}, "
            f"target rate {pct(r['win_rate'])}, {signed(r['expectancy_ticks'])} each"
        )

    lines += ["", "ONE ACCOUNT TAKING EVERY DECISION ONCE, UNDER DAY RULES"]
    for r in f["day_rules"]:
        lines.append(f"  {rule_words(r['rule'], r['value'])}: kept {r['decisions']}, dropped {r['dropped']}, won {pct(r['win_rate'])}, net {money(r['net'])}")

    mc = f["monte_carlo"]
    lines += ["", "THE SAME DECISIONS DRAWN AGAIN AT RANDOM"]
    if mc is None:
        lines.append("no closed decisions to draw from")
    else:
        lines.append(f"{mc['paths']} paths of {mc['decisions']} decisions, drawn from {mc['drawn_from']}")
        lines.append(f"result after {mc['decisions']} decisions: 5% of paths below {money(mc['final'][5])}, half below {money(mc['final'][50])}, 5% above {money(mc['final'][95])}")
        lines.append(f"paths that ended ahead: {pct(mc['ended_ahead'])}")
        lines.append(f"deepest fall from a high: half of paths {money(mc['deepest_fall'][50])} or more, 5% of paths {money(mc['deepest_fall'][95])} or more")
        if mc["evaluation"]:
            e = mc["evaluation"]
            lines.append(
                f"an account that passes at {money(e['profit_target'])} and fails at a {money(e['trailing_drawdown'])} fall from its high: "
                f"passed {pct(e['passed'])}, failed {pct(e['failed'])}, neither {pct(e['neither'])}"
            )

    lines += ["", "ACCOUNTS, CLOSED TRADES ONLY"]
    for a in f["account_table"]:
        breaches = f", rules reached: {', '.join(a['breaches'])}" if a["breaches"] else ""
        lines.append(
            f"  {a['alias']}: {a['positions']} positions on {a['days']} {'day' if a['days'] == 1 else 'days'}, net {money(a['net'])}, high {money(a['peak'])}, "
            f"deepest fall from a high {money(a['deepest_fall'])}, worst day {money(a['worst_day'])}{breaches}"
        )
    evaluated = [a for a in f["account_table"] if a.get("evaluation")]
    if evaluated:
        lines += ["", "EVALUATION RULES, ACCOUNT BY ACCOUNT", "a status comes from closed trades. open profit is an estimate from the tick data, made where ticks cover every trade of an account"]
        lines += [f"  {a['alias']}: {evaluation_line(a['evaluation'])}" for a in evaluated]
    if checks:
        lines += ["", "CHECKS"]
        for check in checks:
            shown = "warn" if check["status"] == "fail" and check["severity"] == "warn" else check["status"]
            lines.append(f"  {shown:<4}  {CHECK_WORDS.get(check['name'], check['name'])}: {check['observed']}")
    return "\n".join(lines)
