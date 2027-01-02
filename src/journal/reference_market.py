"""The market-data analysis again, in plain Python.

The second calculation for everything in market.py, analysis.py and stats.py.
It reads the tick files themselves, line by line, keeps a dict of one-second
bars, and answers each question with a loop. It imports nothing from the Spark
modules.
"""
from __future__ import annotations

import datetime as dt
import hashlib
from collections import defaultdict
from decimal import Decimal
from zoneinfo import ZoneInfo

from . import exports
from .reference import Fill, Position, performance
from .settings import Settings

ZERO = Decimal("0")
MINUTE = dt.timedelta(minutes=1)
SECOND = dt.timedelta(seconds=1)


# --------------------------------------------------------------------------- ticks to one-second bars


def read_bars(folder, settings: Settings) -> dict:
    """Every tick file in a folder as {(root, month): {second: bar}}, where a bar is
    {high, low, first, last, volume, ticks}. Across overlapping files, the file with the most
    prints in a second supplies that second, and the later file wins a tie."""
    zone = settings.analysis["market"]["time_zone"]
    stats = {"tick_files": 0, "tick_files_skipped": 0, "tick_lines": 0, "ticks_rejected": 0}
    merged: dict[tuple, dict] = defaultdict(dict)
    for path in exports.list_market(folder):
        described = exports.market_file(path.name)
        if described is None or described[0] != "last" or described[1] not in settings.instruments:
            stats["tick_files_skipped"] += 1
            continue
        stats["tick_files"] += 1
        _kind, root, month = described
        tick_size = settings.instruments[root].tick_size
        bars: dict[dt.datetime, dict] = {}
        with open(path, encoding="utf-8") as f:
            for line in f:
                if not line.strip():
                    continue
                parsed = exports.tick(line)
                if parsed is None or parsed[1] <= 0 or parsed[1] % tick_size != 0 or parsed[2] <= 0:
                    stats["ticks_rejected"] += 1
                    continue
                stats["tick_lines"] += 1
                when, price, volume = parsed
                if zone != "UTC":
                    when = when.replace(tzinfo=ZoneInfo(zone)).astimezone(dt.timezone.utc).replace(tzinfo=None)
                second = when.replace(microsecond=0)
                bar = bars.get(second)
                if bar is None:
                    bars[second] = {"high": price, "low": price, "first": price, "last": price, "volume": volume, "ticks": 1, "_first": (when, price), "_last": (when, price)}
                    continue
                bar["high"], bar["low"] = max(bar["high"], price), min(bar["low"], price)
                bar["volume"] += volume
                bar["ticks"] += 1
                # Two prints can carry the same time. The lower price counts as the earlier one, the same rule the job uses.
                if (when, price) < bar["_first"]:
                    bar["_first"], bar["first"] = (when, price), price
                if (when, price) > bar["_last"]:
                    bar["_last"], bar["last"] = (when, price), price
        target = merged[(root, month)]
        for second, bar in bars.items():
            if second not in target or bar["ticks"] >= target[second]["ticks"]:
                target[second] = bar
    stats["bar_seconds"] = sum(len(b) for b in merged.values())
    stats["market_trade_dates"] = len({settings.trade_date(second) for bars in merged.values() for second in bars})
    return {"bars": dict(merged), **stats}


def _month(instrument: str) -> tuple[str, str]:
    return exports.instrument(instrument)


def _between(bars: dict, after: dt.datetime, until: dt.datetime, include_until: bool = False):
    """The bars of every second strictly after one time and before another, in order."""
    second = after + SECOND
    while second < until or (include_until and second == until):
        bar = bars.get(second)
        if bar is not None:
            yield second, bar
        second += SECOND


# --------------------------------------------------------------------------- is each fill where the market was


def check_fills(fills: list[Fill], market: dict, settings: Settings) -> dict:
    """Compare every fill with the prints a few seconds either side of it."""
    rule = settings.analysis["market"]
    reach, slack = int(rule["fill_check_seconds"]), Decimal(str(rule["fill_check_ticks"]))
    verdicts = {}
    for f in fills:
        bars = market.get(_month(f.instrument), {})
        near = [bars[f.utc + SECOND * n] for n in range(-reach, reach + 1) if f.utc + SECOND * n in bars]
        if not near:
            verdicts[(f.account, f.execution_id)] = "no_market_data"
            continue
        allowed = slack * settings.instruments[f.root].tick_size
        inside = min(b["low"] for b in near) - allowed <= f.price <= max(b["high"] for b in near) + allowed
        verdicts[(f.account, f.execution_id)] = "inside" if inside else "outside"
    counts = defaultdict(int)
    for verdict in verdicts.values():
        counts[verdict] += 1
    return {"verdicts": verdicts, "fills_inside": counts["inside"], "fills_outside": counts["outside"], "fills_no_market": counts["no_market_data"]}


# --------------------------------------------------------------------------- how far each position went


def excursions(positions: list[Position], market: dict, settings: Settings) -> dict:
    """For every closed position: the best and the worst it saw, in ticks from its average entry.

    Fill times are known to the second, so only the seconds strictly between the entry and the
    exit are used, plus the entry and exit prices themselves.
    """
    out = {}
    for p in positions:
        if p.status != "closed":
            continue
        bars = market.get(_month(p.instrument), {})
        minute = p.opened.replace(second=0)
        covered = False
        while minute <= p.closed.replace(second=0) and not covered:
            covered = any(minute + SECOND * n in bars for n in range(60))
            minute += MINUTE
        if not covered:
            out[p.key] = {"covered": False, "mfe": None, "mae": None, "seconds": 0}
            continue
        tick = settings.instruments[p.root].tick_size
        sign = 1 if p.side == "Long" else -1
        seen = list(_between(bars, p.opened, p.closed))
        best = worst = ZERO
        if seen:
            high, low = max(b["high"] for _s, b in seen), min(b["low"] for _s, b in seen)
            best = ((high - p.avg_entry) if sign == 1 else (p.avg_entry - low)) / tick
            worst = ((p.avg_entry - low) if sign == 1 else (high - p.avg_entry)) / tick
        out[p.key] = {"covered": True, "mfe": max(ZERO, p.ticks, best), "mae": max(ZERO, -p.ticks, worst), "seconds": len(seen)}
    return out


# --------------------------------------------------------------------------- the same entries with other targets and stops


def replay(decisions: list[dict], leaders: dict, market: dict, settings: Settings) -> dict:
    """Replay every closed decision's entry against a grid of targets and stops.

    For each decision, walk the seconds after the entry for the horizon. Note the first second
    the market is far enough in favour for each target, and far enough against for each stop.
    For a pair, whichever came first is the outcome. Both in the same second counts as the stop.
    Neither within the horizon is closed at the last price seen.
    """
    rule = settings.analysis["replay"]
    targets, stops = [int(t) for t in rule["targets"]], [int(s) for s in rule["stops"]]
    horizon, through = dt.timedelta(minutes=int(rule["horizon_minutes"])), rule["target_fill"] == "through"
    cells = {(t, s): {"decisions": 0, "targets": 0, "stops": 0, "same_second": 0, "timeouts": 0, "ticks": ZERO} for t in targets for s in stops}
    replayed, as_traded = 0, ZERO
    for d in decisions:
        if d["status"] != "closed":
            continue
        leader = leaders[d["key"]]
        bars = market.get(_month(leader.instrument), {})
        tick = settings.instruments[leader.root].tick_size
        sign = 1 if leader.side == "Long" else -1
        first_target, first_stop, end_price, first_seen = {}, {}, None, None
        for second, bar in _between(bars, leader.opened, leader.opened + horizon, include_until=True):
            first_seen = first_seen or second
            favour = ((bar["high"] - leader.avg_entry) if sign == 1 else (leader.avg_entry - bar["low"])) / tick
            against = ((leader.avg_entry - bar["low"]) if sign == 1 else (bar["high"] - leader.avg_entry)) / tick
            for t in targets:
                if t not in first_target and (favour > t if through else favour >= t):
                    first_target[t] = second
            for s in stops:
                if s not in first_stop and against >= s:
                    first_stop[s] = second
            end_price = bar["last"]
        if first_seen is None or (first_seen - leader.opened).total_seconds() > 60:
            continue  # no market data for this entry
        replayed += 1
        as_traded += leader.ticks
        for (t, s), cell in cells.items():
            hit, stopped = first_target.get(t), first_stop.get(s)
            cell["decisions"] += 1
            if hit is None and stopped is None:
                cell["timeouts"] += 1
                cell["ticks"] += (end_price - leader.avg_entry) * sign / tick
            elif stopped is None or (hit is not None and hit < stopped):
                cell["targets"] += 1
                cell["ticks"] += t
            else:
                cell["stops"] += 1
                cell["same_second"] += 1 if hit == stopped else 0
                cell["ticks"] -= s
    rows = []
    for (t, s), cell in sorted(cells.items()):
        n = cell["decisions"]
        if n:  # with no market data there is nothing to replay, and no rows
            rows.append({"target": t, "stop": s, **{k: cell[k] for k in ("decisions", "targets", "stops", "same_second", "timeouts")},
                         "win_rate": Decimal(cell["targets"]) / n, "expectancy_ticks": cell["ticks"] / n})
    return {"replay": rows, "replayed": replayed, "as_traded_ticks": as_traded / replayed if replayed else None}


# --------------------------------------------------------------------------- what the market was doing before each entry


def minute_features(bars: dict, settings: Settings) -> dict:
    """One-minute bars for one contract, with the trend and volatility rank known at the end of each minute.

    Every figure uses only that minute and earlier ones, and each trade date starts afresh.
    """
    rule = settings.analysis["context"]
    fast, slow = int(rule["ema_fast"]), int(rule["ema_slow"])
    window, history, least = int(rule["volatility_minutes"]), int(rule["volatility_rank_minutes"]), int(rule["volatility_rank_min_history"])
    by_date: dict = defaultdict(dict)
    for second in sorted(bars):
        bar = bars[second]
        minute = second.replace(second=0)
        day = by_date[settings.trade_date(second)]
        if minute not in day:
            day[minute] = {"high": bar["high"], "low": bar["low"], "close": bar["last"]}
        else:
            m = day[minute]
            m["high"], m["low"], m["close"] = max(m["high"], bar["high"]), min(m["low"], bar["low"]), bar["last"]
    out = {}
    for minutes in by_date.values():
        closes, ranges, sums = [], [], []
        for minute in sorted(minutes):
            m = minutes[minute]
            closes.append(float(m["close"]))
            ranges.append(m["high"] - m["low"])  # in price; compared as exact decimals
            feature = {"trend": None, "volatility_rank": None, "rank_below": {}}
            if len(closes) >= slow:
                a, b = _average(closes, fast), _average(closes, slow)
                close = closes[-1]
                feature["trend"] = "up" if a > b and close > b else "down" if a < b and close < b else "flat"
            total = sum(ranges[-window:], ZERO) if len(ranges) >= window else None
            sums.append(total)
            recent = [x for x in sums[-history:] if x is not None]
            if total is not None and len(recent) >= least:
                at_or_below = sum(1 for x in recent if x <= total)
                feature["volatility_rank"] = 100.0 * at_or_below / len(recent)
                feature["_rank"] = (at_or_below, len(recent))  # kept exact for comparing with a threshold
            out[minute] = feature
    return out


def _average(closes: list[float], span: int) -> float:
    """An exponential average over the last 4 x span closes: weight (1 - 2/(span+1)) ** age, then divided by the weights."""
    keep = closes[-4 * span:]
    decay = 1 - 2 / (span + 1)
    weights = [decay ** (len(keep) - 1 - i) for i in range(len(keep))]
    total = 0.0
    for x, w in zip(keep, weights):
        total += x * w
    weight = 0.0
    for w in weights:
        weight += w
    return total / weight


def below(rank: tuple | None, threshold) -> bool | None:
    """Is a volatility rank below a threshold, decided on whole numbers."""
    return None if rank is None else rank[0] * 100 < int(threshold) * rank[1]


def context(decisions: list[dict], leaders: dict, market: dict, settings: Settings) -> dict:
    """For each decision: the trend and volatility rank in the last complete minute before its entry, and the plan's conditions."""
    bands = [int(b) for b in settings.analysis["context"]["volatility_bands"]]
    conditions = settings.playbook.get("conditions") or {}
    features = {key: minute_features(bars, settings) for key, bars in market.items()}
    out = {}
    for d in decisions:
        leader = leaders[d["key"]]
        feature = features.get(_month(leader.instrument), {}).get(leader.opened.replace(second=0) - MINUTE) or {}
        trend, rank = feature.get("trend"), feature.get("_rank")
        if trend is None:
            alignment = "not known"
        elif trend == "flat":
            alignment = "no clear trend"
        else:
            alignment = "with the trend" if (trend == "up") == (leader.side == "Long") else "against the trend"
        if rank is None:
            band = "not known"
        elif below(rank, bands[0]):
            band = f"below {bands[0]}"
        elif below(rank, bands[1]):
            band = f"{bands[0]} to {bands[1]}"
        else:
            band = f"{bands[1]} or above"
        broken, unknown = [], False
        if "volatility_rank_below" in conditions:
            if rank is None:
                unknown = True
            elif not below(rank, conditions["volatility_rank_below"]):
                broken.append("volatility_too_high")
        if conditions.get("with_trend"):
            if trend is None:
                unknown = True
            elif alignment != "with the trend":
                broken.append("not_with_trend")
        verdict = "no conditions set" if not conditions else "not met" if broken else "not known" if unknown else "met"
        out[d["key"]] = {"trend": trend, "alignment": alignment, "volatility_rank": feature.get("volatility_rank"), "volatility_band": band,
                         "conditions": verdict, "condition_breaches": broken}
    return out


# --------------------------------------------------------------------------- one account taking every decision once


def day_rules(decisions: list[dict], settings: Settings) -> list[dict]:
    """What simple day rules would have kept, on the real sequence of decisions, one account's worth of each."""
    rule = settings.analysis["one_account"]
    closed = [d for d in decisions if d["status"] == "closed"]
    by_day = defaultdict(list)
    for d in closed:
        by_day[d["trade_date"]].append(d)

    def kept(stop) -> list[dict]:
        keep = []
        for day in by_day.values():
            streak, total = 0, ZERO
            for number, d in enumerate(day, start=1):
                if stop(number, streak, total):
                    break
                keep.append(d)
                streak = streak + 1 if d["leader_net"] < 0 else 0
                total += d["leader_net"]
        return keep

    rows = [_rule_row("as traded", None, closed, closed)]
    for n in rule["max_decisions_per_day"]:
        rows.append(_rule_row("max_decisions_per_day", n, kept(lambda number, streak, total, n=int(n): number > n), closed))
    for k in rule["stop_after_consecutive_losses"]:
        rows.append(_rule_row("stop_after_consecutive_losses", k, kept(lambda number, streak, total, k=int(k): streak >= k), closed))
    for limit in rule["stop_after_daily_loss"]:
        rows.append(_rule_row("stop_after_daily_loss", limit, kept(lambda number, streak, total, limit=Decimal(str(limit)): total <= -limit), closed))
    return rows


def _rule_row(rule: str, value, kept: list[dict], everything: list[dict]) -> dict:
    nets = [d["leader_net"] for d in kept]
    return {"rule": rule, "value": value, "decisions": len(kept), "dropped": len(everything) - len(kept), "wins": sum(1 for n in nets if n > 0),
            "net": sum(nets, ZERO), "win_rate": Decimal(sum(1 for n in nets if n > 0)) / len(nets) if nets else None}


def draw(seed: int, path: int, step: int, n: int) -> int:
    """Which decision a path takes at a step: the same hash the Spark job computes, so both draw the same numbers."""
    return int(hashlib.md5(f"{seed}:{path}:{step}".encode()).hexdigest()[:8], 16) % n


def percentile(values: list[float], p: float) -> float:
    """Linear interpolation between the two nearest ranks."""
    ordered = sorted(values)
    position = (len(ordered) - 1) * p
    low = int(position)
    high = min(low + 1, len(ordered) - 1)
    return ordered[low] + (ordered[high] - ordered[low]) * (position - low)


def monte_carlo(decisions: list[dict], settings: Settings) -> dict | None:
    """Draw the closed decisions again at random, with replacement, many times, and see how the paths spread."""
    rule = settings.analysis["monte_carlo"]
    nets = [float(d["leader_net"]) for d in decisions if d["status"] == "closed"]
    if not nets:
        return None
    paths, steps, seed = int(rule["paths"]), int(rule["decisions"]), int(rule["seed"])
    evaluation = rule.get("evaluation") or {}
    target, limit = evaluation.get("profit_target"), evaluation.get("trailing_drawdown")
    finals, deepest, passed, failed = [], [], 0, 0
    for path in range(paths):
        total = peak = fall = 0.0
        outcome = None
        for step in range(steps):
            total += nets[draw(seed, path, step, len(nets))]
            peak = max(peak, total)
            fall = max(fall, peak - total)
            if outcome is None and target is not None:
                if peak - total >= float(limit):
                    outcome = "failed"
                elif total >= float(target):
                    outcome = "passed"
        finals.append(total)
        deepest.append(fall)
        passed += outcome == "passed"
        failed += outcome == "failed"
    out = {
        "paths": paths, "decisions": steps, "drawn_from": len(nets),
        "final": {p: percentile(finals, p / 100) for p in (5, 25, 50, 75, 95)},
        "ended_ahead": sum(1 for x in finals if x > 0) / paths,
        "deepest_fall": {p: percentile(deepest, p / 100) for p in (50, 95)},
        "evaluation": None,
    }
    if target is not None:
        out["evaluation"] = {"profit_target": float(target), "trailing_drawdown": float(limit), "passed": passed / paths, "failed": failed / paths,
                             "neither": (paths - passed - failed) / paths}
    return out


# --------------------------------------------------------------------------- what the excursions say


def heat(positions: list[Position], excursions_: dict, leaders: dict, decisions: list[dict], settings: Settings) -> dict:
    """What the excursions say, over the leader position of every closed decision that has market data."""
    bands = [int(b) for b in settings.analysis["excursions"]["heat_bands"]]
    target = settings.playbook.get("target_ticks")
    rows = []
    for d in decisions:
        if d["status"] != "closed":
            continue
        e = excursions_.get(leaders[d["key"]].key)
        if e and e["covered"]:
            rows.append((leaders[d["key"]], e))
    winners = [(p, e) for p, e in rows if p.net > 0]
    losers = [(p, e) for p, e in rows if p.net < 0]
    return {
        "measured": len(rows),
        "winners": len(winners),
        "losers": len(losers),
        "winner_heat_median": _median([e["mae"] for _p, e in winners]),
        "loser_best_median": _median([e["mfe"] for _p, e in losers]),
        "winner_captured_median": _median([p.ticks / e["mfe"] for p, e in winners if e["mfe"] > 0]),
        "winners_within": [{"ticks": b, "winners": sum(1 for _p, e in winners if e["mae"] <= b)} for b in bands],
        "losers_ahead_half_target": None if target is None else sum(1 for _p, e in losers if e["mfe"] * 2 >= Decimal(str(target))),
    }


def _median(values: list) -> Decimal | None:
    ordered = sorted(values)
    if not ordered:
        return None
    mid = len(ordered) // 2
    return Decimal(ordered[mid]) if len(ordered) % 2 else (Decimal(ordered[mid - 1]) + Decimal(ordered[mid])) / 2


def number_in_day(decisions: list[dict]) -> list[dict]:
    """Results by whether a decision was the day's first, second, third, or later."""
    groups = defaultdict(list)
    for d in decisions:
        if d["status"] == "closed":
            groups["4th or later" if d["number_in_day"] >= 4 else {1: "1st", 2: "2nd", 3: "3rd"}[d["number_in_day"]]].append(d)
    return [{"group": k, **performance(v)} for k, v in sorted(groups.items())]


# --------------------------------------------------------------------------- each account against its evaluation rules

CENT = Decimal("0.01")


def _walk(closed: list[Position], went: dict | None, start: Decimal, limit: Decimal | None, settings: Settings) -> dict:
    """Walk one account's balance trade by trade. With `went`, each trade's best and worst point count, valued at the whole position."""
    balance = high = start
    deepest, deepest_on, failed_on, closing = ZERO, None, None, {}
    for p in closed:
        if went is None:
            best, worst = max(ZERO, p.net), max(ZERO, -p.net)
        else:
            value = settings.instruments[p.root].tick_value * p.contracts
            best = (went[p.key]["mfe"] * value).quantize(CENT, rounding="ROUND_HALF_UP")
            worst = (went[p.key]["mae"] * value).quantize(CENT, rounding="ROUND_HALF_UP")
        fall = high - (balance - worst)  # the worst point against the high before this trade's own best: which came first is not known
        high = max(high, balance + best)
        balance += p.net
        fall = max(fall, high - balance)
        if fall > deepest:
            deepest, deepest_on = fall, p.trade_date
        if limit is not None and failed_on is None and fall >= limit:
            failed_on = p.trade_date
        closing[p.trade_date] = balance
    return {"balance": balance, "high": high, "deepest": deepest, "deepest_on": deepest_on, "failed_on": failed_on, "closing": closing}


def evaluation(positions: list[Position], went: dict, settings: Settings) -> dict:
    """Each account against its own evaluation rules, as {account: {...}}. Accounts with neither a target nor a drawdown are left out.

    The status is taken from closed trades, which are facts. Passing needs a day that closes at
    or above the target once enough days have been traded. A balance that closed a trade the
    whole drawdown below its high, on that day or an earlier one, is a failure.

    Open profit is an estimate and never decides the status. Where ticks cover every trade of
    an account, each trade's best and worst point is valued at the whole position, and the walk
    is done again: how much room there is now, and the closest the account came to its
    threshold. The firm's own marking of an open trade decides what really happened.
    """
    by_account = defaultdict(list)
    for p in positions:
        if p.status == "closed":
            by_account[p.account].append(p)
    out = {}
    for account, closed in sorted(by_account.items()):
        rules = settings.account_rules(account)
        if rules.get("profit_target") is None and rules.get("trailing_drawdown") is None:
            continue
        closed.sort(key=lambda p: (p.closed, len(p.first_execution_id), p.first_execution_id))
        start = Decimal(str(rules.get("starting_balance", 0))).quantize(CENT)
        target = None if rules.get("profit_target") is None else Decimal(str(rules["profit_target"])).quantize(CENT)
        limit = None if rules.get("trailing_drawdown") is None else Decimal(str(rules["trailing_drawdown"])).quantize(CENT)
        min_days = int(rules.get("min_trading_days", 0))
        on_closed = _walk(closed, None, start, limit, settings)
        covered = all(went.get(p.key, {}).get("covered") for p in closed)
        live = _walk(closed, went, start, limit, settings) if covered else None
        passed_on = None
        for number, day in enumerate(sorted(on_closed["closing"]), 1):
            if target is not None and on_closed["closing"][day] - start >= target and number >= min_days:
                passed_on = day
                break
        failed_on = on_closed["failed_on"]
        failed = failed_on is not None and (passed_on is None or failed_on <= passed_on)
        status_on = failed_on if failed else passed_on
        balance = on_closed["balance"]
        estimated = live is not None and limit is not None
        out[account] = {
            "basis": "live" if covered else "closed",
            "status": "failed" if failed else "passed" if passed_on is not None else "open",
            "status_on": None if status_on is None else status_on.isoformat(),
            "made": balance - start, "profit_target": target, "trailing_drawdown": limit,
            "days": len(on_closed["closing"]), "min_trading_days": min_days,
            "room": None if limit is None else limit - (on_closed["high"] - balance),
            "deepest_fall": on_closed["deepest"],
            # The estimate with open profit counted: room now, and the least room there ever was (below zero is past the threshold).
            "room_live": limit - (live["high"] - balance) if estimated else None,
            "closest_live": limit - live["deepest"] if estimated else None,
            "closest_on": live["deepest_on"].isoformat() if estimated and live["deepest_on"] is not None else None,
        }
    return out
