"""The run as one self-contained HTML page: headline numbers, five charts, the tables behind them.

No libraries and nothing fetched from the network, so the same page opens from
a file on a laptop and inside a Databricks notebook. The charts are SVG drawn
here in Python. A few lines of script at the end add the hover and keyboard
read-outs. Every chart has its numbers in a table underneath, so nothing can
only be read by hovering.

Colour is used for one thing: blue is a gain, red is a loss, and every bar also
carries its signed amount. Both colours were checked for colour-blind
separation and contrast in light and dark mode (docs/decisions.md).
"""
from __future__ import annotations

import html as _html
import json
import math
from decimal import Decimal

from .text import (AFTER_ORDER, ALIGNMENT_ORDER, CHECK_WORDS, CONDITION_WORDS, CONDITIONS_ORDER, KIND_WORDS, NUMBER_ORDER, RULE_WORDS, band_order, by_the_tape,
                   money, num, ordered, pct, rule_words, signed)

# SVG text scales with its drawing, so one drawing cannot suit both a desktop and a phone. Every chart is
# drawn twice, at the width it has on a wide page and at the width it has on a narrow one, and the page
# shows whichever fits. FULL and HALF are the two card widths on a wide page.
FULL, HALF, NARROW = 1040, 500, 420


def esc(value) -> str:
    return _html.escape(str(value), quote=True)


def _f(value) -> float:
    return 0.0 if value is None else float(value)


def dollars(value) -> str:
    """Whole dollars, for labels on a chart: -$1,253."""
    v = Decimal(str(value)).quantize(Decimal("1"))
    return f"-${-v:,}" if v < 0 else f"${v:,}"


def _ticks(low: float, high: float, wanted: int = 4) -> list[float]:
    if high <= low:
        high = low + 1
    raw = (high - low) / wanted
    magnitude = 10 ** math.floor(math.log10(raw))
    step = next(m * magnitude for m in (1, 2, 2.5, 5, 10) if m * magnitude >= raw)
    first, last = math.floor(low / step), math.ceil(high / step)
    return [round(i * step, 6) for i in range(first, last + 1)]


def _axis_label(value: float, reach: float) -> str:
    if reach >= 10_000:
        return f"-${-value / 1000:g}K" if value < 0 else f"${value / 1000:g}K"
    return dollars(value)


def _day(text: str) -> str:
    """'2026-12-14' -> '14 Dec'."""
    months = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()
    year, month, day = str(text)[:10].split("-")
    return f"{int(day)} {months[int(month) - 1]}"


# --------------------------------------------------------------------------- charts


def running_total_chart(decisions: list[dict], W: int = FULL) -> str:
    """Cumulative net, one step per decision. The x axis is decisions, not clock time, so quiet days take no room."""
    if not decisions:
        return '<p class="empty">No closed decisions yet.</p>'
    height, left, right, top, bottom = (300 if W > 600 else 250), 60, 66, 14, 30
    plot_w, plot_h = W - left - right, height - top - bottom
    totals, running = [0.0], 0.0
    for d in decisions:
        running += _f(d["net"])
        totals.append(running)
    ticks = _ticks(min(totals), max(totals), 4 if W > 600 else 3)
    low, high = ticks[0], ticks[-1]
    x = lambda i: left + plot_w * i / len(decisions)  # noqa: E731
    y = lambda v: top + plot_h * (high - v) / (high - low)  # noqa: E731
    parts = [f'<svg viewBox="0 0 {W} {height}" role="img" aria-label="Running total of net result by decision. It ends at {esc(money(running))}.">']
    reach = max(abs(low), abs(high))
    for t in ticks:
        rule = "axis" if t == 0 else "grid"
        parts.append(f'<line class="{rule}" x1="{left}" x2="{W - right}" y1="{y(t):.1f}" y2="{y(t):.1f}"/>')
        parts.append(f'<text class="tick" x="{left - 8}" y="{y(t) + 4:.1f}" text-anchor="end">{esc(_axis_label(t, reach))}</text>')
    # One label for the first decision of each trade date, thinned so labels never touch.
    starts, seen = [], set()
    for i, d in enumerate(decisions):
        if d["trade_date"] not in seen:
            seen.add(d["trade_date"])
            starts.append((i, d["trade_date"]))
    last_x = -1e9
    for i, date in starts:
        parts.append(f'<line class="grid" x1="{x(i):.1f}" x2="{x(i):.1f}" y1="{top + plot_h}" y2="{top + plot_h + 4}"/>')
        if x(i) - last_x >= 52 and x(i) <= W - right - 30:
            parts.append(f'<text class="tick" x="{x(i):.1f}" y="{height - 8}">{esc(_day(date))}</text>')
            last_x = x(i)
    line = " ".join(f"{x(i):.1f},{y(v):.1f}" for i, v in enumerate(totals))
    parts.append(f'<polygon class="wash" points="{left},{y(0):.1f} {line} {x(len(decisions)):.1f},{y(0):.1f}"/>')
    parts.append(f'<polyline class="line" points="{line}"/>')
    end_x, end_y = x(len(decisions)), y(running)
    parts.append(f'<circle class="dot" cx="{end_x:.1f}" cy="{end_y:.1f}" r="4"/>')
    parts.append(f'<text class="value" x="{end_x + 9:.1f}" y="{end_y + 4:.1f}">{esc(dollars(running))}</text>')
    parts.append(f'<line class="cross" x1="0" x2="0" y1="{top}" y2="{top + plot_h}" visibility="hidden"/><circle class="dot cross-dot" r="4" visibility="hidden"/>')
    parts.append(f'<rect class="hit" x="{left}" y="{top}" width="{plot_w}" height="{plot_h}" tabindex="0" aria-label="Running total. Use the left and right arrow keys to step through decisions."/>')
    parts.append("</svg>")
    points = [{"x": round(x(i + 1), 1), "y": round(y(totals[i + 1]), 1), "n": i + 1, "when": d["when"], "net": money(d["net"]), "total": money(totals[i + 1]),
               "accounts": d["accounts"]} for i, d in enumerate(decisions)]
    return f'<div data-line=\'{esc(json.dumps(points))}\'>{"".join(parts)}</div>'


def signed_columns(rows: list[dict], name, label: str, W: int = HALF) -> str:
    """One column per row, up for a gain and down for a loss, from a single zero line."""
    if not rows:
        return '<p class="empty">Nothing to show yet.</p>'
    height, left, right, top, bottom = 250, 60, 8, 22, 30
    plot_w, plot_h = W - left - right, height - top - bottom
    values = [_f(r["net"]) for r in rows]
    pad = (max(values + [0]) - min(values + [0])) * 0.12 or 1
    ticks = _ticks(min(values + [0]) - (pad if min(values) < 0 else 0), max(values + [0]) + (pad if max(values) > 0 else 0))
    low, high = ticks[0], ticks[-1]
    y = lambda v: top + plot_h * (high - v) / (high - low)  # noqa: E731
    band = plot_w / len(rows)
    thick = max(3.0, min(24, band - 6))
    reach = max(abs(low), abs(high))
    parts = [f'<svg viewBox="0 0 {W} {height}" role="img" aria-label="{esc(label)}">']
    for t in ticks:
        if t != 0:
            parts.append(f'<line class="grid" x1="{left}" x2="{W - right}" y1="{y(t):.1f}" y2="{y(t):.1f}"/>')
        parts.append(f'<text class="tick" x="{left - 8}" y="{y(t) + 4:.1f}" text-anchor="end">{esc(_axis_label(t, reach))}</text>')
    # Label every column when there is room, otherwise only the best and the worst.
    roomy = band >= 62
    best, worst = values.index(max(values)), values.index(min(values))
    every = max(1, math.ceil(max(len(name(r)) for r in rows) * 7.4 / band))
    for i, (r, v) in enumerate(zip(rows, values)):
        cx = left + band * (i + 0.5)
        x0, y0, y1 = cx - thick / 2, y(0), y(v)
        radius = min(4, abs(y1 - y0))
        if v >= 0:
            path = f"M{x0:.1f},{y0:.1f} V{y1 + radius:.1f} Q{x0:.1f},{y1:.1f} {x0 + radius:.1f},{y1:.1f} H{x0 + thick - radius:.1f} Q{x0 + thick:.1f},{y1:.1f} {x0 + thick:.1f},{y1 + radius:.1f} V{y0:.1f} Z"
        else:
            path = f"M{x0:.1f},{y0:.1f} V{y1 - radius:.1f} Q{x0:.1f},{y1:.1f} {x0 + radius:.1f},{y1:.1f} H{x0 + thick - radius:.1f} Q{x0 + thick:.1f},{y1:.1f} {x0 + thick:.1f},{y1 - radius:.1f} V{y0:.1f} Z"
        tip = {"title": name(r), "rows": [[money(r["net"]), "net"], [str(r["count"]), "decisions"], [pct(r["win_rate"]), "won"]]}
        parts.append(f'<g class="mark" tabindex="0" data-tip=\'{esc(json.dumps(tip))}\' aria-label="{esc(name(r))}: net {esc(money(r["net"]))}, {r["count"]} decisions">')
        parts.append(f'<rect class="hit" x="{left + band * i:.1f}" y="{top}" width="{band:.1f}" height="{plot_h}"/>')
        parts.append(f'<path class="{"gain" if v >= 0 else "loss"}" d="{path}"/></g>')
        if roomy or i in (best, worst):
            parts.append(f'<text class="value" x="{cx:.1f}" y="{(y1 - 6 if v >= 0 else y1 + 14):.1f}" text-anchor="middle">{esc(dollars(r["net"]))}</text>')
        if i % every == 0:
            parts.append(f'<text class="tick" x="{cx:.1f}" y="{height - 8}" text-anchor="middle">{esc(name(r))}</text>')
    parts.append(f'<line class="axis" x1="{left}" x2="{W - right}" y1="{y(0):.1f}" y2="{y(0):.1f}"/></svg>')
    return "".join(parts)


def count_bars(rows: list[dict], words: dict, W: int = FULL) -> str:
    """How decisions ended, in the plan's own order, as horizontal bars of counts.

    On a wide page the name sits beside its bar. On a narrow one it sits above it.
    """
    order = list(words)
    rows = sorted(rows, key=lambda r: order.index(str(r["group"])) if str(r["group"]) in order else len(order))
    if not rows:
        return '<p class="empty">Nothing to show yet.</p>'
    beside = W > 600
    left, right, row_h, top = (230 if beside else 0), 44, (32 if beside else 46), 6
    height = top * 2 + row_h * len(rows)
    most = max(r["count"] for r in rows)
    parts = [f'<svg viewBox="0 0 {W} {height}" role="img" aria-label="How many decisions ended in each way">']
    for i, r in enumerate(rows):
        cy = top + row_h * i + (row_h / 2 if beside else row_h - 14)
        length = max(2.0, (W - left - right) * r["count"] / most)
        radius = min(4, length)
        name = words.get(str(r["group"]), str(r["group"]))
        name = name[0].upper() + name[1:]
        path = f"M{left},{cy - 8:.1f} H{left + length - radius:.1f} Q{left + length:.1f},{cy - 8:.1f} {left + length:.1f},{cy - 8 + radius:.1f} V{cy + 8 - radius:.1f} Q{left + length:.1f},{cy + 8:.1f} {left + length - radius:.1f},{cy + 8:.1f} H{left} Z"
        tip = {"title": name, "rows": [[str(r["count"]), "decisions"], [money(r["net"]), "net"], [money(r["expectancy"]), "each"]]}
        parts.append(f'<g class="mark" tabindex="0" data-tip=\'{esc(json.dumps(tip))}\' aria-label="{esc(name)}: {r["count"]} decisions, net {esc(money(r["net"]))}">')
        parts.append(f'<rect class="hit" x="0" y="{top + row_h * i:.1f}" width="{W}" height="{row_h}"/>')
        parts.append(f'<path class="one" d="{path}"/></g>')
        if beside:
            parts.append(f'<text class="name" x="{left - 10}" y="{cy + 4:.1f}" text-anchor="end">{esc(name)}</text>')
        else:
            parts.append(f'<text class="name" x="0" y="{cy - 15:.1f}">{esc(name)}</text>')
        parts.append(f'<text class="value" x="{left + length + 8:.1f}" y="{cy + 4:.1f}">{r["count"]}</text>')
    if beside:
        parts.append(f'<line class="axis" x1="{left}" x2="{left}" y1="{top}" y2="{height - top}"/>')
    parts.append("</svg>")
    return "".join(parts)


def win_rate_meter(f: dict, W: int = FULL) -> str:
    """The win rate as a filled track, with the rates it has to beat marked on the same scale."""
    p = f["by_decision"]
    if p["win_rate"] is None:
        return '<p class="empty">No closed decisions yet.</p>'
    left, right, height, track_y, track_h = 4, 4, 118, 50, 12
    span = W - left - right
    x = lambda rate: left + span * _f(rate)  # noqa: E731
    marks = []
    if p["breakeven_win_rate"] is not None:
        marks.append((p["breakeven_win_rate"], f"needed at these averages {pct(p['breakeven_win_rate'])}", "above"))
    if f["plan"] and f["plan"]["after_costs"] is not None:
        marks.append((f["plan"]["after_costs"], f"needed by the plan {pct(f['plan']['after_costs'])}", "below"))
    label = f"Win rate {pct(p['win_rate'])}" + "".join(f", {text}" for _rate, text, _where in marks)
    parts = [f'<svg viewBox="0 0 {W} {height}" role="img" aria-label="{esc(label)}">']
    parts.append(f'<rect class="track" x="{left}" y="{track_y}" width="{span}" height="{track_h}" rx="6"/>')
    parts.append(f'<rect class="one" x="{left}" y="{track_y}" width="{span * _f(p["win_rate"]):.1f}" height="{track_h}" rx="6"/>')
    for rate, text, where in marks:
        # The label goes to whichever side of its line has room for it.
        anchor = "start" if x(rate) + 6 + len(text) * 7.2 <= W - right else "end"
        offset = 6 if anchor == "start" else -6
        y0, y1, text_y = (track_y - 24, track_y + track_h + 4, track_y - 12) if where == "above" else (track_y - 4, track_y + track_h + 24, track_y + track_h + 22)
        parts.append(f'<line class="reference" x1="{x(rate):.1f}" x2="{x(rate):.1f}" y1="{y0}" y2="{y1}"/>')
        parts.append(f'<text class="name" x="{x(rate) + offset:.1f}" y="{text_y}" text-anchor="{anchor}">{esc(text)}</text>')
    parts.append(f'<text class="tick" x="{left}" y="{height - 4}">0%</text><text class="tick" x="{W - right}" y="{height - 4}" text-anchor="end">100%</text>')
    parts.append("</svg>")
    return "".join(parts)


def both(draw, wide: int) -> str:
    """A chart drawn for a wide page and again for a narrow one. The style sheet shows one of them."""
    return f'<div class="chart"><div class="wide">{draw(wide)}</div><div class="narrow">{draw(NARROW)}</div></div>'


def replay_grid(f: dict, W: int = FULL) -> str:
    """Every target and stop in the grid as one cell: ticks a contract after commission, blue when it made money and red when it lost."""
    rows = f["replay"]
    if not rows:
        return '<p class="empty">No tick data is loaded, so there is nothing to replay.</p>'
    cost = f["commission_ticks"] or Decimal("0")
    targets, stops = sorted({r["target"] for r in rows}), sorted({r["stop"] for r in rows})
    cells = {(r["target"], r["stop"]): r for r in rows}
    left, top, height_each = (92 if W > 600 else 64), 44, 36
    wide = (W - left) / len(stops)
    height = top + height_each * len(targets) + 6
    after = {key: r["expectancy_ticks"] - cost for key, r in cells.items()}
    reach = max((abs(_f(v)) for v in after.values()), default=1.0) or 1.0
    plan = tuple(None if v is None else int(v) for v in f["plan_cell"])
    parts = [f'<svg viewBox="0 0 {W} {height}" role="img" aria-label="Ticks a contract after commission for each target and stop, replayed on the same entries">']
    parts.append(f'<text class="tick" x="{left}" y="14">Stop, in ticks</text><text class="tick" x="0" y="{top - 8}">Target</text>')
    for j, stop in enumerate(stops):
        parts.append(f'<text class="name" x="{left + wide * (j + 0.5):.1f}" y="{top - 8}" text-anchor="middle">{stop}</text>')
    for i, target in enumerate(targets):
        y = top + height_each * i
        parts.append(f'<text class="name" x="{left - 10}" y="{y + height_each / 2 + 5:.1f}" text-anchor="end">{target}</text>')
        for j, stop in enumerate(stops):
            r, value = cells.get((target, stop)), after.get((target, stop))
            if r is None:
                continue
            x = left + wide * j
            needed = (Decimal(stop) + cost) / (Decimal(target) + Decimal(stop))
            tip = {"title": f"Target {target}, stop {stop}", "rows": [[signed(value, "0.1"), "ticks each after commission"], [pct(r["win_rate"]), "reached the target first"],
                                                                        [pct(needed), "needed to break even"], [str(r["timeouts"]), "reached neither"]]}
            label = f"Target {target}, stop {stop}: {signed(value, '0.1')} ticks each after commission, target first {pct(r['win_rate'])}"
            parts.append(f'<g class="mark" tabindex="0" data-tip=\'{esc(json.dumps(tip))}\' aria-label="{esc(label)}">')
            parts.append(f'<rect class="hit" x="{x:.1f}" y="{y}" width="{wide:.1f}" height="{height_each}"/>')
            shade = 0.10 + 0.55 * abs(_f(value)) / reach
            parts.append(f'<rect class="{"gain" if value >= 0 else "loss"}" x="{x + 1:.1f}" y="{y + 1}" width="{wide - 2:.1f}" height="{height_each - 2}" rx="4" fill-opacity="{shade:.2f}"/></g>')
            if (target, stop) == plan:
                parts.append(f'<rect class="plan" x="{x + 1:.1f}" y="{y + 1}" width="{wide - 2:.1f}" height="{height_each - 2}" rx="4"/>')
            parts.append(f'<text class="value" x="{x + wide / 2:.1f}" y="{y + height_each / 2 + 5:.1f}" text-anchor="middle">{esc(signed(value, "0.1"))}</text>')
    parts.append("</svg>")
    return "".join(parts)


def heat_bars(f: dict, W: int = HALF) -> str:
    """How many winners were never more than N ticks against, as bars on one scale."""
    heat = f["heat"]
    if not heat["winners"]:
        return '<p class="empty">No tick data is loaded, so how far trades went is not known.</p>'
    rows = [{"group": str(b["ticks"]), "count": b["winners"], "net": None, "expectancy": None} for b in heat["winners_within"]]
    left, right, row_h, top = (150 if W > 460 else 0), 56, (32 if W > 460 else 46), 6
    height = top * 2 + row_h * len(rows)
    parts = [f'<svg viewBox="0 0 {W} {height}" role="img" aria-label="Winners that were never more than a given number of ticks against">']
    for i, r in enumerate(rows):
        cy = top + row_h * i + (row_h / 2 if left else row_h - 14)
        length = max(2.0, (W - left - right) * r["count"] / heat["winners"])
        radius = min(4, length)
        name = f"Never more than {r['group']} against"
        path = f"M{left},{cy - 8:.1f} H{left + length - radius:.1f} Q{left + length:.1f},{cy - 8:.1f} {left + length:.1f},{cy - 8 + radius:.1f} V{cy + 8 - radius:.1f} Q{left + length:.1f},{cy + 8:.1f} {left + length - radius:.1f},{cy + 8:.1f} H{left} Z"
        share = pct(Decimal(r["count"]) / heat["winners"])
        tip = {"title": name + " ticks", "rows": [[str(r["count"]), "winners"], [share, "of all winners"]]}
        parts.append(f'<g class="mark" tabindex="0" data-tip=\'{esc(json.dumps(tip))}\' aria-label="{esc(name)} ticks: {r["count"]} winners, {esc(share)}">')
        parts.append(f'<rect class="hit" x="0" y="{top + row_h * i:.1f}" width="{W}" height="{row_h}"/><path class="one" d="{path}"/></g>')
        if left:
            parts.append(f'<text class="name" x="{left - 10}" y="{cy + 4:.1f}" text-anchor="end">{esc(r["group"])} ticks or less</text>')
        else:
            parts.append(f'<text class="name" x="0" y="{cy - 15:.1f}">{esc(r["group"])} ticks or less</text>')
        parts.append(f'<text class="value" x="{left + length + 8:.1f}" y="{cy + 4:.1f}">{r["count"]}</text>')
    parts.append("</svg>")
    return "".join(parts)


# --------------------------------------------------------------------------- tables


def _form(f: dict) -> str:
    """Recent form, falls from a high and time in a trade, as tiles. These figures come from SQL views in the job."""
    tiles = []
    recent, falls, held = f.get("form"), f.get("drawdowns"), f.get("hold_times") or {}
    if recent:
        tiles.append(_tile(f"Last {recent['last_decisions']} decisions", pct(Decimal(recent["last_wins"]) / recent["last_decisions"]), f"Won {recent['last_wins']}. Net {money(recent['last_net'])}."))
        if recent["best_ended_at"] is not None:
            tiles.append(_tile(f"Best {recent['window']} in a row", money(recent["best_net"]), f"Ending at decision {recent['best_ended_at']}."))
            tiles.append(_tile(f"Worst {recent['window']} in a row", money(recent["worst_net"]), f"Ending at decision {recent['worst_ended_at']}."))
    if falls and falls["count"]:
        deepest, longest = falls["deepest"], falls["longest"]
        tiles.append(_tile("Deepest fall from a high", money(deepest["depth"]),
                           f"Below from decision {deepest['first_below']} to {deepest['last_below']}. {'Back at the high afterwards' if deepest['recovered'] else 'Not back at the high yet'}."))
        tiles.append(_tile("Longest time below a high", f"{longest['decisions_below']} decisions", f"{falls['count']} falls in all. Below the high now by {money(falls['now_below'])}."))
    for outcome, label in (("won", "Winners held"), ("lost", "Losers held")):
        if outcome in held:
            h = held[outcome]
            tiles.append(_tile(label, f"{num(h['half_under'], '0.1')} s", f"Half closed within this. Three quarters within {num(h['three_quarters_under'], '0.1')} s, longest {h['longest']} s."))
    if not tiles:
        return ""
    return ('<section class="card"><h2>Recent form and falls from a high</h2>'
            '<p class="say">The running total above, measured: the latest stretch of decisions beside the best and worst stretch of the same length, every time the total sat below a high, and how long winners and losers were held.</p>'
            f'<div class="tiles four">{"".join(tiles)}</div></section>')


def _evaluations(f: dict) -> str:
    """Each account against its evaluation rules: a tile an account, and the same as a table. Nothing is drawn when no account has any."""
    tiles, rows = [], []
    for a in f["account_table"]:
        e = a.get("evaluation")
        if not e:
            continue
        net = money(e["made"]) + ("" if e["profit_target"] is None else f" of {money(e['profit_target'])}")
        days = f"{e['days']} trading {'day' if e['days'] == 1 else 'days'}" + (f", {e['min_trading_days']} needed" if e["min_trading_days"] else "")
        if e["status"] == "failed":
            note = f"On {e['status_on']}. Deepest fall on closed trades {money(e['deepest_fall'])} against a limit of {money(e['trailing_drawdown'])}."
        elif e["status"] == "passed":
            note = f"On {e['status_on']}. Net {net}. {days[:1].upper() + days[1:]}."
        else:
            note = f"Net {net}. {days[:1].upper() + days[1:]}."
            if e["room"] is not None:
                note += f" {money(e['room'])} above the threshold on closed trades" + (f", {money(e['room_live'])} with open profit counted." if e["room_live"] is not None else ".")
        tape = by_the_tape(e)
        tiles.append(_tile(a["alias"], e["status"].capitalize(), " ".join(x for x in (note, tape) if x)))
        rows.append([
            a["alias"], e["status"].capitalize() + (f" {e['status_on']}" if e["status_on"] else ""), net, days,
            "n/a" if e["room"] is None else money(e["room"]), "n/a" if e["room_live"] is None else money(e["room_live"]),
            "n/a" if e.get("closest_live") is None else money(e["closest_live"]), e.get("closest_on") or "n/a",
        ])
    if not rows:
        return ""
    return (
        '<section class="card"><h2>Evaluation rules</h2>'
        '<p class="say">Each account against its own target, trailing drawdown and minimum trading days. A status comes from closed trades. '
        "The drawdown is measured from the highest balance reached, and a firm may count open profit in that high. Where tick data covers every trade of an account, "
        "the journal estimates that from the tape: the room there is now, and the closest the account came. It is an estimate, and the account's own record decides.</p>"
        f'<div class="tiles four">{"".join(tiles)}</div>'
        + _twin(_table(["Account", "Status", "Net", "Trading days", "Above the threshold, closed trades", "With open profit", "Closest by the tape", "On"], rows, numeric_from=2))
        + "</section>"
    )


def _table(head: list[str], rows: list[list], numeric_from: int = 1) -> str:
    cells = "".join(f'<th{" class=n" if i >= numeric_from else ""} scope="col">{esc(h)}</th>' for i, h in enumerate(head))
    body = "".join("<tr>" + "".join(f'<t{"h scope=row" if i == 0 else "d"}{" class=n" if i >= numeric_from else ""}>{esc(c)}</t{"h" if i == 0 else "d"}>' for i, c in enumerate(r)) + "</tr>" for r in rows)
    return f'<div class="scroll"><table><thead><tr>{cells}</tr></thead><tbody>{body}</tbody></table></div>'


def _performance_table(first: str, rows: list[dict], name=lambda r: str(r["group"]), order: list[str] | None = None) -> str:
    if order:
        rows = sorted(rows, key=lambda r: order.index(str(r["group"])) if str(r["group"]) in order else len(order))
    return _table([first, "Decisions", "Won", "Net", "Each"], [[name(r), r["count"], pct(r["win_rate"]), money(r["net"]), money(r["expectancy"])] for r in rows])


SESSION_WORDS = {"regular": "Regular session", "overnight": "Overnight"}


def _capital(r: dict) -> str:
    text = str(r["group"])
    return text[:1].upper() + text[1:]


def _twin(table: str) -> str:
    return f"<details><summary>Show as a table</summary>{table}</details>"


def _tile(label: str, value: str, note: str = "") -> str:
    return f'<div class="tile"><p class="label">{esc(label)}</p><p class="figure">{esc(value)}</p>{f"<p class=note>{esc(note)}</p>" if note else ""}</div>'


def _status(f: dict) -> str:
    c, left_out, unexplained = f["compare"], f["accounts_left_out"], f["unexplained_accounts"]
    differences = c["differing"] + c["only_in_journal"] + c["only_in_ninjatrader"]
    if f["nt_trades"] == 0:
        return '<p class="status warn"><span class="icon" aria-hidden="true">!</span><span><strong>Not compared.</strong> No NinjaTrader Trades export has been loaded, so these results have not been checked against NinjaTrader\'s own trade list.</span></p>'
    if unexplained:
        return (f'<p class="status bad"><span class="icon" aria-hidden="true">×</span><span><strong>Unexplained difference.</strong> {differences} trades differ from NinjaTrader\'s own list '
                f'in {esc(", ".join(unexplained))} and nothing in the data explains it. Those accounts are left out below.</span></p>')
    if differences:
        return (f'<p class="status warn"><span class="icon" aria-hidden="true">!</span><span><strong>{c["matching"]} trades match NinjaTrader\'s own list; {differences} do not.</strong> '
                f'The cause is known (a rejected fill or an exit with no entry), and {esc(", ".join(left_out))} is left out below.</span></p>')
    return (f'<p class="status good"><span class="icon" aria-hidden="true">✓</span><span><strong>All {c["matching"]} trades match NinjaTrader\'s own trade list,</strong> '
            "in count, net result and commission. Every number below is rebuilt from the fills.</span></p>")


def _replay_table(f: dict) -> str:
    cost = f["commission_ticks"] or Decimal("0")
    rows = [[r["target"], r["stop"], r["targets"], r["stops"], r["timeouts"], pct(r["win_rate"]), signed(r["expectancy_ticks"], "0.1"), signed(r["expectancy_ticks"] - cost, "0.1")]
            for r in f["replay"]]
    return _table(["Target", "Stop", "Target first", "Stop first", "Neither", "Target rate", "Ticks each", "After commission"], rows, numeric_from=0)


def _day_rules(f: dict) -> str:
    rows = [[rule_words(r["rule"], r["value"])[:1].upper() + rule_words(r["rule"], r["value"])[1:], r["decisions"], r["dropped"], pct(r["win_rate"]), money(r["net"])] for r in f["day_rules"]]
    return _table(["Rule", "Kept", "Dropped", "Won", "Net"], rows)


def _monte_carlo(f: dict) -> str:
    mc = f["monte_carlo"]
    if mc is None:
        return '<p class="empty">No closed decisions to draw from.</p>'
    tiles = [
        _tile("Paths that ended ahead", pct(mc["ended_ahead"]), f"after {mc['decisions']} decisions"),
        _tile("Middle path", money(mc["final"][50]), f"5% below {money(mc['final'][5])}, 5% above {money(mc['final'][95])}"),
        _tile("Deepest fall from a high", money(mc["deepest_fall"][50]), f"in half of paths. {money(mc['deepest_fall'][95])} or more in 5%"),
    ]
    if mc["evaluation"]:
        e = mc["evaluation"]
        tiles.append(_tile("Passed the evaluation", pct(e["passed"]), f"{money(e['profit_target'])} before a {money(e['trailing_drawdown'])} fall. Failed {pct(e['failed'])}, neither {pct(e['neither'])}"))
    return f'<div class="tiles four">{"".join(tiles)}</div>'


def _checks(checks: list[dict] | None) -> str:
    if not checks:
        return ""
    items = []
    for c in checks:
        kind = "skip" if c["status"] == "skip" else "good" if c["status"] == "pass" else "warn" if c["severity"] == "warn" else "bad"
        icon, word = {"good": ("✓", "Passed"), "warn": ("!", "Warning"), "bad": ("×", "Failed"), "skip": ("–", "Not checked")}[kind]
        name = CHECK_WORDS.get(c["name"], c["name"])
        items.append(f'<li class="status {kind}"><span class="icon" aria-hidden="true">{icon}</span><span><strong>{esc(word)}: {esc(name)}.</strong> {esc(c["observed"][:1].upper() + c["observed"][1:])}.</span></li>')
    return f'<section class="card"><h2>Checks on this run</h2><ul class="checks">{"".join(items)}</ul></section>'


def _heat_tiles(f: dict) -> str:
    heat = f["heat"]
    if not heat["measured"]:
        return ""
    tiles = [
        _tile("Winners, worst point against", f"{num(heat['winner_heat_median'], '0.1')} ticks", "the median"),
        _tile("Winners kept", pct(heat["winner_captured_median"]), "of their best point, the median"),
        _tile("Losers, best point in favour", f"{num(heat['loser_best_median'], '0.1')} ticks", "the median"),
    ]
    if heat["losers_ahead_half_target"] is not None:
        tiles.append(_tile("Losers that were ahead first", str(heat["losers_ahead_half_target"]), f"of {heat['losers']}, by half the target or more"))
    return f'<div class="tiles four">{"".join(tiles)}</div>'


# --------------------------------------------------------------------------- the page


def render(f: dict, decisions: list[dict], title: str = "", checks: list[dict] | None = None) -> str:
    """`decisions` is every closed decision in time order: when, trade_date, net, accounts."""
    p, q = f["by_decision"], f["by_position"]
    first, last = str(f["first_fill"] or "")[:10], str(f["last_fill"] or "")[:10]
    period = f"{_day(first)} to {_day(last)} {last[:4]}" if first and last else "no fills yet"
    tiles = [
        _tile("Decisions", f"{p['count']:,}", f"{q['count']:,} positions, {f['lots']:,} NinjaTrader rows"),
        _tile("Won", pct(p["win_rate"]), f"{p['wins']} won, {p['losses']} lost"),
        _tile("Average win", money(p["average_win"])),
        _tile("Average loss", money(p["average_loss"])),
        _tile("Commission", money(f["commission"]), f"{f['contracts']:,} contracts"),
        _tile("Typical time in a trade", f"{num(f['median_seconds_held'], '1')} s", "the median"),
    ]
    rules = [[RULE_WORDS[r][0].upper() + RULE_WORDS[r][1:], f["rules"].get(r, 0)] for r in f["rules_checked"]]
    accounts = [[a["alias"], a["positions"], a["days"], money(a["net"]), money(a["peak"]), money(a["deepest_fall"]), money(a["worst_day"]),
                 ", ".join(x.replace("_", " ") for x in a["breaches"]) or "none"] for a in f["account_table"]]
    plan_line = ""
    if f["plan"]:
        plan_line = (f"The plan is a {num(f['plan']['target_ticks'], '1')}-tick target and a {num(f['plan']['stop_ticks'], '1')}-tick stop. "
                     f"Before commission it breaks even at {pct(f['plan']['before_costs'])} won.")
    interval = ""
    if p["win_rate_low"] is not None:
        interval = f" With {p['count']} decisions the true rate is plausibly between {pct(p['win_rate_low'])} and {pct(p['win_rate_high'])}."
    excursions = ""
    if f["nt_excursion_rows"] and f["nt_excursion_same"] * 2 > f["nt_excursion_rows"]:
        excursions = (f"<li>NinjaTrader's MAE and MFE columns are identical on {f['nt_excursion_same']:,} of {f['nt_excursion_rows']:,} rows. They hold the size of the result, "
                      "not how far each trade went against you, so they are not used.</li>")
    if f["tick_files"]:
        market_note = (f"<li>{f['tick_files']} tick files read: {f['tick_lines']:,} prints used and {f['ticks_rejected']} rejected, rolled up to {f['bar_seconds']:,} seconds "
                       f"on {f['market_trade_dates']} trade dates. {f['fills_inside']:,} fills are at a price the market traded within two seconds, {f['fills_outside']} are not, "
                       f"and {f['fills_no_market']} have no market data at that moment.</li>")
    else:
        market_note = "<li>No tick data is loaded, so the sections that need the market (how far trades went, other targets and stops, entry conditions) are empty.</li>"
    data_notes = "".join([
        f"<li>{f['files']} export files read. {f['fill_rows']:,} fill rows, of which {f['fill_repeats']:,} were repeats from overlapping exports and {f['fill_conflicts']} changed between exports.</li>",
        f"<li>{f['fills']:,} fills used, {f['fills_rejected']} rejected, in {f['accounts']} accounts.</li>",
        f"<li>Exits with no entry in the data: {f['unmatched_exits']}. Contracts still open: {f['open_contracts']}. Neither is counted as a result.</li>",
        market_note,
        excursions,
        "<li>A trade date follows the exchange: it starts at 18:00 Toronto time the evening before.</li>",
        "<li>An account's balance here is built from closed trades only. A rule that a firm measures on open profit during a trade can be closer than this page shows.</li>",
    ])
    missed = "".join(f"<li>{esc(CONDITION_WORDS.get(k, k)[:1].upper() + CONDITION_WORDS.get(k, k)[1:])}: {v}</li>" for k, v in f["condition_breaches"].items())
    replayed = (f"Each closed decision's entry is replayed on the tick data with a different target and stop. A cell is ticks a contract after commission "
                f"({num(f['commission_ticks'])} ticks), and the outlined cell is the plan. As traded, these {f['replayed']} entries made {signed(f['as_traded_ticks'])} ticks each "
                "before commission. This is the past replayed with hindsight, not a forecast: whichever cell looks best was picked after the fact.") if f["replay"] else ""
    number_rows = ordered(f["number_in_day"], NUMBER_ORDER)
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Trade journal{esc(", " + title if title else "")}</title>
<style>{CSS}</style></head>
<body><main class="viz-root">
<header><h1>Trade journal</h1><p class="sub">{esc(title + " · " if title else "")}{esc(period)} · {f['accounts']} accounts · {f['trade_dates']} trade dates · plan: {esc(f['plan_name'] or 'none')}</p></header>
{_status(f)}
<section class="top">
  <div class="hero"><p class="label">Net result, after commission</p><p class="number">{esc(money(p['net']))}</p>
  <p class="note">{esc(money(f['gross']))} before commission. {esc(money(p['expectancy']))} a decision.</p></div>
  <div class="tiles">{"".join(tiles)}</div>
</section>
<section class="card"><h2>Win rate, and what it has to beat</h2>
<p class="say">{esc(pct(p["win_rate"]))} of decisions made money after commission.{esc(interval)} {esc(plan_line)}</p>
{both(lambda w: win_rate_meter(f, w), FULL)}</section>
<section class="card"><h2>Running total, decision by decision</h2>
<p class="say">Each step is one decision, counted once even when it was copied to several accounts. Hover, or focus the chart and use the arrow keys.</p>
{both(lambda w: running_total_chart(decisions, w), FULL)}
{_twin(_performance_table("Trade date", f["dates"]))}</section>
{_form(f)}
<div class="pair">
<section class="card"><h2>Net by number in the day</h2>
<p class="say">The first, second and third decision of each trade date, and everything after.</p>
{both(lambda w: signed_columns(number_rows, lambda r: str(r["group"]), "Net result by whether a decision was the first, second, third or later of its day", w), HALF)}
{_twin(_performance_table("Decision of the day", number_rows))}</section>
<section class="card"><h2>One account, under day rules</h2>
<p class="say">One account taking every decision once, and what each rule would have kept. The past replayed, not a forecast.</p>
{_day_rules(f)}</section>
</div>
<div class="pair">
<section class="card"><h2>Net by trade date</h2>{both(lambda w: signed_columns(f["dates"], lambda r: _day(r["group"]), "Net result for each trade date", w), HALF)}
{_twin(_performance_table("Trade date", f["dates"]))}</section>
<section class="card"><h2>Net by half hour of entry</h2>{both(lambda w: signed_columns(f["half_hours"], lambda r: str(r["group"]), "Net result by the half hour the decision was opened in", w), HALF)}
{_twin(_performance_table("Half hour", f["half_hours"]))}</section>
</div>
<section class="card"><h2>How decisions ended</h2>
<p class="say">Judged from the entry and exit prices against the plan, because the exports do not say which order closed a trade.</p>
{both(lambda w: count_bars(f["exit_kinds"], KIND_WORDS, w), FULL)}
{_twin(_performance_table("Ended", f["exit_kinds"], lambda r: KIND_WORDS.get(str(r["group"]), str(r["group"])), list(KIND_WORDS)))}</section>
<section class="card"><h2>The same entries with other targets and stops</h2>
<p class="say">{esc(replayed)}</p>
{both(lambda w: replay_grid(f, w), FULL)}
{_twin(_replay_table(f)) if f["replay"] else ""}</section>
<section class="card"><h2>How far trades went</h2>
<p class="say">From the tick data between each entry and exit, for one account per decision: {f["heat"]["measured"]} of {f["decisions"]} decisions have market data.</p>
{_heat_tiles(f)}
<div class="pair inner"><div>{both(lambda w: heat_bars(f, w), HALF)}</div><div></div></div></section>
<section class="card"><h2>Entry conditions</h2>
<p class="say">Trend and volatility rank are the journal's own stand-ins, measured on one-minute bars in the last complete minute before each entry. They are not the indicators on a chart.</p>
<div class="pair inner">
<div><h3>Were the plan's conditions met</h3>{_performance_table("", f["conditions"], _capital, CONDITIONS_ORDER)}{f'<ul class="notes">{missed}</ul>' if missed else ""}</div>
<div><h3>Trend at entry</h3>{_performance_table("", f["alignment"], _capital, ALIGNMENT_ORDER)}</div>
</div>
<h3>Volatility rank at entry</h3>{_performance_table("", f["volatility_bands"], _capital, band_order(f["volatility_bands"]))}</section>
<div class="pair">
<section class="card"><h2>What came before</h2>{_performance_table("The decision came", f["after"], _capital, AFTER_ORDER)}</section>
<section class="card"><h2>Copied to how many accounts</h2>{_performance_table("Accounts", f["copies"])}</section>
</div>
<div class="pair">
<section class="card"><h2>Direction and session</h2>{_performance_table("", f["sides"] + f["sessions"], lambda r: SESSION_WORDS.get(str(r["group"]), str(r["group"])), ["Long", "Short", "regular", "overnight"])}</section>
<section class="card"><h2>Plan rules</h2>{_table(["Rule", "Times"], rules) if rules else '<p class="empty">The plan sets no rules to check.</p>'}</section>
</div>
<section class="card"><h2>The same decisions drawn again at random</h2>
<p class="say">One account's results, drawn again with replacement many times. It shows how wide the spread is from chance alone if each decision were like the ones already made.</p>
{_monte_carlo(f)}</section>
<section class="card"><h2>Accounts</h2>{_table(["Account", "Positions", "Days", "Net", "High", "Deepest fall", "Worst day", "Account rules reached"], accounts)}</section>
{_evaluations(f)}
{_checks(checks)}
<section class="card"><h2>About the data</h2><ul class="notes">{data_notes}</ul></section>
<div id="tip" role="status" aria-live="polite" hidden></div>
</main><script>{SCRIPT}</script></body></html>"""


CSS = """
.viz-root{color-scheme:light;--plane:#f9f9f9;--surface:#fff;--ink:#191919;--ink2:#666;--grid:#e7e7e7;--axis:#c2c2c2;--border:rgba(11,11,11,.10);
--gain:#257de0;--loss:#ec4647;--track:#cce3fd;--good:#0aac23;--warn:#fbb315;--bad:#dc3c3d}
@media (prefers-color-scheme:dark){:root:where(:not([data-theme="light"])) .viz-root{color-scheme:dark;--plane:#0b0b0b;--surface:#191919;--ink:#efefef;--ink2:#9c9c9c;
--grid:#303030;--axis:#474747;--border:rgba(255,255,255,.10);--gain:#338ced;--loss:#eb6263;--track:#0e3d7e}}
:root[data-theme="dark"] .viz-root{color-scheme:dark;--plane:#0b0b0b;--surface:#191919;--ink:#efefef;--ink2:#9c9c9c;--grid:#303030;--axis:#474747;
--border:rgba(255,255,255,.10);--gain:#338ced;--loss:#eb6263;--track:#0e3d7e}
*{box-sizing:border-box}html,body{margin:0}
body{font:15px/1.5 system-ui,-apple-system,"Segoe UI",sans-serif}
.viz-root{background:var(--plane);color:var(--ink);padding:28px 20px 56px;min-height:100vh}
.viz-root>*{max-width:1080px;margin-left:auto;margin-right:auto}
h1{font-size:26px;line-height:1.2;margin:0;font-weight:650}
h2{font-size:16px;margin:0 0 4px;font-weight:650}
.sub,.say,.note,.label{color:var(--ink2);margin:0}
.sub{margin-top:4px}.say{font-size:14px;max-width:74ch;margin-bottom:10px}
header{margin-bottom:16px}
.status{display:flex;gap:10px;align-items:flex-start;background:var(--surface);border:1px solid var(--border);border-radius:10px;padding:12px 14px;margin:0 auto 16px}
.status .icon{flex:none;width:22px;height:22px;border-radius:50%;display:grid;place-items:center;font-weight:700;font-size:13px;color:#fff;background:var(--good)}
.status.warn .icon{background:var(--warn);color:#0b0b0b}.status.bad .icon{background:var(--bad)}
.top{display:grid;grid-template-columns:minmax(260px,1fr) 2fr;gap:16px;margin-bottom:16px}
.hero,.card,.tile{background:var(--surface);border:1px solid var(--border);border-radius:10px}
.hero{padding:20px}.hero .number{font-size:52px;line-height:1.1;font-weight:650;margin:6px 0 8px;letter-spacing:-.01em}
.tiles{display:grid;grid-template-columns:repeat(3,1fr);gap:12px}
.tiles.four{grid-template-columns:repeat(4,1fr);margin:6px 0 12px}.tiles.four .tile{background:var(--plane)}
h3{font-size:14px;margin:14px 0 2px;font-weight:650}.pair.inner{gap:24px}.pair.inner>div{min-width:0}
.plan{fill:none;stroke:var(--ink);stroke-width:2;pointer-events:none}
.checks{list-style:none;padding:0;margin:6px 0 0}.checks .status{border:0;padding:5px 0;margin:0;background:none}
.status.skip .icon{background:var(--axis);color:var(--ink)}
.tile{padding:14px 16px}.tile .figure{font-size:24px;font-weight:650;margin:2px 0 0;line-height:1.25}.note{font-size:13px}.label{font-size:13px}
.card{padding:18px 18px 14px;margin-bottom:16px}
.pair{display:grid;grid-template-columns:1fr 1fr;gap:16px}.pair .card{min-width:0}
.chart{position:relative}svg{display:block;width:100%;height:auto;overflow:visible}.narrow{display:none;max-width:560px}
svg text{font:13px system-ui,-apple-system,"Segoe UI",sans-serif;fill:var(--ink2);font-variant-numeric:tabular-nums}
svg text.value{fill:var(--ink);font-weight:600}svg text.name{fill:var(--ink);font-size:14px}
.grid{stroke:var(--grid);stroke-width:1}.axis{stroke:var(--axis);stroke-width:1}
.line{fill:none;stroke:var(--gain);stroke-width:2;stroke-linejoin:round;stroke-linecap:round}
.wash{fill:var(--gain);opacity:.10}.dot{fill:var(--gain);stroke:var(--surface);stroke-width:2}
.gain,.one{fill:var(--gain)}.loss{fill:var(--loss)}.track{fill:var(--track)}
.reference{stroke:var(--ink2);stroke-width:1.5;stroke-dasharray:6 4}.cross{stroke:var(--axis);stroke-width:1}
.grid,.axis,.line,.wash,.dot,.cross,.reference,svg text{pointer-events:none}
.hit{fill:transparent;outline:none}.mark{outline:none;cursor:default}
.mark:hover path,.mark:focus-visible path{filter:brightness(1.12)}
.mark:focus-visible .hit,rect.hit:focus-visible{stroke:var(--ink);stroke-width:1.5;stroke-dasharray:3 3}
details{margin-top:8px}summary{cursor:pointer;color:var(--ink2);font-size:13px;width:max-content}summary:focus-visible{outline:2px solid var(--gain);outline-offset:2px}
.scroll{overflow-x:auto;background:linear-gradient(to right,var(--surface) 40%,transparent) left/28px 100% no-repeat local,linear-gradient(to left,var(--surface) 40%,transparent) right/28px 100% no-repeat local,radial-gradient(farthest-side at 0 50%,rgba(127,127,127,.38),transparent) left/10px 100% no-repeat scroll,radial-gradient(farthest-side at 100% 50%,rgba(127,127,127,.38),transparent) right/10px 100% no-repeat scroll}
table{border-collapse:collapse;width:100%;font-size:14px;margin-top:6px}
th,td{text-align:left;padding:7px 10px 7px 0;border-bottom:1px solid var(--grid);font-weight:400;white-space:nowrap}
thead th{color:var(--ink2);font-size:13px;border-bottom-color:var(--axis)}tbody th{font-weight:500;white-space:normal}
.n{text-align:right;font-variant-numeric:tabular-nums;padding-right:0;padding-left:14px}
.notes{margin:6px 0 0;padding-left:18px;color:var(--ink2);font-size:14px;max-width:86ch}.notes li{margin:4px 0}
.empty{color:var(--ink2);margin:8px 0}
#tip{position:fixed;z-index:5;pointer-events:none;background:var(--surface);color:var(--ink);border:1px solid var(--border);border-radius:8px;padding:8px 10px;
box-shadow:0 6px 24px rgba(0,0,0,.14);font-size:13px;min-width:150px;max-width:260px}
#tip .t{color:var(--ink2);margin-bottom:4px}#tip .r{display:flex;justify-content:space-between;gap:14px}#tip .r b{font-weight:650;font-variant-numeric:tabular-nums}#tip .r span{color:var(--ink2)}
@media (max-width:520px){table{font-size:13px}th,td{padding-right:2px}.n{padding-left:6px}tbody th{min-width:88px}}
@media (max-width:820px){.top,.pair{grid-template-columns:1fr}.tiles,.tiles.four{grid-template-columns:repeat(2,1fr)}.hero .number{font-size:48px}.wide{display:none}.narrow{display:block}}
@media print{.viz-root{background:#fff;padding:0}details{display:none}.card,.hero,.tile,.status{break-inside:avoid}}
"""

SCRIPT = """
(function(){
  var tip=document.getElementById('tip');
  function show(title,rows,x,y){
    tip.textContent='';
    var t=document.createElement('div');t.className='t';t.textContent=title;tip.appendChild(t);
    rows.forEach(function(r){var d=document.createElement('div');d.className='r';var b=document.createElement('b');b.textContent=r[0];
      var s=document.createElement('span');s.textContent=r[1];d.appendChild(b);d.appendChild(s);tip.appendChild(d);});
    tip.hidden=false;
    var w=tip.offsetWidth,h=tip.offsetHeight,left=x+14,top=y-h-12;
    if(left+w>innerWidth-8)left=x-w-14;if(left<8)left=8;if(top<8)top=y+16;
    tip.style.left=left+'px';tip.style.top=top+'px';
  }
  function hide(){tip.hidden=true;}
  document.querySelectorAll('.mark').forEach(function(m){
    var data=JSON.parse(m.getAttribute('data-tip'));
    m.addEventListener('pointermove',function(e){show(data.title,data.rows,e.clientX,e.clientY);});
    m.addEventListener('pointerleave',hide);
    m.addEventListener('focus',function(){var b=m.getBoundingClientRect();show(data.title,data.rows,b.left+b.width/2,b.top+b.height/3);});
    m.addEventListener('blur',hide);
  });
  document.querySelectorAll('[data-line]').forEach(function(box){
    var pts=JSON.parse(box.getAttribute('data-line')),svg=box.querySelector('svg'),hit=box.querySelector('rect.hit'),
        cross=box.querySelector('.cross'),dot=box.querySelector('.cross-dot'),at=pts.length-1;
    function place(i){
      at=Math.max(0,Math.min(pts.length-1,i));var p=pts[at],r=svg.getBoundingClientRect(),k=r.width/svg.viewBox.baseVal.width;
      cross.setAttribute('x1',p.x);cross.setAttribute('x2',p.x);cross.setAttribute('visibility','visible');
      dot.setAttribute('cx',p.x);dot.setAttribute('cy',p.y);dot.setAttribute('visibility','visible');
      show('Decision '+p.n+' · '+p.when,[[p.total,'running total'],[p.net,'this decision'],[String(p.accounts),p.accounts===1?'account':'accounts']],r.left+p.x*k,r.top+p.y*k);
    }
    function off(){cross.setAttribute('visibility','hidden');dot.setAttribute('visibility','hidden');hide();}
    hit.addEventListener('pointermove',function(e){
      var r=svg.getBoundingClientRect(),x=(e.clientX-r.left)*svg.viewBox.baseVal.width/r.width,best=0,gap=1e9;
      for(var i=0;i<pts.length;i++){var g=Math.abs(pts[i].x-x);if(g<gap){gap=g;best=i;}}
      place(best);
    });
    hit.addEventListener('pointerleave',off);
    hit.addEventListener('focus',function(){place(at);});
    hit.addEventListener('blur',off);
    hit.addEventListener('keydown',function(e){
      if(e.key==='ArrowLeft'){place(at-1);e.preventDefault();}
      else if(e.key==='ArrowRight'){place(at+1);e.preventDefault();}
      else if(e.key==='Home'){place(0);e.preventDefault();}
      else if(e.key==='End'){place(pts.length-1);e.preventDefault();}
    });
  });
})();
"""
