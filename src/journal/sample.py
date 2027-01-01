"""An invented market and the invented trading done in it, written out in NinjaTrader's real file layouts.

Nothing here is real: the accounts (SIM-....), the prices and the results are
made up, and the same seed always writes the same files. The layouts are the
real ones: the two grid exports column for column, and the historical tick
export as NinjaTrader's support forum documents it.

The market comes first. For each of fourteen December days a random walk
prints ticks from 08:30 to 11:40 Toronto time, in quiet and busy stretches.
Every fill is then taken from that tape: an entry is the first print at or
after the moment the trader acts, and the exit is wherever the plan's bracket
(a 16-tick target, a 24-tick stop) is first touched on the tape that follows,
or a manual exit before that. So the fills and the market data agree with each
other the way real ones do, and a target that "should" have filled can be
checked against the prints.

What is planted, and where the tests look for it:

  scale_in            three entry fills in one second, one exit fill: 3 lots, 1 position, too large for the plan
  partial_exit        one entry fill, two exit fills at different prices
  identical_rows      one 2-lot entry closed by two 1-lot fills at the same price in the same second:
                      two NinjaTrader rows that are identical and both real
  big_fill            entries of 1, 1 and 8 closed by one fill of 10
  overnight           a position opened after 18:00 Toronto time: it belongs to the next trade date
  gap_through_stop    the market jumps nine ticks through a stop, which fills seven ticks past it
  copied              from 10 December every position in SIM-0101 is copied to SIM-0102 and SIM-0103,
                      up to two seconds later at whatever the tape says then
  copied_back_to_back two copied decisions four seconds apart, closer than the copy window
  orphan_exit         SIM-0103's first fill is an exit: the export starts in the middle of a position
  open_position       SIM-0204 is still long at the end
  losing_day          SIM-0102 takes six full stops in a row on 8 December and passes its daily limit
  busy_day            SIM-0101 opens ten positions on 14 December, more than the plan allows
  overlap             two exports a week apart that both contain 10 and 11 December, for fills and for ticks
  changed_fill        one fill whose commission was $0.00 in the first export and $1.55 in the second
  rejected            SIM-0909 has a fill with a price that is not on a tick, which breaks its pairing,
                      plus a contract the journal has no terms for
  not_an_export       a CSV in the exports folder that is not a NinjaTrader grid, and a text file in the
                      market folder that is not tick data
  bad_ticks           three tick lines that cannot be used: not a tick line, a price off the tick, no volume
"""
from __future__ import annotations

import bisect
import datetime as dt
import pathlib
import random
from decimal import Decimal
from zoneinfo import ZoneInfo

EXECUTION_HEADER = "Instrument,Action,Quantity,Price,Time,ID,E/X,Position,Order ID,Name,Commission,Rate,Account,Connection,"
TRADE_HEADER = (
    "Trade number,Instrument,Account,Strategy,Market pos.,Qty,Entry price,Exit price,Entry time,Exit time,Entry name,"
    "Exit name,Profit,Cum. net profit,Commission,Clearing Fee,Exchange Fee,IP Fee,NFA Fee,MAE,MFE,ETD,Bars,"
)
DAYS = [dt.date(2026, 12, d) for d in (1, 2, 3, 4, 7, 8, 9, 10, 11, 14, 15, 16, 17, 18)]
FIRST_EXPORT_DAYS, SECOND_EXPORT_DAYS = DAYS[:9], DAYS[7:]
FIRST_STAMP, SECOND_STAMP = "2026-12-11 04-30 PM", "2026-12-18 04-30 PM"
TICK = Decimal("0.25")
TERMS = {"NQ": (TICK, Decimal("20"), Decimal("1.55")), "MNQ": (TICK, Decimal("2"), Decimal("0.45")), "ZZ": (TICK, Decimal("20"), Decimal("1.55"))}
TARGET, STOP, MAX_HOLD = 16, 24, 240  # the sample plan in config/playbook.yml, and how long a position is given
ZONE = ZoneInfo("America/Toronto")


def _clock(moment: dt.datetime) -> str:
    hour = moment.hour % 12 or 12
    return f"{moment:%Y-%m-%d} {hour}:{moment:%M:%S} {'AM' if moment.hour < 12 else 'PM'}"


def _money(value: Decimal) -> str:
    value = value.quantize(Decimal("0.01"))
    return f"-${-value}" if value < 0 else f"${value}"


def _at(day: dt.date, clock: str) -> dt.datetime:
    hour, minute, second = (int(x) for x in clock.split(":"))
    return dt.datetime(day.year, day.month, day.day, hour, minute, second)


def _second(moment: dt.datetime) -> dt.datetime:
    return moment.replace(microsecond=0)


# --------------------------------------------------------------------------- the market


class _Tape:
    """Prints for one contract: (time, price in ticks, volume), in time order."""

    def __init__(self) -> None:
        self.prints: list[tuple] = []
        self._times: list[dt.datetime] = []

    def extend(self, prints: list[tuple]) -> None:
        self.prints = sorted(self.prints + prints, key=lambda p: p[0])
        self._times = [p[0] for p in self.prints]

    def first_at_or_after(self, moment: dt.datetime) -> int:
        return bisect.bisect_left(self._times, moment)


def _morning(rng: random.Random, day: dt.date, price: int) -> list[tuple]:
    """A random walk from 08:30 to 11:40 in stretches that are quiet or busy and lean up, down or neither."""
    moment, end, prints = _at(day, "8:30:00"), _at(day, "11:40:00"), []
    while moment < end:
        stretch_ends = moment + dt.timedelta(seconds=rng.randrange(60, 480))
        lean = rng.choice([-0.08, -0.04, 0.0, 0.0, 0.04, 0.08])
        busy = rng.random() < 0.4
        while moment < stretch_ends and moment < end:
            moment += dt.timedelta(seconds=min(8.0, max(0.05, rng.expovariate(1 / 0.8 if busy else 1 / 1.5))))
            if rng.random() < 0.8:
                size = rng.randrange(1, 5 if busy else 3)
                price += size if rng.random() < 0.5 + lean else -size
            prints.append((moment, price, rng.randrange(1, 6)))
    return prints


def _script(start: dt.datetime, base: int, steps: list[tuple]) -> list[tuple]:
    """Prints written out by hand: (seconds after start, ticks from the base price, volume)."""
    return [(start + dt.timedelta(seconds=s), base + rel, volume) for s, rel, volume in steps]


def _ramp(begin: float, end: float, a: int, b: int) -> list[tuple]:
    """One print a tick, from just past `a` to `b`, spread evenly between two times."""
    count = abs(b - a)
    direction = 1 if b > a else -1
    return [(begin + (end - begin) * (n + 1) / count, a + direction * (n + 1), 1) for n in range(count)]


# --------------------------------------------------------------------------- the trading


class _Book:
    """Collects positions and turns them into export rows."""

    def __init__(self) -> None:
        self.positions: list[dict] = []
        self.cases: dict[str, dict] = {}

    def add(self, account, root, side, entries, exits, case=None, in_trades=True) -> dict:
        """entries and exits are lists of (time, contracts, price). Times are cut to the second, as NinjaTrader exports them."""
        position = {
            "account": account, "instrument": f"{root} MAR27", "root": root, "side": side,
            "entries": [(_second(when), q, Decimal(p)) for when, q, p in entries],
            "exits": [(_second(when), q, Decimal(p)) for when, q, p in exits],
            "in_trades": in_trades,
        }
        self.positions.append(position)
        if case:
            self.cases[case] = position
        return position

    def fills(self) -> list[dict]:
        """One dict per execution, with IDs that rise with time inside each account."""
        rows = []
        for n, p in enumerate(self.positions):
            buy_in = p["side"] == "Long"
            commission = TERMS[p["root"]][2]
            for order, (when, qty, price) in enumerate(p["entries"]):
                rows.append({"p": n, "k": (0, order), "account": p["account"], "instrument": p["instrument"], "action": "Buy" if buy_in else "Sell",
                             "qty": qty, "price": price, "when": when, "effect": "Entry", "commission": commission * qty})
            for order, (when, qty, price) in enumerate(p["exits"]):
                rows.append({"p": n, "k": (1, order), "account": p["account"], "instrument": p["instrument"], "action": "Sell" if buy_in else "Buy",
                             "qty": qty, "price": price, "when": when, "effect": "Exit", "commission": commission * qty})
        # Inside an account a position's exit comes before the next position's entry, even in the same second.
        first_fill = {n: min(r["when"] for r in rows if r["p"] == n) for n in {r["p"] for r in rows}}
        rows.sort(key=lambda r: (r["account"], first_fill[r["p"]], r["p"], r["k"]))
        counters: dict[str, int] = {}
        for r in rows:
            base = 700_000_000_000 + int(r["account"][-4:]) * 1_000_000
            counters[r["account"]] = counters.get(r["account"], base) + 9 + (r["p"] * 7 + r["k"][1]) % 4
            r["id"] = str(counters[r["account"]])
        return rows

    def trades(self) -> list[dict]:
        """What NinjaTrader's Trades grid would show: first in first out inside each position."""
        rows = []
        for p in self.positions:
            if not p["in_trades"] or not p["exits"]:
                continue
            _tick, point, commission = TERMS[p["root"]]
            sign = 1 if p["side"] == "Long" else -1
            queue = [[when, qty, price] for when, qty, price in p["entries"]]
            for exit_when, exit_qty, exit_price in p["exits"]:
                while exit_qty and queue:
                    take = min(queue[0][1], exit_qty)
                    gross = (exit_price - queue[0][2]) * sign * take * point
                    rows.append({"account": p["account"], "instrument": p["instrument"], "side": p["side"], "qty": take, "entry_price": queue[0][2],
                                 "exit_price": exit_price, "entry_when": queue[0][0], "exit_when": exit_when, "gross": gross, "commission": commission * take * 2})
                    exit_qty -= take
                    queue[0][1] -= take
                    if queue[0][1] == 0:
                        queue.pop(0)
        rows.sort(key=lambda r: (r["account"], r["exit_when"], r["entry_when"]))
        return rows


def _bracket(tape: _Tape, i: int, side: str) -> tuple[int, str, int]:
    """Walk the tape after print i until the plan's bracket is touched or time runs out: (print, why, price in ticks)."""
    t0, p0, _volume = tape.prints[i]
    sign = 1 if side == "Long" else -1
    for j in range(i + 1, len(tape.prints)):
        when, price, _volume = tape.prints[j]
        move = (price - p0) * sign
        if move >= TARGET:
            return j, "target", p0 + sign * TARGET  # a limit order fills at its own price
        if move <= -STOP:
            return j, "stop", price  # a stop fills wherever the market is
        if (when - t0).total_seconds() >= MAX_HOLD or when.date() != t0.date():
            return j, "time", price
    return len(tape.prints) - 1, "time", tape.prints[-1][1]


def _session(book: _Book, rng: random.Random, tape: _Tape, account: str, root: str, start: dt.datetime, count: int,
             size=(1, 1, 1, 1, 2), copies: tuple[str, ...] = (), pause=(70, 420)) -> None:
    """One position after another, each taken from the tape, optionally copied to other accounts a moment later."""
    moment = start
    lost = False
    price = lambda ticks: Decimal(ticks) * TICK  # noqa: E731
    for _n in range(count):
        i = tape.first_at_or_after(moment)
        if i >= len(tape.prints) - 2 or tape.prints[i][0].date() != start.date() or tape.prints[i][0].hour >= 11 and tape.prints[i][0].minute >= 30:
            return
        side = rng.choice(["Long", "Short"])
        qty = rng.choice(size)
        j, why, exit_ticks = _bracket(tape, i, side)
        if rng.random() < 0.10 and j - i > 2:  # closed by hand before the bracket was reached
            j = rng.randrange(i + 1, j)
            why, exit_ticks = "manual", tape.prints[j][1]
        entry_when, exit_when = tape.prints[i][0], tape.prints[j][0]
        book.add(account, root, side, [(entry_when, qty, price(tape.prints[i][1]))], [(exit_when, qty, price(exit_ticks))])
        last_exit = exit_when
        for follower in copies:
            fi = tape.first_at_or_after(entry_when + dt.timedelta(seconds=rng.randrange(0, 3)))
            if why == "manual":
                fj = tape.first_at_or_after(exit_when + dt.timedelta(seconds=rng.randrange(0, 2)))
                fj = min(max(fj, fi + 1), len(tape.prints) - 1)
                follower_exit = tape.prints[fj][1]
            else:
                fj, _why, follower_exit = _bracket(tape, fi, side)
            book.add(follower, root, side, [(tape.prints[fi][0], qty, price(tape.prints[fi][1]))], [(tape.prints[fj][0], qty, price(follower_exit))])
            last_exit = max(last_exit, tape.prints[fj][0])
        result = (exit_ticks - tape.prints[i][1]) * (1 if side == "Long" else -1)
        # Most of the time there is a pause. After a loss, sometimes there is not.
        gap = rng.randrange(8, 40) if lost and rng.random() < 0.5 else rng.randrange(*pause)
        lost = result < 0
        moment = _second(last_exit) + dt.timedelta(seconds=3 + gap)


def build(seed: int = 7) -> tuple[_Book, dict[str, _Tape]]:
    """The market for each contract, and everything traded in it."""
    rng, tape_rng = random.Random(seed), random.Random(seed * 1000 + 1)
    book, nq, mnq = _Book(), _Tape(), _Tape()
    price = 80_000  # 20,000.00 in quarter-point ticks
    ends = {}
    for day in DAYS:
        morning = _morning(tape_rng, day, price + tape_rng.randrange(-60, 60))
        nq.extend(morning)
        mnq.extend(morning[::2])  # the micro contract prints the same prices, less often
        price = ends[day] = morning[-1][1]

    def hand(day, clock, steps, also_micro=False) -> tuple[dt.datetime, int]:
        """Write a stretch of tape by hand, starting from where that day's tape last stood."""
        start = _at(day, clock)
        base = ends[day]
        prints = _script(start, base, [(-20.0, 0, 1), (-12.0, -1, 1), (-5.0, 0, 2)] + steps)
        nq.extend(prints)
        if also_micro:
            mnq.extend(prints)
        ends[day] = prints[-1][1]
        return start, base

    p = lambda ticks: Decimal(ticks) * TICK  # noqa: E731
    sec = lambda start, s: start + dt.timedelta(seconds=s)  # noqa: E731

    t, b = hand(DAYS[1], "13:00:00", [(0.1, 0, 1), (0.2, 1, 2), (0.3, 2, 2)] + _ramp(0.5, 9.2, 2, 18) + [(9.3, 18, 5)])
    book.add("SIM-0101", "NQ", "Long", [(t, 1, p(b)), (t, 2, p(b + 1)), (t, 2, p(b + 2))], [(sec(t, 9), 5, p(b + 18))], case="scale_in")

    t, b = hand(DAYS[2], "13:10:00", [(0.1, 0, 2)] + _ramp(0.5, 6.2, 0, -16) + [(6.3, -16, 1)] + _ramp(8.0, 11.2, -16, -15) + [(11.3, -15, 1)])
    book.add("SIM-0101", "NQ", "Short", [(t, 2, p(b))], [(sec(t, 6), 1, p(b - 16)), (sec(t, 11), 1, p(b - 15))], case="partial_exit")

    t, b = hand(DAYS[3], "13:20:00", [(0.1, 0, 2)] + _ramp(0.5, 7.1, 0, -16) + [(7.2, -16, 1), (7.3, -16, 1)])
    book.add("SIM-0101", "NQ", "Short", [(t, 2, p(b))], [(sec(t, 7), 1, p(b - 16)), (sec(t, 7), 1, p(b - 16))], case="identical_rows")

    t, b = hand(DAYS[4], "13:30:00", [(0.1, 1, 1), (0.2, 0, 1), (0.3, -1, 8)] + _ramp(0.5, 6.2, -1, -17) + [(6.3, -17, 10)])
    book.add("SIM-0101", "NQ", "Short", [(t, 1, p(b + 1)), (t, 1, p(b)), (t, 8, p(b - 1))], [(sec(t, 6), 10, p(b - 17))], case="big_fill")

    # losing_day: six full stops with two contracts, each re-entered 25 seconds after the last.
    steps, level, entries = [], 0, []
    for n in range(6):
        at = 45.0 * n
        steps += [(at + 0.1, level, 2)] + _ramp(at + 1.0, at + 20.2, level, level - STOP) + [(at + 30.0, level - STOP - 1, 1)]
        entries.append((at, level))
        level -= STOP + 1
    t, b = hand(dt.date(2026, 12, 8), "12:00:00", steps)
    for n, (at, level) in enumerate(entries):
        book.add("SIM-0102", "NQ", "Long", [(sec(t, at), 2, p(b + level))], [(sec(t, at + 20), 2, p(b + level - STOP))], case="losing_day" if n == 0 else None)

    t, b = hand(DAYS[5], "20:15:00", [(0.1, 0, 1)] + _ramp(1.0, 40.2, 0, 16) + [(40.3, 16, 1)])
    book.add("SIM-0101", "NQ", "Long", [(t, 1, p(b))], [(sec(t, 40), 1, p(b + 16))], case="overnight")

    # gap_through_stop: 22 ticks against the position, then one print nine ticks lower. The stop sits at 24.
    t, b = hand(DAYS[6], "13:05:00", [(0.1, 0, 1)] + _ramp(1.0, 20.2, 0, -22) + [(20.6, -31, 3), (22.0, -30, 1)])
    book.add("SIM-0101", "NQ", "Long", [(t, 1, p(b))], [(sec(t, 20), 1, p(b - 31))], case="gap_through_stop")

    # copied_back_to_back: two decisions four seconds apart, each in three accounts, the followers one second behind.
    t, b = hand(dt.date(2026, 12, 15), "13:40:00", [(0.1, 0, 1), (1.1, 1, 2), (1.4, 2, 1), (1.7, 3, 1), (2.1, 4, 1), (3.1, 5, 2), (4.1, 6, 1), (5.1, 7, 2),
                                                    (5.4, 8, 1), (5.7, 9, 1), (6.1, 10, 1), (7.1, 11, 2)])
    for n, (at, level) in enumerate([(0, 0), (4, 6)]):
        book.add("SIM-0101", "NQ", "Long", [(sec(t, at), 1, p(b + level))], [(sec(t, at + 2), 1, p(b + level + 4))], case="copied_back_to_back" if n == 0 else None)
        for follower in ("SIM-0102", "SIM-0103"):
            book.add(follower, "NQ", "Long", [(sec(t, at + 1), 1, p(b + level + 1))], [(sec(t, at + 3), 1, p(b + level + 5))])

    t, b = hand(DAYS[-1], "15:30:00", [(0.1, 0, 2), (10.0, 1, 1), (20.0, 0, 1)], also_micro=True)
    book.add("SIM-0204", "MNQ", "Long", [(t, 2, p(b))], [], case="open_position")

    for i, day in enumerate(DAYS):
        copies = ("SIM-0102", "SIM-0103") if i >= 7 else ()
        if day == dt.date(2026, 12, 14):
            _session(book, rng, nq, "SIM-0101", "NQ", _at(day, "9:31:05"), 10, copies=copies, pause=(20, 90))  # busy_day
        else:
            _session(book, rng, nq, "SIM-0101", "NQ", _at(day, "9:31:05"), rng.randrange(4, 7), copies=copies)
        if 2 <= i <= 6:
            _session(book, rng, nq, "SIM-0102", "NQ", _at(day, "9:45:30"), rng.randrange(3, 6))
        _session(book, rng, mnq, "SIM-0204", "MNQ", _at(day, "10:02:10"), rng.randrange(2, 5), size=(1, 2, 3, 5))

    def on_tape(day, clock) -> tuple[dt.datetime, Decimal]:
        print_ = nq.prints[nq.first_at_or_after(_at(day, clock))]
        return print_[0], p(print_[1])

    # orphan_exit: an exit before SIM-0103 has any entry. NinjaTrader is assumed to show no trade for it
    # (that has not been checked against a real export that starts in the middle of a position).
    when, at_price = on_tape(dt.date(2026, 12, 10), "9:20:00")
    book.add("SIM-0103", "NQ", "Long", [], [(when, 1, at_price)], case="orphan_exit", in_trades=False)

    # rejected: the second round trip's exit is not on a tick, so NinjaTrader's pairing can no longer be rebuilt.
    day = dt.date(2026, 12, 14)
    for case, clock_in, clock_out, nudge in (("rejected_first", "10:00:00", "10:00:30", 0), ("rejected_off_tick", "10:05:00", "10:05:30", Decimal("0.10")),
                                             ("rejected_third", "10:10:00", "10:10:30", 0)):
        (in_when, in_price), (out_when, out_price) = on_tape(day, clock_in), on_tape(day, clock_out)
        book.add("SIM-0909", "NQ", "Long", [(in_when, 1, in_price)], [(out_when, 1, out_price + nudge)], case=case)
    book.add("SIM-0909", "ZZ", "Long", [(_at(day, "10:15:00"), 1, Decimal("150.00"))], [(_at(day, "10:15:30"), 1, Decimal("151.00"))], case="rejected_unknown_contract")
    return book, {"NQ": nq, "MNQ": mnq}


# --------------------------------------------------------------------------- writing the files


def _execution_lines(fills: list[dict], days: list[dt.date], zero_commission_id: str | None = None) -> list[str]:
    lines = [EXECUTION_HEADER]
    for r in fills:
        if r["when"].date() not in days:
            continue
        commission = Decimal("0") if r["id"] == zero_commission_id else r["commission"]
        lines.append(",".join([r["instrument"], r["action"], str(r["qty"]), f"{r['price']:.2f}", _clock(r["when"]), r["id"], r["effect"], "-", "", "",
                               _money(commission), "1", r["account"], "Sim", ""]))
    return lines


def _trade_lines(trades: list[dict], days: list[dt.date], short_commission: tuple | None = None) -> list[str]:
    lines, running, number = [TRADE_HEADER], Decimal("0"), 0
    for t in trades:
        if t["exit_when"].date() not in days:
            continue
        commission = t["commission"]
        if short_commission and (t["account"], t["exit_when"], t["exit_price"]) == short_commission:
            commission = commission / 2  # the exit's commission had not been posted yet
        number += 1
        profit = t["gross"] - commission
        running += profit
        size = abs(t["gross"])  # with no price history NinjaTrader writes the size of the result into both columns
        lines.append(",".join([str(number), t["instrument"], t["account"], "", t["side"], str(t["qty"]), f"{t['entry_price']:.2f}", f"{t['exit_price']:.2f}",
                               _clock(t["entry_when"]), _clock(t["exit_when"]), "", "", _money(profit), _money(running), _money(commission),
                               "$0.00", "$0.00", "$0.00", "$0.00", _money(size), _money(size), _money(size - profit), "0", ""]))
    return lines


def tick_line(when: dt.datetime, price_ticks: int, volume: int) -> str:
    """One print the way NinjaTrader's historical data export writes it: UTC, seven digits of a second, last;bid;ask;volume."""
    utc = when.replace(tzinfo=ZONE).astimezone(dt.timezone.utc)
    last = Decimal(price_ticks) * TICK
    return f"{utc:%Y%m%d %H%M%S} {utc.microsecond * 10:07d};{last:.2f};{last - TICK:.2f};{last:.2f};{volume}"


def _tick_lines(tape: _Tape, keep) -> list[str]:
    return [tick_line(*print_) for print_ in tape.prints if keep(print_[0])]


def write_landing(folder: str | pathlib.Path, market: str | pathlib.Path | None = None, seed: int = 7) -> dict:
    """Write the sample exports into `folder`, and the tick files into `market` when one is given.

    Returns what was planted, for the tests.
    """
    root = pathlib.Path(folder)
    root.mkdir(parents=True, exist_ok=True)
    book, tapes = build(seed)
    fills, trades = book.fills(), book.trades()

    # changed_fill: SIM-0101's last exit on 11 December shows no commission in the first export.
    changed = [r for r in fills if r["account"] == "SIM-0101" and r["when"].date() == dt.date(2026, 12, 11) and r["effect"] == "Exit"][-1]
    files = {
        f"NinjaTrader Grid {FIRST_STAMP} Executions.csv": _execution_lines(fills, FIRST_EXPORT_DAYS, zero_commission_id=changed["id"]),
        f"NinjaTrader Grid {FIRST_STAMP} Trades.csv": _trade_lines(trades, FIRST_EXPORT_DAYS, short_commission=("SIM-0101", changed["when"], changed["price"])),
        f"NinjaTrader Grid {SECOND_STAMP} Executions.csv": _execution_lines(fills, SECOND_EXPORT_DAYS),
        f"NinjaTrader Grid {SECOND_STAMP} Trades.csv": _trade_lines(trades, SECOND_EXPORT_DAYS),
        "watchlist.csv": ["Symbol,Note,", "NQ,not an export,"],
    }
    for name, lines in files.items():
        (root / name).write_text("\r\n".join(lines) + "\r\n", encoding="utf-8")

    market_files = {}
    if market is not None:
        target = pathlib.Path(market)
        target.mkdir(parents=True, exist_ok=True)
        cut = _at(dt.date(2026, 12, 11), "10:30:00")  # the first tick export was made part-way through 11 December
        first = _tick_lines(tapes["NQ"], lambda when: when.date() in FIRST_EXPORT_DAYS and when < cut)
        bad = ["this is not a tick", "20261201 133000 0000000;20000.10;20000.00;20000.10;1", "20261201 133001 0000000;20000.00;19999.75;20000.00;0"]
        market_files = {
            "NQ 03-27.Last.txt": first[:500] + bad + first[500:],
            "NQ 03-27.Last 2026-12-18.txt": _tick_lines(tapes["NQ"], lambda when: when.date() in SECOND_EXPORT_DAYS),
            "MNQ 03-27.Last.txt": _tick_lines(tapes["MNQ"], lambda when: True),
            "NQ 03-27.Bid.txt": first[:3],
            "notes.txt": ["not market data"],
        }
        for name, lines in market_files.items():
            (target / name).write_text("\r\n".join(lines) + "\r\n", encoding="utf-8")

    by_position = {}
    for r in fills:
        by_position.setdefault(r["p"], []).append(r)
    cases = {}
    for name, position in book.cases.items():
        rows = by_position[book.positions.index(position)]
        cases[name] = {"account": position["account"], "ids": [r["id"] for r in rows], "first_id": rows[0]["id"]}
    cases["changed_fill"] = {"account": "SIM-0101", "ids": [changed["id"]], "first_id": changed["id"]}
    return {
        "files": sorted(files), "market_files": sorted(market_files), "cases": cases, "fills": len(fills), "trades": len(trades),
        "ticks": {name: len(lines) for name, lines in market_files.items()},
    }
