"""The whole journal again, in plain Python, one fill at a time.

This is the second calculation. The Spark job works in sets: window functions
and one join. This file walks the fills in time order with a queue, the way
you would do it by hand. Neither imports the other. The tests run both on the
same exports and require the same trades, positions, decisions and statistics,
and scripts/check_local.py runs this one on your own exports with no Spark.

Words used here and everywhere else:

  fill       one execution, one row of the Executions export
  lot        one entry fill matched with one exit fill, first in first out.
             This is what NinjaTrader calls a trade.
  position   everything in one account and instrument from flat back to flat
  decision   positions opened in different accounts, the same direction, within
             a few seconds of each other: one decision placed by a trade copier
"""
from __future__ import annotations

import datetime as dt
from collections import Counter, defaultdict, deque
from dataclasses import dataclass, field
from decimal import Decimal

from . import exports
from .settings import Settings, alias, minutes

ZERO = Decimal("0")
DEFAULT_COOL_OFF = 60


# --------------------------------------------------------------------------- rows to fills


@dataclass
class Fill:
    account: str
    execution_id: str
    instrument: str
    root: str
    action: str  # Buy or Sell
    effect: str  # Entry or Exit
    qty: int
    price: Decimal
    local: dt.datetime  # as NinjaTrader wrote it
    utc: dt.datetime
    commission: Decimal
    source: str = ""

    @property
    def order(self) -> tuple:
        # Time, then the execution ID as a number: NinjaTrader's times stop at the second.
        return (self.utc, len(self.execution_id), self.execution_id)


def fill_problems(row: dict, settings: Settings) -> list[str]:
    """The names of the rules one Executions row breaks. Empty when the row is usable."""
    broken = []
    if not row.get("Account"):
        broken.append("account_present")
    if not row.get("ID"):
        broken.append("id_present")
    if exports.timestamp(row.get("Time"), settings.python_time_format) is None:
        broken.append("time_parses")
    parsed = exports.instrument(row.get("Instrument"))
    known = parsed is not None and parsed[0] in settings.instruments
    if not known:
        broken.append("instrument_known")
    if row.get("Action") not in ("Buy", "Sell"):
        broken.append("action_is_buy_or_sell")
    if row.get("E/X") not in ("Entry", "Exit"):
        broken.append("effect_is_entry_or_exit")
    qty = exports.number(row.get("Quantity"))
    if qty is None or qty <= 0 or qty != qty.to_integral_value():
        broken.append("quantity_above_zero")
    price = exports.number(row.get("Price"))
    if price is None or price <= 0:
        broken.append("price_above_zero")
    elif known and price % settings.instruments[parsed[0]].tick_size != 0:
        broken.append("price_on_tick")
    commission = exports.money(row.get("Commission")) if row.get("Commission") else ZERO
    if commission is None or commission < 0:
        broken.append("commission_is_amount")
    return broken


def read_folder(folder, settings: Settings) -> dict:
    """Every export in a folder, in file-name order, as raw rows tagged with their file."""
    executions, trades, skipped, files = [], [], [], []
    for path in exports.list_exports(folder):
        kind, _header, rows = exports.read_export(path)
        if kind is None:
            skipped.append(path.name)
            continue
        files.append({"name": path.name, "kind": kind, "rows": len(rows)})
        for row in rows:
            (executions if kind == "executions" else trades).append({**row, "_file": path.name})
    return {"executions": executions, "trades": trades, "skipped": skipped, "files": files}


def fills_from_rows(rows: list[dict], settings: Settings) -> dict:
    """Keep the newest version of each execution, then check it.

    Exports overlap: a month-to-date export today repeats yesterday's rows. An
    execution is identified by account and ID, the version in the last file
    wins, and a version that differs from an earlier one is counted.
    """
    newest, changed = {}, set()
    content = lambda r: tuple(r.get(k) or "" for k in ("Instrument", "Action", "Quantity", "Price", "Time", "E/X", "Commission"))  # noqa: E731
    for row in rows:  # rows arrive in file-name order
        key = (row.get("Account") or "", row.get("ID") or "")
        if key in newest and content(newest[key]) != content(row):
            changed.add(key)
        newest[key] = row
    conflicts = len(changed)
    fills, rejected = [], []
    for row in newest.values():
        broken = fill_problems(row, settings)
        if broken:
            rejected.append({"account": row.get("Account") or "", "id": row.get("ID") or "", "failed_rules": broken})
            continue
        root, _month = exports.instrument(row["Instrument"])
        local = exports.timestamp(row["Time"], settings.python_time_format)
        fills.append(
            Fill(
                account=row["Account"], execution_id=row["ID"], instrument=row["Instrument"].upper(), root=root,
                action=row["Action"], effect=row["E/X"], qty=int(exports.number(row["Quantity"])),
                price=exports.number(row["Price"]), local=local, utc=settings.to_utc(local),
                commission=exports.money(row["Commission"]) if row.get("Commission") else ZERO, source=row.get("_file", ""),
            )
        )
    fills.sort(key=lambda f: (f.account, f.instrument, f.order))
    return {"fills": fills, "rejected": rejected, "rows": len(rows), "repeats": len(rows) - len(newest), "conflicts": conflicts}


# --------------------------------------------------------------------------- NinjaTrader's own trades


def trade_key(account, instrument, side, qty, entry_price, exit_price, entry_local, exit_local) -> tuple:
    return (account, instrument, side, int(qty), Decimal(entry_price), Decimal(exit_price), entry_local, exit_local)


def ninjatrader_trades(rows: list[dict], settings: Settings) -> dict:
    """NinjaTrader's Trades export as {trade key: [count, profit, commission]}.

    A Trades row has no ID of its own, and two rows can be identical and both
    real (two one-lot exits at the same price in the same second). So a row is
    identified by its content plus its number among identical rows in its file,
    and across overlapping files the count for a key is the largest count any
    one file shows.
    """
    per_file, rejected = defaultdict(lambda: defaultdict(lambda: [0, ZERO, ZERO])), 0
    fmt = settings.python_time_format
    for row in rows:
        parsed = exports.instrument(row.get("Instrument"))
        entry, exit_ = exports.timestamp(row.get("Entry time"), fmt), exports.timestamp(row.get("Exit time"), fmt)
        qty, entry_price, exit_price = (exports.number(row.get(k)) for k in ("Qty", "Entry price", "Exit price"))
        profit, commission = exports.money(row.get("Profit")), exports.money(row.get("Commission"))
        usable = (
            row.get("Account") and parsed is not None and parsed[0] in settings.instruments and entry and exit_
            and row.get("Market pos.") in ("Long", "Short") and qty is not None and qty > 0
            and entry_price is not None and exit_price is not None and profit is not None and commission is not None
        )
        if usable:
            tick = settings.instruments[parsed[0]].tick_size
            usable = entry_price % tick == 0 and exit_price % tick == 0
        if not usable:
            rejected += 1
            continue
        key = trade_key(row["Account"], row["Instrument"].upper(), row["Market pos."], qty, entry_price, exit_price, entry, exit_)
        seen = per_file[row.get("_file", "")][key]
        seen[0] += 1
        seen[1] += profit
        seen[2] += commission
    merged: dict[tuple, list] = {}
    for name in sorted(per_file):  # the last file wins when counts tie
        for key, seen in per_file[name].items():
            if key not in merged or seen[0] >= merged[key][0]:
                merged[key] = list(seen)
    excursions = [(exports.money(r.get("MAE")), exports.money(r.get("MFE"))) for r in rows]
    excursions = [(a, b) for a, b in excursions if a is not None and b is not None]
    same = sum(1 for a, b in excursions if a == b)
    return {
        "trades": merged,
        "count": sum(v[0] for v in merged.values()),
        "rejected": rejected,
        "rows": len(rows),
        # NinjaTrader fills MAE and MFE from price history. With none loaded it writes the size of the
        # result into both, which says nothing about how far the trade went against you.
        "excursion_rows": len(excursions),
        "excursion_same": same,
    }


# --------------------------------------------------------------------------- lots and positions


@dataclass
class Lot:
    account: str
    instrument: str
    root: str
    side: str
    qty: int
    entry: Fill
    exit: Fill
    points: Decimal
    gross: Decimal
    commission: Decimal

    @property
    def net(self) -> Decimal:
        return self.gross - self.commission

    @property
    def key(self) -> tuple:
        return trade_key(self.account, self.instrument, self.side, self.qty, self.entry.price, self.exit.price, self.entry.local, self.exit.local)


@dataclass
class Position:
    account: str
    instrument: str
    root: str
    side: str
    first_execution_id: str
    opened: dt.datetime  # UTC
    opened_local: dt.datetime
    entries: list = field(default_factory=list)  # (fill, qty)
    exits: list = field(default_factory=list)  # (fill, qty actually closing something)
    peak: int = 0
    open_qty: int = 0
    mixed_sides: bool = False
    # filled in when the position closes, and by the passes that follow
    status: str = "open"
    closed: dt.datetime | None = None
    contracts: int = 0
    avg_entry: Decimal = ZERO
    avg_exit: Decimal | None = None
    ticks: Decimal | None = None
    gross: Decimal = ZERO
    commission: Decimal = ZERO
    net: Decimal = ZERO
    seconds_held: int | None = None
    opened_trade_date: dt.date | None = None
    trade_date: dt.date | None = None
    session: str = ""
    half_hour: str = ""
    exit_kind: str = ""
    after: str = ""
    ordinal_in_day: int = 0
    decision: str = ""
    broken_rules: list = field(default_factory=list)

    @property
    def key(self) -> tuple:
        return (self.account, self.first_execution_id)


def keep_positions(fills: list[Fill], settings: Settings) -> dict:
    """Walk each account's fills in time order with a first-in-first-out queue.

    An entry joins the back of the queue. An exit takes contracts from the
    front, oldest first, and each (entry fill, exit fill) pair it touches is one
    lot. An exit that finds the queue empty has no entry in the data, because
    the export started in the middle of a position: it is set aside, not
    guessed at.
    """
    lots, unmatched, positions = [], [], []
    by_book = defaultdict(list)
    for f in fills:
        by_book[(f.account, f.instrument)].append(f)
    for (account, instrument), book in sorted(by_book.items()):
        terms = settings.instruments[book[0].root]
        queue: deque = deque()  # [entry fill, contracts still open]
        current: Position | None = None
        for f in sorted(book, key=lambda x: x.order):
            if f.effect == "Entry":
                if current is None:
                    current = Position(
                        account=account, instrument=instrument, root=f.root, side="Long" if f.action == "Buy" else "Short",
                        first_execution_id=f.execution_id, opened=f.utc, opened_local=f.local,
                    )
                elif (f.action == "Buy") != (current.side == "Long"):
                    current.mixed_sides = True
                queue.append([f, f.qty])
                current.entries.append((f, f.qty))
                current.open_qty += f.qty
                current.peak = max(current.peak, current.open_qty)
                continue
            remaining = f.qty
            while remaining and queue:
                entry, left = queue[0]
                take = min(left, remaining)
                sign = 1 if entry.action == "Buy" else -1
                points = (f.price - entry.price) * sign
                lots.append(
                    Lot(
                        account=account, instrument=instrument, root=f.root, side="Long" if sign == 1 else "Short", qty=take,
                        entry=entry, exit=f, points=points, gross=points * take * terms.point_value,
                        commission=entry.commission * take / entry.qty + f.commission * take / f.qty,
                    )
                )
                remaining -= take
                queue[0][1] -= take
                if queue[0][1] == 0:
                    queue.popleft()
            closing = f.qty - remaining
            if remaining:
                unmatched.append({"account": account, "instrument": instrument, "execution_id": f.execution_id, "qty": remaining, "local": f.local})
            if closing and current is not None:
                if (f.action == "Buy") == (current.side == "Long"):
                    current.mixed_sides = True
                current.exits.append((f, closing))
                current.open_qty -= closing
                if current.open_qty == 0:
                    positions.append(_close(current, settings))
                    current = None
        if current is not None:
            positions.append(_measure(current, settings))
    open_lots = sum(p.open_qty for p in positions if p.status == "open")
    return {"lots": lots, "unmatched": unmatched, "positions": positions, "open_contracts": open_lots}


def _measure(p: Position, settings: Settings) -> Position:
    terms = settings.instruments[p.root]
    p.contracts = sum(q for _f, q in p.entries)
    p.avg_entry = sum(f.price * q for f, q in p.entries) / p.contracts
    p.commission = sum(f.commission for f, _q in p.entries) + sum(f.commission * q / f.qty for f, q in p.exits)
    p.opened_trade_date = settings.trade_date(p.opened)
    p.trade_date = p.opened_trade_date
    p.session = settings.session(p.opened)
    p.half_hour = settings.half_hour(p.opened)
    closed_qty = sum(q for _f, q in p.exits)
    if closed_qty:
        p.avg_exit = sum(f.price * q for f, q in p.exits) / closed_qty
    if p.status == "closed":
        sign = 1 if p.side == "Long" else -1
        p.gross = sign * (sum(f.price * q for f, q in p.exits) - sum(f.price * q for f, q in p.entries)) * terms.point_value
        p.net = p.gross - p.commission
        p.ticks = p.gross / (terms.point_value * p.contracts) / terms.tick_size
        p.closed = max(f.utc for f, _q in p.exits)
        p.seconds_held = int((p.closed - p.opened).total_seconds())
        p.trade_date = settings.trade_date(p.closed)
        p.exit_kind = exit_kind(p.ticks, settings.playbook)
    return p


def _close(p: Position, settings: Settings) -> Position:
    p.status = "closed"
    return _measure(p, settings)


def exit_kind(ticks: Decimal, plan: dict) -> str:
    """Where a position ended relative to the plan, judged from prices alone."""
    target, stop = plan.get("target_ticks"), plan.get("stop_ticks")
    if ticks == 0:
        return "scratch"
    if ticks > 0:
        if target is None:
            return "win"
        return "target" if ticks >= Decimal(str(target)) - Decimal(str(plan.get("target_tolerance_ticks", 0))) else "before_target"
    if stop is None:
        return "loss"
    if -ticks < Decimal(str(stop)):
        return "before_stop"
    return "stop" if -ticks <= Decimal(str(stop)) + Decimal(str(plan.get("stop_slippage_ticks", 0))) else "past_stop"


# --------------------------------------------------------------------------- NinjaTrader comparison


def compare(lots: list[Lot], nt: dict, rejected: list[dict], unmatched: list[dict]) -> dict:
    """Set the journal's lots beside NinjaTrader's trades, account by account.

    An account is 'reconciled' when every trade key has the same count, net
    result and commission on both sides. Differences in an account that also
    has a rejected fill or an unmatched exit are 'held': the cause is known and
    the account is left out of the statistics. Differences with no such cause
    are 'unexplained', and the run fails on them.
    """
    mine: dict[tuple, list] = defaultdict(lambda: [0, ZERO, ZERO])
    for lot in lots:
        seen = mine[lot.key]
        seen[0] += 1
        seen[1] += lot.net
        seen[2] += lot.commission
    theirs = nt["trades"]
    per_account: dict[str, Counter] = defaultdict(Counter)
    for key in set(mine) | set(theirs):
        account = key[0]
        a, b = mine.get(key), theirs.get(key)
        if a and b and a[0] == b[0] and abs(a[1] - b[1]) < Decimal("0.005") and abs(a[2] - b[2]) < Decimal("0.005"):
            per_account[account]["matching"] += a[0]
        elif a and b:
            per_account[account]["differing"] += max(a[0], b[0])
        elif a:
            per_account[account]["only_in_journal"] += a[0]
        else:
            per_account[account]["only_in_ninjatrader"] += b[0]
    with_rejected = {r["account"] for r in rejected if r["account"]}
    excused = with_rejected | {u["account"] for u in unmatched}
    accounts_with_lots = {lot.account for lot in lots}
    status = {}
    for account in sorted(accounts_with_lots | set(per_account) | excused):
        seen = per_account.get(account, Counter())
        differences = seen["differing"] + seen["only_in_journal"] + seen["only_in_ninjatrader"]
        if not any(key[0] == account for key in theirs):
            status[account] = "held" if account in with_rejected else "not_compared"
        elif differences == 0:
            status[account] = "reconciled"
        else:
            status[account] = "held" if account in excused else "unexplained"
    totals = Counter()
    for seen in per_account.values():
        totals.update(seen)
    return {"status": status, "totals": dict(totals), "per_account": {a: dict(c) for a, c in per_account.items()}}


# --------------------------------------------------------------------------- decisions, rules, accounts


def annotate(positions: list[Position], settings: Settings) -> None:
    """What came before each position in its account, its number in the day, and the plan rules it broke."""
    plan = settings.playbook
    cool_off = int(plan.get("cool_off_seconds_after_loss", DEFAULT_COOL_OFF))
    by_account = defaultdict(list)
    for p in positions:
        by_account[p.account].append(p)
    for account_positions in by_account.values():
        account_positions.sort(key=lambda p: (p.opened, len(p.first_execution_id), p.first_execution_id))
        previous, per_day = None, Counter()
        for p in account_positions:
            per_day[p.opened_trade_date] += 1
            p.ordinal_in_day = per_day[p.opened_trade_date]
            gap = None
            if previous is None or previous.status != "closed" or previous.trade_date != p.opened_trade_date:
                p.after = "first of the day"
            elif previous.net >= 0:
                p.after = "after a win"
            else:
                gap = (p.opened - previous.closed).total_seconds()
                p.after = "after a loss, re-entered fast" if gap < cool_off else "after a loss, waited"
            p.broken_rules = []
            if "max_contracts" in plan and p.peak > int(plan["max_contracts"]):
                p.broken_rules.append("size_within_plan")
            if "entry_window" in plan:
                window = plan["entry_window"]
                at = settings.in_zone(p.opened, window["time_zone"])
                if not minutes(window["start"]) <= at.hour * 60 + at.minute < minutes(window["end"]):
                    p.broken_rules.append("entry_in_window")
            if "cool_off_seconds_after_loss" in plan and p.after == "after a loss, re-entered fast":
                p.broken_rules.append("cool_off_after_loss")
            if "max_positions_per_day" in plan and p.ordinal_in_day > int(plan["max_positions_per_day"]):
                p.broken_rules.append("max_positions_per_day")
            if p.status == "closed" and p.exit_kind == "past_stop":
                p.broken_rules.append("loss_within_stop")
            previous = p


def decide(positions: list[Position], settings: Settings) -> list[dict]:
    """Group positions into decisions.

    Sort the positions of one instrument and direction by the time they opened.
    A gap longer than the copy window starts a new group. Inside a group an
    account's first position goes with the other accounts' first positions, its
    second with their second, so one account is never counted twice in one
    decision.
    """
    window = settings.copy_window_seconds
    groups = defaultdict(list)
    for p in positions:
        groups[(p.instrument, p.side)].append(p)
    decisions = []
    for members in groups.values():
        members.sort(key=lambda p: (p.opened, p.account, len(p.first_execution_id), p.first_execution_id))
        island, last = [], None
        islands = []
        for p in members:
            if last is not None and (p.opened - last).total_seconds() > window:
                islands.append(island)
                island = []
            island.append(p)
            last = p.opened
        if island:
            islands.append(island)
        for island in islands:
            turn = Counter()
            by_turn = defaultdict(list)
            for p in island:
                turn[p.account] += 1
                by_turn[turn[p.account]].append(p)
            for group in by_turn.values():
                decisions.append(_decision(group, settings))
    decisions.sort(key=lambda d: (d["opened"], d["key"]))
    per_day = Counter()
    for d in decisions:
        per_day[d["trade_date"]] += 1
        d["number_in_day"] = per_day[d["trade_date"]]
    return decisions


def _decision(group: list[Position], settings: Settings) -> dict:
    leader = min(group, key=lambda p: (p.opened, len(p.first_execution_id), p.first_execution_id, p.account))
    key = f"{leader.account}:{leader.first_execution_id}"
    for p in group:
        p.decision = key
    closed = all(p.status == "closed" for p in group)
    tick = settings.instruments[leader.root].tick_size
    contracts = sum(p.contracts for p in group)
    return {
        "key": key,
        "instrument": leader.instrument,
        "root": leader.root,
        "side": leader.side,
        "status": "closed" if closed else "open",
        "opened": leader.opened,
        "opened_local": leader.opened_local,
        "closed": max(p.closed for p in group) if closed else None,
        "trade_date": leader.trade_date,
        "session": leader.session,
        "half_hour": leader.half_hour,
        "accounts": len(group),
        "contracts": contracts,
        "gross": sum(p.gross for p in group),
        "commission": sum(p.commission for p in group),
        "net": sum(p.net for p in group),
        "ticks": (sum(p.ticks * p.contracts for p in group) / contracts) if closed else None,
        "exit_kind": leader.exit_kind,
        "after": leader.after,
        "seconds_held": leader.seconds_held,
        "entry_spread_ticks": (max(p.avg_entry for p in group) - min(p.avg_entry for p in group)) / tick,
        "leader_net": leader.net,
        "leader_ticks": leader.ticks,
        "number_in_day": 0,  # set once every decision is in time order
        "broken_rules": sorted({r for p in group for r in p.broken_rules}),
    }


def account_table(positions: list[Position], settings: Settings) -> list[dict]:
    """Each account's closed-trade balance through time: net, peak, deepest fall from a peak, and its own rules."""
    rows = []
    by_account = defaultdict(list)
    for p in positions:
        if p.status == "closed":
            by_account[p.account].append(p)
    for account, closed in sorted(by_account.items()):
        rules = settings.account_rules(account)
        balance = start = Decimal(str(rules.get("starting_balance", 0)))
        peak, deepest, by_day = balance, ZERO, defaultdict(lambda: ZERO)
        for p in sorted(closed, key=lambda p: (p.closed, len(p.first_execution_id), p.first_execution_id)):
            balance += p.net
            by_day[p.trade_date] += p.net
            peak = max(peak, balance)
            deepest = max(deepest, peak - balance)
        worst_day = min(by_day.values())
        row = {
            "account": account, "alias": alias(account), "positions": len(closed), "days": len(by_day),
            "net": balance - start, "commission": sum(p.commission for p in closed), "peak": peak - start,
            "deepest_fall": deepest, "worst_day": worst_day, "breaches": [],
        }
        if "trailing_drawdown" in rules and deepest >= Decimal(str(rules["trailing_drawdown"])):
            row["breaches"].append("trailing_drawdown")
        if "daily_loss_limit" in rules and -worst_day >= Decimal(str(rules["daily_loss_limit"])):
            row["breaches"].append("daily_loss_limit")
        rows.append(row)
    return rows


# --------------------------------------------------------------------------- statistics


def performance(items: list, net=lambda x: x["net"]) -> dict:
    """The headline numbers for a list of results already in time order."""
    nets = [net(x) for x in items]
    wins, losses = [n for n in nets if n > 0], [n for n in nets if n < 0]
    run = longest = 0
    for n in nets:
        run = run + 1 if n < 0 else 0
        longest = max(longest, run)
    out = {
        "count": len(nets), "wins": len(wins), "losses": len(losses), "flat": len(nets) - len(wins) - len(losses),
        "net": sum(nets, ZERO), "largest_win": max(wins, default=ZERO), "largest_loss": min(losses, default=ZERO),
        "longest_losing_run": longest,
        "win_rate": None, "average_win": None, "average_loss": None, "payoff": None, "expectancy": None,
        "profit_factor": None, "breakeven_win_rate": None, "win_rate_low": None, "win_rate_high": None,
    }
    if nets:
        out["win_rate"] = Decimal(len(wins)) / len(nets)
        out["expectancy"] = out["net"] / len(nets)
        out["win_rate_low"], out["win_rate_high"] = wilson(len(wins), len(nets))
    if wins:
        out["average_win"] = sum(wins) / len(wins)
    if losses:
        out["average_loss"] = -sum(losses) / len(losses)
    if wins and losses:
        out["payoff"] = out["average_win"] / out["average_loss"]
        out["profit_factor"] = sum(wins) / -sum(losses)
        out["breakeven_win_rate"] = out["average_loss"] / (out["average_win"] + out["average_loss"])
    return out


def wilson(wins: int, n: int) -> tuple[float, float]:
    """The 95% Wilson interval for a win rate: the range the true rate plausibly lies in, given this few results."""
    z = 1.959963984540054
    p = wins / n
    centre = (p + z * z / (2 * n)) / (1 + z * z / n)
    half = z * ((p * (1 - p) / n + z * z / (4 * n * n)) ** 0.5) / (1 + z * z / n)
    return centre - half, centre + half


def _table(items: list[dict], by) -> list[dict]:
    groups = defaultdict(list)
    for x in items:
        groups[by(x)].append(x)
    return [{"group": k, **performance(v)} for k, v in sorted(groups.items(), key=lambda kv: str(kv[0]))]


def form(closed: list[dict], window: int) -> dict | None:
    """The last `window` decisions, and the best and the worst full window there has been. Ties go to the earlier window."""
    if not closed:
        return None
    nets = [d["net"] for d in closed]
    last = nets[-window:]
    out = {"window": window, "last_decisions": len(last), "last_wins": sum(1 for n in last if n > 0), "last_net": sum(last, ZERO),
           "best_net": None, "best_ended_at": None, "worst_net": None, "worst_ended_at": None}
    windows = [(sum(nets[end - window:end], ZERO), end) for end in range(window, len(nets) + 1)]  # (net, number of the decision it ends at)
    if windows:
        out["best_net"], out["best_ended_at"] = max(windows, key=lambda w: (w[0], -w[1]))
        out["worst_net"], out["worst_ended_at"] = min(windows, key=lambda w: (w[0], w[1]))
    return out


def drawdowns(closed: list[dict]) -> dict:
    """Every stretch the running result spent below a high: how many, the deepest, the longest, and where it stands now."""
    total = high = ZERO
    stretches, current = [], None
    for number, d in enumerate(closed, 1):
        total += d["net"]
        high = max(high, total)
        fall = high - total
        if fall > 0:
            if current is None:
                current = {"first_below": number, "lowest_at": number, "last_below": number, "decisions_below": 0, "depth": fall, "recovered": False}
                stretches.append(current)
            current["decisions_below"] += 1
            current["last_below"] = number
            if fall > current["depth"]:
                current["depth"], current["lowest_at"] = fall, number
        elif current is not None:
            current["recovered"] = True
            current = None
    return {
        "count": len(stretches),
        "deepest": min(stretches, key=lambda x: (-x["depth"], x["first_below"])) if stretches else None,
        "longest": min(stretches, key=lambda x: (-x["decisions_below"], x["first_below"])) if stretches else None,
        "now_below": high - total,
    }


def percentile(ordered: list, p: float) -> float:
    """An exact percentile that interpolates between the two values around it, as Spark SQL's PERCENTILE does."""
    position = (len(ordered) - 1) * p
    low = int(position)
    if low + 1 >= len(ordered):
        return float(ordered[low])
    return float(ordered[low]) + (float(ordered[low + 1]) - float(ordered[low])) * (position - low)


def hold_times(closed: list[dict]) -> dict:
    """How long winners and losers were held: quartiles of the seconds from entry to exit."""
    groups = defaultdict(list)
    for d in closed:
        if d["seconds_held"] is not None:
            groups["won" if d["net"] > 0 else "lost" if d["net"] < 0 else "flat"].append(d["seconds_held"])
    out = {}
    for outcome, seconds in groups.items():
        seconds.sort()
        out[outcome] = {"decisions": len(seconds), "quarter_under": percentile(seconds, 0.25), "half_under": percentile(seconds, 0.5),
                        "three_quarters_under": percentile(seconds, 0.75), "longest": seconds[-1]}
    return out


def plan_breakeven(positions: list[Position], settings: Settings) -> dict | None:
    """The win rate the plan's own target and stop need, before and after commission."""
    plan = settings.playbook
    if "target_ticks" not in plan or "stop_ticks" not in plan:
        return None
    target, stop = Decimal(str(plan["target_ticks"])), Decimal(str(plan["stop_ticks"]))
    out = {"target_ticks": target, "stop_ticks": stop, "before_costs": stop / (stop + target), "after_costs": None, "root": None}
    busiest = busiest_contract(positions, settings)
    if busiest:
        root, round_trip = busiest
        tick_value = settings.instruments[root].tick_value
        out.update(root=root, commission_per_contract=round_trip, after_costs=(stop * tick_value + round_trip) / ((stop + target) * tick_value))
    return out


def busiest_contract(positions: list[Position], settings: Settings) -> tuple[str, Decimal] | None:
    """The contract traded most, and what one contract of it costs in commission for a round trip."""
    contracts = Counter()
    commission = defaultdict(lambda: ZERO)
    for p in positions:
        if p.status == "closed":
            contracts[p.root] += p.contracts
            commission[p.root] += p.commission
    if not contracts:
        return None
    root = sorted(contracts.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]
    return root, commission[root] / contracts[root]


# --------------------------------------------------------------------------- everything, as one dict of facts


def facts(folder, settings: Settings, market=None) -> dict:
    """Run the whole journal on a folder of exports, and a folder of tick files if there is one, and return what a report needs."""
    from . import reference_market as rm  # imported here because it imports this module

    raw = read_folder(folder, settings)
    loaded = fills_from_rows(raw["executions"], settings)
    nt = ninjatrader_trades(raw["trades"], settings)
    kept = keep_positions(loaded["fills"], settings)
    check = compare(kept["lots"], nt, loaded["rejected"], kept["unmatched"])
    out = build_facts(raw["files"], raw["skipped"], loaded, nt, kept, check, settings)

    ticks = rm.read_bars(market, settings) if market else {"bars": {}, "tick_files": 0, "tick_files_skipped": 0, "tick_lines": 0, "ticks_rejected": 0, "bar_seconds": 0, "market_trade_dates": 0}
    bars, decisions, positions = ticks["bars"], out["_decisions"], out["_positions"]
    leaders = {f"{p.account}:{p.first_execution_id}": p for p in positions if p.decision == f"{p.account}:{p.first_execution_id}"}
    checked = rm.check_fills(loaded["fills"], bars, settings)
    went = rm.excursions(positions, bars, settings)
    replayed = rm.replay(decisions, leaders, bars, settings)
    around = rm.context(decisions, leaders, bars, settings)
    for d in decisions:
        d.update(around[d["key"]])
    closed = [d for d in decisions if d["status"] == "closed"]
    busiest = busiest_contract(positions, settings)
    evaluated = rm.evaluation(positions, went, settings)
    for row in out["account_table"]:
        row["evaluation"] = evaluated.get(row["account"])
    out.update({k: ticks[k] for k in ("tick_files", "tick_files_skipped", "tick_lines", "ticks_rejected", "bar_seconds", "market_trade_dates")})
    out.update({k: checked[k] for k in ("fills_inside", "fills_outside", "fills_no_market")})
    out.update({
        "heat": rm.heat(positions, went, leaders, decisions, settings),
        "replay": replayed["replay"],
        "replayed": replayed["replayed"],
        "as_traded_ticks": replayed["as_traded_ticks"],
        "commission_ticks": busiest[1] / settings.instruments[busiest[0]].tick_value if busiest else None,
        "plan_cell": [settings.playbook.get("target_ticks"), settings.playbook.get("stop_ticks")],
        "alignment": _table(closed, lambda d: d["alignment"]),
        "volatility_bands": _table(closed, lambda d: d["volatility_band"]),
        "conditions": _table(closed, lambda d: d["conditions"]),
        "condition_breaches": dict(sorted(Counter(b for d in closed for b in d["condition_breaches"]).items())),
        "number_in_day": rm.number_in_day(decisions),
        "day_rules": [{**r, "value": None if r["value"] is None else Decimal(str(r["value"]))} for r in rm.day_rules(decisions, settings)],
        "monte_carlo": rm.monte_carlo(decisions, settings),
        "_excursions": went,
        "_fill_verdicts": checked["verdicts"],
    })
    return out


def build_facts(files, skipped, loaded, nt, kept, check, settings: Settings) -> dict:
    fills, lots, positions = loaded["fills"], kept["lots"], kept["positions"]
    left_out = {a for a, s in check["status"].items() if s in ("held", "unexplained")}
    counted = [p for p in positions if p.account not in left_out]
    annotate(counted, settings)
    decisions = decide(counted, settings)
    closed_positions = sorted((p for p in counted if p.status == "closed"), key=lambda p: (p.opened, p.account, p.first_execution_id))
    closed_decisions = [d for d in decisions if d["status"] == "closed"]
    broken = Counter(r for p in counted for r in p.broken_rules)
    accounts = account_table(counted, settings)
    return {
        "files": len(files),
        "files_skipped": len(skipped),
        "fill_rows": loaded["rows"],
        "fill_repeats": loaded["repeats"],
        "fill_conflicts": loaded["conflicts"],
        "fills": len(fills),
        "fills_rejected": len(loaded["rejected"]),
        "accounts": len({f.account for f in fills}),
        "instruments": sorted({f.instrument for f in fills}),
        "first_fill": min((f.local for f in fills), default=None),
        "last_fill": max((f.local for f in fills), default=None),
        "trade_dates": len({settings.trade_date(f.utc) for f in fills}),
        "lots": len(lots),
        "lots_net": sum((lot.net for lot in lots), ZERO),
        "unmatched_exits": len(kept["unmatched"]),
        "open_contracts": kept["open_contracts"],
        "nt_rows": nt["rows"],
        "nt_trades": nt["count"],
        "nt_rejected": nt["rejected"],
        "nt_excursion_rows": nt["excursion_rows"],
        "nt_excursion_same": nt["excursion_same"],
        "compare": {k: check["totals"].get(k, 0) for k in ("matching", "differing", "only_in_journal", "only_in_ninjatrader")},
        "account_status": dict(Counter(check["status"].values())),
        "accounts_left_out": sorted(alias(a) for a in left_out),
        "unexplained_accounts": sorted(alias(a) for a, s in check["status"].items() if s == "unexplained"),
        "positions": len(closed_positions),
        "positions_open": sum(1 for p in counted if p.status == "open"),
        "decisions": len(closed_decisions),
        "decisions_copied": sum(1 for d in closed_decisions if d["accounts"] > 1),
        "largest_copy": max((d["accounts"] for d in closed_decisions), default=0),
        "by_decision": performance(closed_decisions),
        "by_position": performance(closed_positions, net=lambda p: p.net),
        "gross": sum((p.gross for p in closed_positions), ZERO),
        "commission": sum((p.commission for p in closed_positions), ZERO),
        "contracts": sum(p.contracts for p in closed_positions),
        "plan": plan_breakeven(counted, settings),
        "plan_name": settings.playbook.get("name"),
        "exit_kinds": _table(closed_decisions, lambda d: d["exit_kind"]),
        "half_hours": _table(closed_decisions, lambda d: d["half_hour"]),
        "sides": _table(closed_decisions, lambda d: d["side"]),
        "sessions": _table(closed_decisions, lambda d: d["session"]),
        "after": _table(closed_decisions, lambda d: d["after"]),
        "dates": _table(closed_decisions, lambda d: d["trade_date"]),
        "copies": _table(closed_decisions, lambda d: d["accounts"]),
        "rules": dict(sorted(broken.items())),
        "rules_checked": rules_checked(settings),
        "account_table": accounts,
        "median_seconds_held": _median([d["seconds_held"] for d in closed_decisions]),
        "copy_spread_ticks": _mean([d["entry_spread_ticks"] for d in closed_decisions if d["accounts"] > 1]),
        "form": form(closed_decisions, int(settings.analysis["form"]["window"])),
        "drawdowns": drawdowns(closed_decisions),
        "hold_times": hold_times(closed_decisions),
        # kept for the tests and the chart, not printed
        "_decisions": decisions,
        "_positions": counted,
        "_lots": lots,
        "_status": check["status"],
    }


def rules_checked(settings: Settings) -> list[str]:
    plan = settings.playbook
    names = []
    if "max_contracts" in plan:
        names.append("size_within_plan")
    if "entry_window" in plan:
        names.append("entry_in_window")
    if "cool_off_seconds_after_loss" in plan:
        names.append("cool_off_after_loss")
    if "max_positions_per_day" in plan:
        names.append("max_positions_per_day")
    if "stop_ticks" in plan:
        names.append("loss_within_stop")
    return names


def _median(values: list) -> Decimal | None:
    values = sorted(v for v in values if v is not None)
    if not values:
        return None
    mid = len(values) // 2
    return Decimal(values[mid]) if len(values) % 2 else (Decimal(values[mid - 1]) + Decimal(values[mid])) / 2


def _mean(values: list) -> Decimal | None:
    values = [v for v in values if v is not None]
    return sum(values, ZERO) / len(values) if values else None


def decision_rows(facts_: dict) -> list[dict]:
    """Every closed decision in time order, for the running-total chart."""
    return [
        {"when": d["opened_local"].strftime("%Y-%m-%d %H:%M:%S"), "trade_date": str(d["trade_date"]), "net": d["net"], "accounts": d["accounts"]}
        for d in facts_["_decisions"] if d["status"] == "closed"
    ]
