"""Reading NinjaTrader grid exports with nothing but the standard library.

NinjaTrader's Trade Performance window exports two grids. The Executions grid
has one row per fill. The Trades grid has one row per round trip, paired by
NinjaTrader itself. A file is recognised by its header line, never by its
name, so both kinds can be dropped into one folder under any name.
"""
from __future__ import annotations

import csv
import datetime as dt
import hashlib
import pathlib
import re
from decimal import Decimal, InvalidOperation

EXECUTION_FIELDS = ["Instrument", "Action", "Quantity", "Price", "Time", "ID", "E/X", "Commission", "Account"]
TRADE_FIELDS = [
    "Instrument", "Account", "Market pos.", "Qty", "Entry price", "Exit price", "Entry time", "Exit time",
    "Profit", "Commission",
]
MONTHS = {m: i + 1 for i, m in enumerate("JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split())}


def detect_kind(header: list[str]) -> str | None:
    """'executions', 'trades', or None when the header is neither."""
    names = {h.strip() for h in header}
    if set(TRADE_FIELDS) <= names and "Trade number" in names:
        return "trades"
    if set(EXECUTION_FIELDS) <= names:
        return "executions"
    return None


def read_export(path: str | pathlib.Path) -> tuple[str | None, list[str], list[dict[str, str]]]:
    """(kind, header, rows). Every value stays text, exactly as NinjaTrader wrote it."""
    with open(path, newline="", encoding="utf-8-sig") as f:
        reader = csv.reader(f)
        header = [h.strip() for h in next(reader, [])]
        rows = []
        for values in reader:
            if not any(v.strip() for v in values):
                continue
            rows.append({name: value.strip() for name, value in zip(header, values) if name})
    return detect_kind(header), [h for h in header if h], rows


def file_hash(path: str | pathlib.Path) -> str:
    """A hash of a file's contents, read a megabyte at a time: a day of ticks is tens of megabytes."""
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def list_exports(folder: str | pathlib.Path) -> list[pathlib.Path]:
    root = pathlib.Path(folder)
    if not root.is_dir():
        return []
    return sorted(p for p in root.iterdir() if p.is_file() and p.suffix.lower() == ".csv" and not p.name.startswith((".", "_")))


def number(text: str | None) -> Decimal | None:
    """'20,188.50' -> 20188.50. None when it is not a number."""
    cleaned = (text or "").replace(",", "").strip()
    if not re.fullmatch(r"-?\d+(\.\d+)?", cleaned):
        return None
    try:
        return Decimal(cleaned)
    except InvalidOperation:
        return None


def money(text: str | None) -> Decimal | None:
    """'$2.40', '-$98.60' and '($98.60)' -> 2.40, -98.60, -98.60."""
    if text is None or not text.strip():
        return None
    cleaned = text.strip().replace("$", "").replace(",", "")
    negative = cleaned.startswith("(") and cleaned.endswith(")")
    value = number(cleaned.strip("()"))
    return None if value is None else (-value if negative else value)


def timestamp(text: str | None, python_format: str) -> dt.datetime | None:
    try:
        return dt.datetime.strptime((text or "").strip(), python_format)
    except ValueError:
        return None


def instrument(text: str | None) -> tuple[str, str] | None:
    """'NQ MAR27' or 'NQ 03-27' -> ('NQ', '2027-03'). None when it is neither form."""
    text = (text or "").strip().upper()
    named = re.fullmatch(r"([A-Z0-9]+)\s+([A-Z]{3})(\d{2})", text)
    if named and named.group(2) in MONTHS:
        return named.group(1), f"20{named.group(3)}-{MONTHS[named.group(2)]:02d}"
    numbered = re.fullmatch(r"([A-Z0-9]+)\s+(\d{2})-(\d{2})", text)
    if numbered and 1 <= int(numbered.group(2)) <= 12:
        return numbered.group(1), f"20{numbered.group(3)}-{numbered.group(2)}"
    return None


# --------------------------------------------------------------------------- market data
#
# NinjaTrader's Historical Data window exports one text file per instrument, named for the instrument and
# the kind of price: "NQ 03-27.Last.txt". Every line is one print:
#
#     yyyyMMdd HHmmss fffffff;last price;bid price;ask price;volume
#
# with seven digits of a second, and times in UTC whatever the computer's time zone is. Both facts are from
# NinjaTrader's support forum, and both held on a real export: its first print was at 23:00:00, the Sunday open.

# An upload can turn the space and the dot into underscores, so 'NQ_03-27_Last.txt' is read as the same file.
MARKET_NAME = re.compile(r"^(?P<instrument>[A-Za-z0-9]+[ _](?:\d{2}-\d{2}|[A-Za-z]{3}\d{2}))[._](?P<kind>Last|Bid|Ask)(?P<rest>.*)\.txt$", re.IGNORECASE)
TICK_LINE = r"^(\d{8}) (\d{6}) (\d{7});(\d+(?:\.\d+)?);(\d+(?:\.\d+)?);(\d+(?:\.\d+)?);(\d+)$"
_TICK = re.compile(TICK_LINE)


def market_file(name: str) -> tuple[str, str, str] | None:
    """'NQ 03-27.Last.txt' -> ('last', 'NQ', '2027-03'). None when the name is not a NinjaTrader market data file."""
    match = MARKET_NAME.match(name)
    parsed = instrument(match.group("instrument").replace("_", " ")) if match else None
    return (match.group("kind").lower(), parsed[0], parsed[1]) if parsed else None


def list_market(folder: str | pathlib.Path) -> list[pathlib.Path]:
    root = pathlib.Path(folder)
    if not root.is_dir():
        return []
    return sorted(p for p in root.iterdir() if p.is_file() and p.suffix.lower() == ".txt" and not p.name.startswith((".", "_")))


def tick(line: str) -> tuple[dt.datetime, Decimal, int] | None:
    """One line of a tick export as (time to the microsecond, last price, volume). None when it is not a tick line."""
    match = _TICK.match(line.strip())
    if not match:
        return None
    try:
        when = dt.datetime.strptime(match.group(1) + match.group(2), "%Y%m%d%H%M%S").replace(microsecond=int(match.group(3)[:6]))
    except ValueError:
        return None
    return when, Decimal(match.group(4)), int(match.group(7))
