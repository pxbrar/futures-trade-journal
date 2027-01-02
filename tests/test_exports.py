"""Reading NinjaTrader's files: no Spark needed."""
import datetime as dt
from decimal import Decimal

import pytest

from journal import exports, sample, settings

# The header lines of real NinjaTrader 8 grid exports, copied exactly, trailing comma included.
REAL_EXECUTIONS_HEADER = "Instrument,Action,Quantity,Price,Time,ID,E/X,Position,Order ID,Name,Commission,Rate,Account,Connection,"
REAL_TRADES_HEADER = (
    "Trade number,Instrument,Account,Strategy,Market pos.,Qty,Entry price,Exit price,Entry time,Exit time,Entry name,Exit name,"
    "Profit,Cum. net profit,Commission,Clearing Fee,Exchange Fee,IP Fee,NFA Fee,MAE,MFE,ETD,Bars,"
)


def test_the_sample_uses_the_real_layouts_column_for_column():
    assert sample.EXECUTION_HEADER == REAL_EXECUTIONS_HEADER
    assert sample.TRADE_HEADER == REAL_TRADES_HEADER


def test_a_file_is_recognised_by_its_header_not_its_name():
    assert exports.detect_kind(REAL_EXECUTIONS_HEADER.split(",")) == "executions"
    assert exports.detect_kind(REAL_TRADES_HEADER.split(",")) == "trades"
    assert exports.detect_kind("Symbol,Note,".split(",")) is None
    # A Trades header also contains Instrument, Account and Commission. It must not be mistaken for Executions.
    assert exports.detect_kind(REAL_TRADES_HEADER.replace("Trade number,", "").split(",")) is None


def test_reading_a_file_in_the_real_shape(tmp_path):
    path = tmp_path / "any name at all.csv"
    path.write_text(REAL_EXECUTIONS_HEADER + "\r\nNQ MAR27,Buy,1,20000.50,2026-12-21 8:05:09 PM,700000000010,Entry,-,,,$1.55,1,SIM-0101,Sim,\r\n\r\n", encoding="utf-8")
    kind, header, rows = exports.read_export(path)
    assert kind == "executions"
    assert "" not in header and len(header) == 14  # the trailing comma is not a column
    assert rows == [{
        "Instrument": "NQ MAR27", "Action": "Buy", "Quantity": "1", "Price": "20000.50", "Time": "2026-12-21 8:05:09 PM", "ID": "700000000010",
        "E/X": "Entry", "Position": "-", "Order ID": "", "Name": "", "Commission": "$1.55", "Rate": "1", "Account": "SIM-0101", "Connection": "Sim",
    }]


@pytest.mark.parametrize("text, expected", [
    ("$2.40", "2.40"), ("-$98.60", "-98.60"), ("($98.60)", "-98.60"), ("$1,234.50", "1234.50"), ("$0.00", "0.00"), ("", None), ("n/a", None), ("$", None),
])
def test_money(text, expected):
    assert exports.money(text) == (None if expected is None else Decimal(expected))


@pytest.mark.parametrize("text, expected", [("20188.50", "20188.50"), ("20,188.50", "20188.50"), ("1", "1"), ("1e3", None), ("NaN", None), ("", None), ("12.", None)])
def test_number_accepts_only_plain_digits(text, expected):
    assert exports.number(text) == (None if expected is None else Decimal(expected))


@pytest.mark.parametrize("name, text, expected", [
    ("iso_12h", "2026-12-21 8:05:09 PM", dt.datetime(2026, 12, 21, 20, 5, 9)),
    ("iso_12h", "2026-12-21 12:05:00 AM", dt.datetime(2026, 12, 21, 0, 5, 0)),
    ("us_12h", "12/21/2026 8:05:09 PM", dt.datetime(2026, 12, 21, 20, 5, 9)),
    ("iso_24h", "2026-12-21 20:05:09", dt.datetime(2026, 12, 21, 20, 5, 9)),
    ("dmy_24h", "21/12/2026 20:05:09", dt.datetime(2026, 12, 21, 20, 5, 9)),
    ("iso_12h", "21/12/2026 20:05:09", None),
])
def test_every_named_time_format(name, text, expected):
    assert exports.timestamp(text, settings.TIME_FORMATS[name]["python"]) == expected


@pytest.mark.parametrize("text, expected", [
    ("NQ MAR27", ("NQ", "2027-03")), ("nq mar27", ("NQ", "2027-03")), ("MNQ 03-27", ("MNQ", "2027-03")), ("ES DEC26", ("ES", "2026-12")),
    ("NQ XXX27", None), ("NQ 13-27", None), ("NQ", None), ("", None),
])
def test_contract_names_in_both_forms(text, expected):
    assert exports.instrument(text) == expected


def test_settings_load_and_a_private_file_replaces_its_namesake(tmp_path):
    base = settings.load()
    assert base.playbook["name"] == "sample plan" and base.instruments["NQ"].tick_value == Decimal("5")
    (tmp_path / "playbook.yml").write_text("name: mine\ntarget_ticks: 20\nstop_ticks: 70\n", encoding="utf-8")
    mine = settings.load(private=tmp_path)
    assert mine.playbook == {"name": "mine", "target_ticks": 20, "stop_ticks": 70}
    assert mine.accounts == base.accounts  # files not in the private folder still come from config/
    assert mine.sources["playbook.yml"] == str(tmp_path) and mine.sources["accounts.yml"] != str(tmp_path)


def test_settings_that_cannot_be_used_are_refused(tmp_path):
    (tmp_path / "playbook.yml").write_text("name: mine\ntarget: 20\n", encoding="utf-8")
    with pytest.raises(ValueError, match="does not know"):
        settings.load(private=tmp_path)


def test_trade_date_session_and_half_hour():
    s = settings.load()
    utc = lambda *a: s.to_utc(dt.datetime(*a))  # noqa: E731  Toronto wall time to UTC
    assert s.trade_date(utc(2026, 12, 16, 9, 34, 0)) == dt.date(2026, 12, 16)
    assert s.trade_date(utc(2026, 12, 16, 17, 59, 59)) == dt.date(2026, 12, 16)  # 16:59 in Chicago
    assert s.trade_date(utc(2026, 12, 16, 18, 0, 0)) == dt.date(2026, 12, 17)  # the roll: 17:00 in Chicago
    assert s.trade_date(utc(2026, 12, 20, 18, 30, 0)) == dt.date(2026, 12, 21)  # Sunday evening is Monday's trade date
    assert s.trade_date(utc(2026, 12, 18, 18, 30, 0)) == dt.date(2026, 12, 21)  # and never a Saturday
    assert s.session(utc(2026, 12, 16, 9, 30, 0)) == "regular" and s.session(utc(2026, 12, 16, 9, 29, 59)) == "overnight"
    assert s.session(utc(2026, 12, 16, 16, 0, 0)) == "overnight"
    assert s.half_hour(utc(2026, 12, 16, 9, 34, 2)) == "09:30" and s.half_hour(utc(2026, 12, 16, 10, 29, 59)) == "10:00"
    assert settings.alias("SIM-0101") == "…0101"



def test_a_tick_file_is_known_by_its_name():
    assert exports.market_file("NQ 03-27.Last.txt") == ("last", "NQ", "2027-03")
    assert exports.market_file("NQ 03-27.Last 2026-12-18.txt") == ("last", "NQ", "2027-03")  # a second export of the same contract
    assert exports.market_file("MNQ MAR27.Bid.txt") == ("bid", "MNQ", "2027-03")
    assert exports.market_file("NQ_03-27_Last.txt") == ("last", "NQ", "2027-03")  # the space and the dot turned into underscores on the way
    assert exports.market_file("notes.txt") is None and exports.market_file("NQ 03-27.Volume.txt") is None and exports.market_file("NQ0327Last.txt") is None
