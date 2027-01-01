"""The set-based book against the queue, on random fills.

gold.book keeps a position with window functions and no loop. reference.py
keeps it with a queue. Random sequences, with exits that find nothing to
close and fills that share a second, must come out the same both ways.
"""
import datetime as dt
import random
from decimal import Decimal as D

import pytest
from pyspark.sql import functions as F

from journal import gold, reference, settings

S = settings.load()
T0 = dt.datetime(2026, 12, 16, 9, 35, 0)


def random_fills(seed: int) -> list[reference.Fill]:
    rng = random.Random(seed)
    fills, n = [], 0
    for account, enter, leave in (("SIM-A", "Buy", "Sell"), ("SIM-B", "Sell", "Buy"), ("SIM-C", "Buy", "Sell")):
        seconds = 0
        for _ in range(rng.randrange(20, 60)):
            n += 1
            seconds += rng.choice([0, 0, 1, 2, 30])  # several fills can share a second
            entry = rng.random() < 0.5
            local = T0 + dt.timedelta(seconds=seconds)
            fills.append(reference.Fill(
                account=account, execution_id=str(5000 + n * rng.choice([1, 3])), instrument="NQ MAR27", root="NQ", action=enter if entry else leave,
                effect="Entry" if entry else "Exit", qty=rng.randrange(1, 5), price=D(20000) + D("0.25") * rng.randrange(-80, 80), local=local,
                utc=S.to_utc(local), commission=D("1.55") * rng.randrange(1, 5),
            ))
    ids = set()
    unique = []
    for f in fills:  # execution IDs are unique inside an account
        if (f.account, f.execution_id) not in ids:
            ids.add((f.account, f.execution_id))
            unique.append(f)
    return unique


def frame(spark, fills):
    rows = [(f.account, f.instrument, f.root, "2027-03", f.execution_id, f.action, f.effect, f.qty, f.price, f.local.isoformat(sep=" "), f.utc.isoformat(sep=" "),
             f.commission, D("0.25"), D("20"), S.trade_date(f.utc)) for f in fills]
    schema = ("account STRING, instrument STRING, root STRING, contract_month STRING, execution_id STRING, action STRING, effect STRING, qty INT, price DECIMAL(18,6), "
              "local STRING, utc STRING, commission DECIMAL(18,4), tick_size DECIMAL(18,6), point_value DECIMAL(18,6), trade_date DATE")
    return (spark.createDataFrame(rows, schema).withColumn("fill_time_local", F.to_timestamp("local")).withColumn("fill_time_utc", F.to_timestamp("utc")).drop("local", "utc"))


@pytest.mark.parametrize("seed", [1, 2, 3, 4, 5, 6])
def test_window_functions_and_the_queue_agree(spark, seed):
    fills = random_fills(seed)
    kept = reference.keep_positions(fills, S)
    book = gold.book(frame(spark, fills)).cache()

    lots = {(r["account"], r["entry_execution_id"], r["exit_execution_id"]): (r["qty"], r["gross"], r["commission"]) for r in gold.lots(book).collect()}
    expected = {(lot.account, lot.entry.execution_id, lot.exit.execution_id): (lot.qty, lot.gross, lot.commission) for lot in kept["lots"]}
    assert lots.keys() == expected.keys() and len(lots) > 10
    for key, (qty, gross, commission) in expected.items():
        assert lots[key][0] == qty and lots[key][1] == gross and abs(lots[key][2] - commission) < D("0.000001")

    unmatched = {(r["account"], r["execution_id"]): r["unmatched_qty"] for r in book.where("unmatched_qty > 0").collect()}
    assert unmatched == {(u["account"], u["execution_id"]): u["qty"] for u in kept["unmatched"]}
    assert unmatched, "the random fills should include exits with nothing to close"

    positions = {(r["account"], r["first_execution_id"]): (r["status"], r["contracts"], r["peak_contracts"], r["open_qty"], r["entry_fills"], r["exit_fills"])
                 for r in gold.positions(book, S).collect()}
    assert positions == {p.key: (p.status, p.contracts, p.peak, p.open_qty, len(p.entries), len(p.exits)) for p in kept["positions"]}
    book.unpersist()


def test_the_position_never_goes_below_zero_and_every_lot_closes_after_it_opens(spark):
    book = gold.book(frame(spark, random_fills(11)))
    assert book.where("open_after < 0 OR unmatched_qty < 0 OR closing_qty < 0").count() == 0
    assert gold.lots(book).where("exit_time_utc < entry_time_utc OR qty <= 0").count() == 0
