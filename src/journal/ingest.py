"""Exports in the landing folder to one bronze table.

A file is recognised by its header line, so Executions and Trades exports can
share a folder under any names. A file is loaded once: the ledger remembers the
hash of its contents, so the same export saved twice, or under a new name, adds
nothing. Every value stays text. Nothing is typed, judged or dropped here.
"""
from __future__ import annotations

import datetime as dt
import re
import uuid

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from . import exports
from .config import SCHEMAS, Env

LEDGER = "ops.files"
LEDGER_SCHEMA = "file_name STRING, file_hash STRING, kind STRING, header ARRAY<STRING>, rows BIGINT, load_id STRING, loaded_at TIMESTAMP"
BRONZE = "bronze.export_rows"
BRONZE_SCHEMA = "kind STRING, record MAP<STRING, STRING>, _source_file STRING, _file_hash STRING, _load_id STRING, _ingested_at TIMESTAMP"
NOT_AN_EXPORT = "not_an_export"


def setup(spark, env: Env) -> None:
    for schema, comment in SCHEMAS.items():
        name = env.table(schema)
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {name} COMMENT '{comment.replace(chr(39), chr(39) * 2)}'")
    if not spark.catalog.tableExists(env.table(LEDGER)):
        spark.createDataFrame([], LEDGER_SCHEMA).write.saveAsTable(env.table(LEDGER))
    if not spark.catalog.tableExists(env.table(BRONZE)):
        spark.createDataFrame([], BRONZE_SCHEMA).write.saveAsTable(env.table(BRONZE))


def new_files(spark, env: Env) -> list[dict]:
    """Files in the landing folder whose contents the ledger has not seen."""
    seen = {r["file_hash"] for r in spark.table(env.table(LEDGER)).select("file_hash").collect()}
    found = []
    for path in exports.list_exports(env.exports):
        digest = exports.file_hash(path)
        if digest not in seen:
            seen.add(digest)
            found.append({"path": str(path), "name": path.name, "hash": digest})
    return found


def _read(spark, path: str) -> DataFrame:
    """One export as rows of a field-name-to-text map."""
    df = spark.read.options(header="true", inferSchema="false").csv(path)
    names = [c.lstrip("\ufeff").strip() for c in df.columns]
    df = df.toDF(*[f"c{i}" for i in range(len(names))])
    # NinjaTrader ends every line with a comma, which Spark reads as one more, unnamed column.
    kept = [(i, name) for i, name in enumerate(names) if name and not re.fullmatch(r"_c\d+", name)]
    pairs = []
    for i, name in kept:
        pairs += [F.lit(name), F.trim(F.col(f"c{i}"))]
    any_value = F.coalesce(*[F.nullif(F.trim(F.col(f"c{i}")), F.lit("")) for i, _name in kept])
    return df.where(any_value.isNotNull()).select(F.create_map(*pairs).alias("record"))


def ingest(spark, env: Env, load_id: str | None = None, now: dt.datetime | None = None) -> dict:
    """Load every new file. Returns what happened."""
    load_id = load_id or uuid.uuid4().hex
    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    ledger, loaded, skipped, frames = [], [], [], []
    for f in new_files(spark, env):
        kind, header, rows = exports.read_export(f["path"])
        if kind is None:
            skipped.append(f["name"])
            ledger.append((f["name"], f["hash"], NOT_AN_EXPORT, header, 0, load_id, now))
            continue
        frames.append(
            _read(spark, f["path"]).select(
                F.lit(kind).alias("kind"), "record", F.lit(f["name"]).alias("_source_file"), F.lit(f["hash"]).alias("_file_hash"),
                F.lit(load_id).alias("_load_id"), F.lit(now).cast("timestamp").alias("_ingested_at"),
            )
        )
        loaded.append({"name": f["name"], "kind": kind, "rows": len(rows)})
        ledger.append((f["name"], f["hash"], kind, header, len(rows), load_id, now))
    if frames:
        batch = frames[0]
        for frame in frames[1:]:
            batch = batch.unionByName(frame)
        batch.write.mode("append").saveAsTable(env.table(BRONZE))
    if ledger:
        spark.createDataFrame(ledger, LEDGER_SCHEMA).write.mode("append").saveAsTable(env.table(LEDGER))
    return {"load_id": load_id, "loaded": loaded, "skipped": skipped}
