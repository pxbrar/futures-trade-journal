"""The SQL layer: views over the gold tables, defined in sql/*.sql.

The heavy lifting (keeping the book, joining to the market) is PySpark. What
people then ask of the result is group-bys, and those are SQL: anyone can read
them, change them, or point a dashboard at them. The report's breakdown tables
are read from these views, so the tests that compare the report with the
plain-Python calculation test this SQL too.

Each file holds statements that end with a semicolon at the end of a line.
${bronze}, ${silver}, ${gold}, ${ops} and ${marts} stand for the schema names of
the run. ${window} and ${window_before} are the rolling window from
config/analysis.yml and one less than it.
"""
from __future__ import annotations

import pathlib
import re

from .config import Env
from .settings import ANALYSIS_DEFAULTS, Settings

SQL = pathlib.Path(__file__).resolve().parents[2] / "sql"
SCHEMAS = ("bronze", "silver", "gold", "ops", "marts")
INSTRUMENTS = "ops.instruments"


def statements(env: Env, folder: pathlib.Path | None = None, settings: Settings | None = None) -> list[tuple[str, str]]:
    """(file name, statement) for every statement, in file-name order, with the schema names and the window filled in."""
    window = int((settings.analysis if settings else ANALYSIS_DEFAULTS)["form"]["window"])
    values = {**{name: env.table(name) for name in SCHEMAS}, "window": str(window), "window_before": str(window - 1)}
    out = []
    for path in sorted((folder or SQL).glob("*.sql")):
        text = "\n".join(line for line in path.read_text(encoding="utf-8").splitlines() if not line.strip().startswith("--"))
        for name, value in values.items():
            text = text.replace("${" + name + "}", value)
        leftover = re.findall(r"\$\{\w+\}", text)
        if leftover:
            raise ValueError(f"{path.name} uses names the runner does not know: {sorted(set(leftover))}")
        out += [(path.name, statement.strip()) for statement in re.split(r";\s*(?:\n|$)", text) if statement.strip()]
    return out


def write_instruments(spark, env: Env, settings: Settings) -> None:
    """The contract terms as a table, so SQL can join to them."""
    rows = [(i.root, i.name, i.tick_size, i.point_value) for i in settings.instruments.values()]
    spark.createDataFrame(rows, "root STRING, name STRING, tick_size DECIMAL(18,6), point_value DECIMAL(18,6)").write.mode("overwrite").option(
        "overwriteSchema", "true").saveAsTable(env.table(INSTRUMENTS))


def build(spark, env: Env, settings: Settings) -> list[str]:
    """Create or replace every view. Returns the names of the files run."""
    write_instruments(spark, env, settings)
    done = []
    for name, statement in statements(env, settings=settings):
        spark.sql(statement)
        if name not in done:
            done.append(name)
    return done
