"""Where things live."""
from __future__ import annotations

from dataclasses import dataclass

SCHEMAS = {
    "bronze": "Every export row as NinjaTrader wrote it, append-only, with the file it came from.",
    "silver": "Fills and NinjaTrader's own trades: typed, checked, the newest version of each, nothing removed.",
    "gold": "Lots, positions, decisions and account balances rebuilt from the fills, and what the market did around them.",
    "marts": "SQL views for analysis: the facts, and every breakdown of the results.",
    "ops": "What the journal knows about its own runs: the files loaded and how it compares with NinjaTrader.",
}


@dataclass(frozen=True)
class Env:
    """One run's surroundings.

    In Databricks `catalog` is a Unity Catalog catalog and the files sit on a
    volume. In the local tests `catalog` is None, so `bronze.x` is a local
    Spark table and the files sit in a temporary folder.
    """

    landing_root: str
    catalog: str | None = None
    schema_prefix: str = ""  # lets several local runs share one Spark session without sharing tables

    def table(self, name: str) -> str:
        name = f"{self.schema_prefix}{name}"
        return f"{self.catalog}.{name}" if self.catalog else name

    @property
    def exports(self) -> str:
        """Where NinjaTrader exports are dropped."""
        return f"{self.landing_root}/exports"

    @property
    def market(self) -> str:
        """Where NinjaTrader historical tick exports are dropped."""
        return f"{self.landing_root}/market"

    @property
    def private_config(self) -> str:
        """Optional playbook.yml, accounts.yml and so on that replace the ones in the repository."""
        return f"{self.landing_root}/config"

    @property
    def reports(self) -> str:
        return f"{self.landing_root}/reports"


def databricks_env(catalog: str, data: str) -> Env:
    """Invented exports and real ones must never share a catalog, so the two settings are checked against each other."""
    if (data == "sample") != ("sample" in catalog):
        raise ValueError(
            f"catalog '{catalog}' and data '{data}' do not go together. Use data 'sample' only with a catalog "
            "that has 'sample' in its name (journal_sample), and data 'real' with any other catalog (journal)."
        )
    return Env(landing_root=f"/Volumes/{catalog}/landing/files", catalog=catalog)
