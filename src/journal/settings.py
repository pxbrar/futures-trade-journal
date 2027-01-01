"""Settings, contract terms, the plan and the account rules, read from YAML.

Plain Python with no Spark, so the local check script and the Spark job read
exactly the same values.

A run can be given a second folder of private files. Any file found there
replaces the file of the same name in config/, which is how a real plan and
real account rules stay out of the repository.
"""
from __future__ import annotations

import datetime as dt
import pathlib
from dataclasses import dataclass, field
from decimal import Decimal
from zoneinfo import ZoneInfo

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[2]
CONFIG = ROOT / "config"
FILES = ["settings.yml", "instruments.yml", "playbook.yml", "accounts.yml", "analysis.yml"]

# NinjaTrader writes times in the computer's regional format. Each supported
# format is named once and spelled twice: for Spark and for Python.
TIME_FORMATS = {
    "iso_12h": {"spark": "yyyy-MM-dd h:mm:ss a", "python": "%Y-%m-%d %I:%M:%S %p"},  # 2026-12-21 8:05:09 PM
    "us_12h": {"spark": "M/d/yyyy h:mm:ss a", "python": "%m/%d/%Y %I:%M:%S %p"},  # 12/21/2026 8:05:09 PM
    "iso_24h": {"spark": "yyyy-MM-dd HH:mm:ss", "python": "%Y-%m-%d %H:%M:%S"},  # 2026-12-21 20:05:09
    "dmy_24h": {"spark": "dd/MM/yyyy HH:mm:ss", "python": "%d/%m/%Y %H:%M:%S"},  # 21/12/2026 20:05:09
}

ACCOUNT_KEYS = ("starting_balance", "trailing_drawdown", "daily_loss_limit", "profit_target", "min_trading_days")
PLAN_KEYS = {
    "name", "target_ticks", "target_tolerance_ticks", "stop_ticks", "stop_slippage_ticks", "max_contracts", "entry_window",
    "cool_off_seconds_after_loss", "max_positions_per_day", "conditions",
}
CONDITION_KEYS = {"volatility_rank_below", "with_trend"}

# What the analysis does when analysis.yml leaves a line out.
ANALYSIS_DEFAULTS = {
    "market": {"time_zone": "UTC", "fill_check_seconds": 2, "fill_check_ticks": 1, "fills_inside_market_at_least": 0.95},
    "excursions": {"heat_bands": [4, 8, 16, 24, 40]},
    "replay": {"targets": [8, 12, 16, 20, 24, 32], "stops": [12, 16, 24, 32, 40, 56, 70], "horizon_minutes": 20, "target_fill": "through"},
    "context": {"ema_fast": 9, "ema_slow": 21, "volatility_minutes": 10, "volatility_rank_minutes": 120, "volatility_rank_min_history": 30,
                "volatility_bands": [40, 80]},
    "one_account": {"max_decisions_per_day": [2, 3, 5], "stop_after_consecutive_losses": [1, 2, 3], "stop_after_daily_loss": [200, 400, 600]},
    "monte_carlo": {"paths": 2000, "decisions": 100, "seed": 7},
    "form": {"window": 20},
}


@dataclass(frozen=True)
class Instrument:
    root: str
    name: str
    tick_size: Decimal
    point_value: Decimal

    @property
    def tick_value(self) -> Decimal:
        return self.tick_size * self.point_value


@dataclass(frozen=True)
class Settings:
    export_time_zone: str
    export_time_format: str
    exchange_time_zone: str
    trade_date_rolls_at: str
    regular_session: dict
    copy_window_seconds: int
    instruments: dict[str, Instrument]
    playbook: dict = field(default_factory=dict)
    accounts: dict[str, dict] = field(default_factory=dict)
    every_account: dict = field(default_factory=dict)  # rules for every account, unless the account has its own line
    analysis: dict = field(default_factory=dict)
    sources: dict[str, str] = field(default_factory=dict)  # file name -> folder it was read from

    def account_rules(self, account: str) -> dict:
        """An account's own rules laid over the rules given for every account."""
        own = {k: v for k, v in self.accounts.get(account, {}).items() if v is not None}
        return {**self.every_account, **own}

    @property
    def spark_time_format(self) -> str:
        return TIME_FORMATS[self.export_time_format]["spark"]

    @property
    def python_time_format(self) -> str:
        return TIME_FORMATS[self.export_time_format]["python"]

    @property
    def roll_minutes(self) -> int:
        return minutes(self.trade_date_rolls_at)

    # ----- time: the same three conversions the Spark job does with to_utc_timestamp / from_utc_timestamp

    def to_utc(self, local: dt.datetime) -> dt.datetime:
        return local.replace(tzinfo=ZoneInfo(self.export_time_zone)).astimezone(dt.timezone.utc).replace(tzinfo=None)

    def in_zone(self, utc: dt.datetime, zone: str) -> dt.datetime:
        return utc.replace(tzinfo=dt.timezone.utc).astimezone(ZoneInfo(zone)).replace(tzinfo=None)

    def trade_date(self, utc: dt.datetime) -> dt.date:
        """The exchange's trade date: the calendar date in exchange time, moved to the next
        day from the roll time on, and off a weekend onto Monday."""
        at = self.in_zone(utc, self.exchange_time_zone)
        day = at.date() + dt.timedelta(days=1 if at.hour * 60 + at.minute >= self.roll_minutes else 0)
        if day.weekday() >= 5:
            day += dt.timedelta(days=7 - day.weekday())
        return day

    def session(self, utc: dt.datetime) -> str:
        at = self.in_zone(utc, self.regular_session["time_zone"])
        now = at.hour * 60 + at.minute
        inside = minutes(self.regular_session["start"]) <= now < minutes(self.regular_session["end"])
        return "regular" if inside and at.weekday() < 5 else "overnight"

    def half_hour(self, utc: dt.datetime) -> str:
        """The half hour a time falls in, on the regular session's clock: 09:30, 10:00, ..."""
        at = self.in_zone(utc, self.regular_session["time_zone"])
        return f"{at.hour:02d}:{0 if at.minute < 30 else 30:02d}"


def minutes(clock: str) -> int:
    hours, mins = str(clock).split(":")
    return int(hours) * 60 + int(mins)


def _read(name: str, folders: list[pathlib.Path]) -> tuple[dict, str]:
    for folder in folders:
        path = folder / name
        if path.is_file():
            with open(path, encoding="utf-8") as f:
                return (yaml.safe_load(f) or {}), str(folder)
    return {}, ""


def load(private: str | pathlib.Path | None = None, config: pathlib.Path | None = None) -> Settings:
    """Read the settings. Files in `private` win over files in config/."""
    folders = [pathlib.Path(p) for p in ([private] if private else []) if pathlib.Path(p).is_dir()] + [config or CONFIG]
    loaded, sources = {}, {}
    for name in FILES:
        loaded[name], sources[name] = _read(name, folders)

    base = loaded["settings.yml"]
    problems = []
    if base.get("export_time_format") not in TIME_FORMATS:
        problems.append(f"export_time_format must be one of {sorted(TIME_FORMATS)}")
    for key in ("export_time_zone", "exchange_time_zone"):
        try:
            ZoneInfo(str(base.get(key)))
        except Exception:  # noqa: BLE001  any failure means the name is not a time zone
            problems.append(f"{key} '{base.get(key)}' is not a time zone name")
    if int(base.get("copy_window_seconds", -1)) < 0:
        problems.append("copy_window_seconds must be 0 or more")

    instruments = {}
    for root, terms in loaded["instruments.yml"].items():
        tick, point = Decimal(str(terms["tick_size"])), Decimal(str(terms["point_value"]))
        if tick <= 0 or point <= 0:
            problems.append(f"instrument {root}: tick_size and point_value must be above zero")
        instruments[str(root)] = Instrument(str(root), str(terms.get("name", root)), tick, point)
    if not instruments:
        problems.append("instruments.yml lists no instruments")

    playbook = loaded["playbook.yml"]
    unknown = set(playbook) - PLAN_KEYS
    if unknown:
        problems.append(f"playbook.yml has lines the journal does not know: {sorted(unknown)}")
    for key in ("target_ticks", "stop_ticks"):
        if key in playbook and not float(playbook[key]) > 0:
            problems.append(f"playbook.yml {key} must be above zero")

    unknown = set(playbook.get("conditions") or {}) - CONDITION_KEYS
    if unknown:
        problems.append(f"playbook.yml conditions the journal does not know: {sorted(unknown)}")

    analysis = {section: {**defaults, **(loaded["analysis.yml"].get(section) or {})} for section, defaults in ANALYSIS_DEFAULTS.items()}
    unknown = set(loaded["analysis.yml"]) - set(ANALYSIS_DEFAULTS)
    if unknown:
        problems.append(f"analysis.yml has sections the journal does not know: {sorted(unknown)}")
    if not (isinstance(analysis["form"]["window"], int) and analysis["form"]["window"] >= 2):
        problems.append("analysis.yml form.window must be a whole number, 2 or more")
    if analysis["replay"]["target_fill"] not in ("touch", "through"):
        problems.append("analysis.yml replay.target_fill must be touch or through")
    try:
        ZoneInfo(str(analysis["market"]["time_zone"]))
    except Exception:  # noqa: BLE001
        problems.append(f"analysis.yml market.time_zone '{analysis['market']['time_zone']}' is not a time zone name")

    accounts = {}
    for entry in loaded["accounts.yml"].get("accounts") or []:
        if not entry.get("account"):
            problems.append("accounts.yml has an entry with no account")
            continue
        accounts[str(entry["account"])] = {k: v for k, v in entry.items() if k != "account"}
    every_account = {k: v for k, v in (loaded["accounts.yml"].get("every_account") or {}).items() if v is not None}
    for rules in [every_account, *accounts.values()]:
        unknown = set(rules) - set(ACCOUNT_KEYS)
        if unknown:
            problems.append(f"accounts.yml has rules the journal does not know: {sorted(unknown)}")

    if problems:
        raise ValueError("settings that cannot be used: " + "; ".join(problems))
    return Settings(
        export_time_zone=str(base["export_time_zone"]),
        export_time_format=str(base["export_time_format"]),
        exchange_time_zone=str(base["exchange_time_zone"]),
        trade_date_rolls_at=str(base.get("trade_date_rolls_at", "17:00")),
        regular_session=dict(base["regular_session"]),
        copy_window_seconds=int(base["copy_window_seconds"]),
        instruments=instruments,
        playbook=playbook,
        accounts=accounts,
        every_account=every_account,
        analysis=analysis,
        sources=sources,
    )


def alias(account: str) -> str:
    """How an account is shown in a report: its last four characters, never the whole number."""
    return "…" + account[-4:] if len(account) > 4 else account
