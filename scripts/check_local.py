"""The whole journal on your own files, in plain Python. No Spark, no Databricks.

    python scripts/check_local.py ~/journal
    python scripts/check_local.py ~/journal --html ~/journal/report.html

The folder holds:

    exports/   NinjaTrader grid exports (Executions and Trades), as CSV
    market/    optional: NinjaTrader historical tick exports, such as "NQ 03-27.Last.txt"
    config/    optional: your own playbook.yml, accounts.yml, analysis.yml, settings.yml or instruments.yml.
               Any file found there is used in place of the one in this repository's config/ folder.

A folder with the CSV files directly in it works too. This is the second
calculation (src/journal/reference.py and reference_market.py). Its printout
can be set beside the Databricks job's printout line by line. It needs only PyYAML.
"""
import argparse
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from journal import html, reference, settings, text  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the trade journal on a folder of NinjaTrader exports.")
    parser.add_argument("folder", help="folder holding exports/, and optionally market/ and config/")
    parser.add_argument("--html", help="also write the report to this .html file")
    parser.add_argument("--title", default="", help="a name for this run, printed at the top")
    args = parser.parse_args(argv)
    folder = pathlib.Path(args.folder).expanduser()
    if not folder.is_dir():
        print(f"{folder} is not a folder")
        return 2
    exports = folder / "exports" if (folder / "exports").is_dir() else folder
    market = folder / "market" if (folder / "market").is_dir() else None
    chosen = settings.load(private=folder / "config" if (folder / "config").is_dir() else None)
    facts = reference.facts(exports, chosen, market=market)
    if facts["files"] == 0:
        print(f"No NinjaTrader export found in {exports}. Export the Executions and Trades grids as CSV and put them there.")
        return 2
    print(text.render(facts, args.title))
    if args.html:
        target = pathlib.Path(args.html).expanduser()
        target.write_text(html.render(facts, reference.decision_rows(facts), args.title), encoding="utf-8")
        print(f"\nreport written to {target}")
    problems = []
    if facts["unexplained_accounts"]:
        problems.append("trades differ from NinjaTrader's in " + ", ".join(facts["unexplained_accounts"]) + " and nothing in the data explains it")
    checked = facts["fills_inside"] + facts["fills_outside"]
    if checked and facts["fills_inside"] / checked < float(chosen.analysis["market"]["fills_inside_market_at_least"]):
        problems.append(f"only {facts['fills_inside']} of {checked} fills are at a price the market traded at that moment: check export_time_zone in settings.yml")
    for problem in problems:
        print(f"\nFAILED: {problem}")
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())
