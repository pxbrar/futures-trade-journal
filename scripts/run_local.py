"""The whole Spark job on this machine, no Databricks needed.

    pip install -r requirements-dev.txt     # needs Java 17 or later
    python scripts/run_local.py             # the invented sample
    python scripts/run_local.py ~/journal   # a folder holding exports/ and, optionally, market/ and config/

Prints the Spark report with its checks, says whether the plain-Python
calculation printed the same thing, and writes the page to report.html in the
working folder.
"""
import pathlib
import shutil
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from pyspark.sql import SparkSession  # noqa: E402

from journal import config, html, ops, report, sample, steps, text  # noqa: E402


def main() -> None:
    work = pathlib.Path(tempfile.mkdtemp(prefix="journal-"))
    spark = (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(work / "warehouse"))
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    env = config.Env(landing_root=str(work / "landing"))
    if len(sys.argv) > 1:
        source = pathlib.Path(sys.argv[1]).expanduser()
        shutil.copytree(source / "exports", env.exports)
        for name, target in (("market", env.market), ("config", env.private_config)):
            if (source / name).is_dir():
                shutil.copytree(source / name, target)
        title = "my exports"
    else:
        sample.write_landing(env.exports, env.market)
        title = "invented sample"
    steps.setup(spark, env)
    settings = steps.load_settings(env)
    steps.run(spark, env, settings)
    opinion = steps.second_opinion(spark, env, settings, title)
    checks = steps.check(spark, env, settings, opinion)
    facts = report.facts(spark, env, settings)
    print(text.render(facts, title, checks))
    print(f"\nreport lines: {opinion['lines']}, lines where plain Python differs: {len(opinion['different'])}")
    target = work / "report.html"
    target.write_text(html.render(facts, report.decision_rows(spark, env), title, checks), encoding="utf-8")
    print(f"report written to {target}")
    ops.gate(spark, env)
    spark.stop()


if __name__ == "__main__":
    main()
