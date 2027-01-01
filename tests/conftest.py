import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

# Spark is imported inside the fixtures, so the plain-Python tests run where Spark is not installed.


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("journal-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        # Match Databricks serverless: ANSI SQL on, session time zone UTC.
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def sample_run(spark, tmp_path_factory):
    """The sample exports run once through Spark and once through plain Python."""
    from journal import config, reference, report, sample, steps

    work = tmp_path_factory.mktemp("run")
    env = config.Env(landing_root=str(work / "landing"), schema_prefix="sample_")
    planted = sample.write_landing(env.exports, env.market)
    steps.setup(spark, env)
    settings = steps.load_settings(env)
    result = steps.run(spark, env, settings)
    return {
        "env": env, "settings": settings, "planted": planted, "result": result,
        "spark_facts": report.facts(spark, env, settings),
        "python_facts": reference.facts(env.exports, settings, market=env.market),
        "table": lambda name: spark.table(env.table(name)),
    }
