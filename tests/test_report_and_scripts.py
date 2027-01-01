"""The page, the local script, and the Databricks wiring."""
import pathlib
import re
from html.parser import HTMLParser

import pytest
import yaml

import check_local
from journal import config, html, reference, report, sample, settings, steps, text

ROOT = pathlib.Path(__file__).resolve().parents[1]


class Outline(HTMLParser):
    """Counts tags and checks that every tag that was opened is closed."""

    VOID = {"meta", "line", "rect", "circle", "path", "polygon", "polyline", "br", "hr", "img", "input", "link"}

    def __init__(self):
        super().__init__()
        self.open, self.count, self.problems = [], {}, []

    def handle_starttag(self, tag, attrs):
        self.count[tag] = self.count.get(tag, 0) + 1
        if tag not in self.VOID:
            self.open.append(tag)

    def handle_startendtag(self, tag, attrs):
        self.count[tag] = self.count.get(tag, 0) + 1

    def handle_endtag(self, tag):
        if tag in self.VOID:
            return
        if not self.open or self.open[-1] != tag:
            self.problems.append(f"</{tag}> closes {self.open[-1] if self.open else 'nothing'}")
        else:
            self.open.pop()


@pytest.fixture(scope="module")
def journal_folder(tmp_path_factory):
    folder = tmp_path_factory.mktemp("journal")
    sample.write_landing(folder / "exports", folder / "market")
    return folder


@pytest.fixture(scope="module")
def python_page(journal_folder):
    facts = reference.facts(journal_folder / "exports", settings.load(), market=journal_folder / "market")
    return facts, html.render(facts, reference.decision_rows(facts), "invented sample")


def test_the_page_is_well_formed_and_complete(python_page):
    facts, page = python_page
    outline = Outline()
    outline.feed(page)
    assert outline.problems == [] and outline.open == []
    assert outline.count["svg"] == 16  # eight charts, each drawn for a wide page and a narrow one
    assert outline.count["details"] == 7  # every chart of results has its table underneath, and so do the evaluation tiles
    assert "None" not in page and ">nan<" not in page.lower() and "n/a" not in page
    assert text.money(facts["by_decision"]["net"]) in page and "trades match NinjaTrader" in page
    assert "http://" not in page and "https://" not in page  # nothing is fetched from anywhere
    for heading in ("Net by number in the day", "One account, under day rules", "The same entries with other targets and stops", "How far trades went",
                    "Entry conditions", "The same decisions drawn again at random", "Evaluation rules"):
        assert f"<h2>{heading}</h2>" in page


def test_the_page_from_spark_is_the_page_from_plain_python(spark, sample_run, python_page):
    _facts, expected = python_page
    page = html.render(sample_run["spark_facts"], report.decision_rows(spark, sample_run["env"]), "invented sample")
    assert page == expected


def test_the_page_lists_the_checks_when_it_is_given_them(spark, sample_run):
    checks = steps.check(spark, sample_run["env"], sample_run["settings"], {"different": [], "lines": 210})
    page = html.render(sample_run["spark_facts"], report.decision_rows(spark, sample_run["env"]), "invented sample", checks)
    assert "<h2>Checks on this run</h2>" in page and page.count('<li class="status') == 8
    assert "Passed: the two calculations agree." in page and "Warning: no account left out." in page
    printed = text.render(sample_run["spark_facts"], "sample", checks)
    assert "\nCHECKS\n  pass  every trade matches NinjaTrader: 4 accounts reconciled" in printed and "  warn  no fill rejected: 3 fills rejected" in printed


def test_no_report_ever_shows_a_whole_account_number(python_page):
    facts, page = python_page
    printed = text.render(facts)
    for account in ("SIM-0101", "SIM-0102", "SIM-0103", "SIM-0204", "SIM-0909"):
        assert account not in page and account not in printed
    assert "…0101" in page and "…0101" in printed


def test_an_empty_folder_and_a_plan_with_nothing_in_it_still_render(tmp_path):
    (tmp_path / "private").mkdir()
    (tmp_path / "private" / "playbook.yml").write_text("name: nothing set\n", encoding="utf-8")
    (tmp_path / "private" / "accounts.yml").write_text("accounts: []\n", encoding="utf-8")
    (tmp_path / "private" / "analysis.yml").write_text("monte_carlo: {paths: 50, decisions: 20, seed: 1}\n", encoding="utf-8")
    bare = settings.load(private=tmp_path / "private")
    assert bare.analysis["monte_carlo"] == {"paths": 50, "decisions": 20, "seed": 1} and bare.analysis["replay"]["horizon_minutes"] == 20
    empty = reference.facts(tmp_path / "nowhere", bare)
    assert "decisions: 0" in text.render(empty) and "No closed decisions yet" in html.render(empty, [], "")
    sample.write_landing(tmp_path / "exports")
    facts = reference.facts(tmp_path / "exports", bare)
    printed = text.render(facts)
    assert "THE PLAN" not in printed and "none set" in printed and "no conditions set" in printed and "an account that passes" not in printed
    assert {r["group"] for r in facts["exit_kinds"]} == {"win", "loss", "scratch"} - ({"scratch"} if not any(r["group"] == "scratch" for r in facts["exit_kinds"]) else set())
    page = html.render(facts, reference.decision_rows(facts), "")
    assert "The plan sets no rules to check" in page and "No tick data is loaded" in page


def test_the_local_script_prints_the_same_report_and_writes_the_page(journal_folder, tmp_path, capsys):
    code = check_local.main([str(journal_folder), "--html", str(tmp_path / "report.html"), "--title", "sample"])
    out = capsys.readouterr().out
    expected = text.render(reference.facts(journal_folder / "exports", settings.load(), market=journal_folder / "market"), "sample")
    assert code == 0 and out.startswith(expected)
    assert (tmp_path / "report.html").read_text(encoding="utf-8").startswith("<!doctype html>")
    assert check_local.main([str(tmp_path / "missing")]) == 2
    # A folder with the CSV files directly in it works too, with no market data.
    assert check_local.main([str(journal_folder / "exports")]) == 0 and "tick files read: 0" in capsys.readouterr().out


def test_the_local_script_uses_a_private_config_folder_and_fails_on_a_wrong_time_zone(journal_folder, tmp_path, capsys):
    import shutil
    mine = tmp_path / "mine"
    shutil.copytree(journal_folder, mine)
    (mine / "config").mkdir()
    (mine / "config" / "playbook.yml").write_text("name: my own plan\ntarget_ticks: 20\nstop_ticks: 70\nmax_positions_per_day: 3\n", encoding="utf-8")
    assert check_local.main([str(mine)]) == 0
    assert "plan: my own plan" in capsys.readouterr().out
    source = (ROOT / "config" / "settings.yml").read_text(encoding="utf-8")
    (mine / "config" / "settings.yml").write_text(source.replace("export_time_zone: America/Toronto", "export_time_zone: America/Chicago"), encoding="utf-8")
    assert check_local.main([str(mine)]) == 1
    assert "check export_time_zone in settings.yml" in capsys.readouterr().out


def test_the_local_script_fails_on_a_difference_nothing_explains(tmp_path, capsys):
    sample.write_landing(tmp_path)
    path = tmp_path / "NinjaTrader Grid 2026-12-18 04-30 PM Trades.csv"
    lines = path.read_bytes().decode("utf-8").split("\r\n")
    n = next(i for i, line in enumerate(lines) if ",SIM-0204," in line and "2026-12-17" in line)
    parts = lines[n].split(",")
    parts[7] = f"{float(parts[7]) + 0.25:.2f}"
    lines[n] = ",".join(parts)
    path.write_bytes("\r\n".join(lines).encode("utf-8"))
    assert check_local.main([str(tmp_path)]) == 1
    assert "FAILED: trades differ from NinjaTrader's in …0204" in capsys.readouterr().out


def test_sample_and_real_exports_can_never_share_a_catalog():
    sample_env, real_env = config.databricks_env("journal_sample", "sample"), config.databricks_env("journal", "real")
    assert sample_env.exports == "/Volumes/journal_sample/landing/files/exports" and sample_env.market == "/Volumes/journal_sample/landing/files/market"
    assert real_env.private_config == "/Volumes/journal/landing/files/config" and real_env.table("marts.headline") == "journal.marts.headline"
    for catalog, data in (("journal", "sample"), ("journal_sample", "real")):
        with pytest.raises(ValueError, match="do not go together"):
            config.databricks_env(catalog, data)


def test_every_job_task_points_at_a_notebook_that_exists_and_reads_both_parameters():
    tasks, graph = 0, {}
    for path in sorted((ROOT / "resources").glob("*.yml")):
        for job in yaml.safe_load(path.read_text(encoding="utf-8"))["resources"]["jobs"].values():
            extra = ["days", "ticks_per_day"] if path.name == "journal_scale_job.yml" else []  # the load test takes its size as well
            assert [p["name"] for p in job["parameters"]] == ["catalog", "data", *extra]
            for task in job["tasks"]:
                notebook = (path.parent / task["notebook_task"]["notebook_path"]).resolve()
                source = notebook.read_text(encoding="utf-8")
                assert source.startswith("# Databricks notebook source")
                assert 'dbutils.widgets.text("catalog", "journal_sample")' in source and 'dbutils.widgets.dropdown("data", "sample", ["sample", "real"])' in source
                assert "config.databricks_env(catalog, data)" in source
                assert ".cache()" not in source and "sparkContext" not in source  # neither is allowed on serverless compute
                graph[task["task_key"]] = sorted(d["task_key"] for d in task.get("depends_on", []))
                tasks += 1
    assert tasks == 6
    # Fills and ticks do not depend on each other. The analysis needs both, and the report needs the analysis.
    # The load test is a job of its own and no task of the daily job waits on it.
    assert graph == {"setup": [], "fills": [], "ticks": [], "analysis": ["fills", "ticks"], "report": ["analysis"], "scale": []}


def test_nothing_the_job_runs_uses_what_serverless_compute_forbids():
    for path in (ROOT / "src" / "journal").glob("*.py"):
        source = re.sub(r'""".*?"""', "", path.read_text(encoding="utf-8"), flags=re.S)
        assert ".cache()" not in source and ".persist(" not in source and "sparkContext" not in source and ".rdd" not in source, path.name
        # Nothing is a Python function run row by row: every calculation is an expression the engine can plan.
        assert "udf(" not in source and "applyInPandas" not in source and "mapInPandas" not in source, path.name


def test_real_exports_and_private_settings_cannot_be_committed():
    ignored = (ROOT / ".gitignore").read_text(encoding="utf-8").split()
    assert {"landing/", "private/", "*.local.yml"} <= set(ignored)
    kept_out = {".git", "landing", "private", "local_run"}  # the last three are ignored by Git, so a local run may write there
    stored = [p for p in list(ROOT.rglob("*.csv")) + list(ROOT.rglob("*.Last*.txt")) if not kept_out & set(p.relative_to(ROOT).parts)]
    assert stored == []  # the sample exports and ticks are written by code, never stored
