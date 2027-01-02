# Futures trade journal

A data platform for one trader's own trading. It takes three kinds of NinjaTrader export (the fills, NinjaTrader's own trade list, and the market's tick data), rebuilds every trade from the fills, checks the result against NinjaTrader to the cent, and joins it to the market to answer what a trade list cannot:

- How many decisions were really made, once a copied trade is counted once?
- Was the plan followed: the target, the stop, the number of trades in a day, the entry conditions?
- How far did each trade go against me before it worked, and how much of a winner did I keep?
- What would another target and stop have done with the same entries?
- What would stopping after two trades, or after two losses, have kept?
- Where does each account stand against its evaluation rules: the target, the trailing drawdown, the minimum days?
- How much of the result could be chance?

Built with PySpark and Spark SQL for Databricks. Everything is computed a second time in plain Python, and the two must print the same report.

I trade Nasdaq-100 futures through NinjaTrader and built this to read my own trading. This repository holds invented sample data only. My exports, my plan and my results are not in it.

![The report on the invented sample](docs/sample-report.png)

The whole page, with its hover read-outs and tables: [docs/sample-report.html](docs/sample-report.html) (download and open it). The same run as text: [docs/runs/sample-report.txt](docs/runs/sample-report.txt).

## Status (1 January 2027)

| | |
|---|---|
| Tests | 126 pass on my machine (Spark 4.3, Python 3.13) and in GitHub Actions on every push (Python 3.12, Java 17). The plain-Python tests also pass on Python 3.11 |
| Sample | An invented market of 239,000 ticks and the invented trading done in it, in NinjaTrader's real file layouts, with awkward cases planted on purpose in both |
| Two calculations | On the sample the Spark report and the plain-Python report are the same on all 230 lines, and every one-second bar, lot, position, decision, excursion, replay cell and Monte Carlo figure is the same |
| My own fills | Run on my own NinjaTrader exports on 1 January 2027, on local Spark and in plain Python. Every lot matched NinjaTrader's Trades export in count, net result and commission, every account reconciled, and the two reports were identical. The numbers are private |
| My own tick data | Run on my own NinjaTrader tick export on 1 January 2027, on local Spark and in plain Python: 5.7 million prints, none rejected. All but a handful of fills were inside the prints within two seconds of them, which also confirms the time zone of the exports, every position had market data, every check passed and the two reports were identical. The numbers are private |
| Load test | Run twice in my Databricks Free Edition workspace on 1 January 2027. At 200 million ticks: generated and written in 69 seconds, rolled up to 14.4 million one-second bars in 21 seconds, and joined to the sample's 235 positions in 22 seconds. At 30 million ticks that join took 26 seconds: it reads only the trade dates the positions touch, so a longer history does not slow it. The physical plan shows a broadcast hash join on an equality and a partition filter on the trade dates, as the tests require locally. The record is [docs/runs/databricks-load-test-2027-01-01.txt](docs/runs/databricks-load-test-2027-01-01.txt) |
| Run in Databricks | The invented sample, on 1 January 2027, in my Databricks Free Edition workspace: `journal_setup`, then all four tasks of `journal_daily`. The report it printed is the same as the one plain Python prints on a laptop on every line but the title, the two calculations agreed inside Databricks on all 230 lines, and every check that must pass did. The record is [docs/runs/databricks-sample-2027-01-01.txt](docs/runs/databricks-sample-2027-01-01.txt). My own data has not run there yet |

## Four words

| Word | Meaning |
|---|---|
| fill | One execution: one row of NinjaTrader's Executions export |
| lot | One entry fill matched with one exit fill, first in first out. This is what NinjaTrader calls a trade |
| position | Everything in one account and instrument from flat back to flat. Three entry fills and one exit are three lots and one position |
| decision | Positions opened in different accounts, in the same direction, within a few seconds of each other. A trade copier turns one decision into several positions |

Results are reported by decision. Counting rows of NinjaTrader's trade list overstates how many times a trader was right or wrong: a scale-in is several rows, and a copied trade is several more.

## How the data flows

```
landing/exports/*.csv                                  landing/market/*.txt
NinjaTrader grid exports: fills, and its own trades    NinjaTrader tick exports: every print, in UTC
   | recognised by header, loaded once                    | loaded once, typed, appended
bronze.export_rows                                     silver.ticks            (partitioned by trade date)
   | newest version of each fill, rules checked           | only the trade dates a new file touches are rebuilt
silver.fills          silver.nt_trades                 silver.bars_1s          (append-only builds)
   | the book: window functions and one join              | ops.market_builds says which build is current
gold.lots  ---- compared trade by trade ---->  ops.comparison, ops.account_status
   |
gold.positions  ->  gold.decisions  ->  gold.accounts, gold.account_days
   |                                                      |
   +---------------------------+--------------------------+
                               |  each position expanded into the minutes it spans, then joined to the bars
        ops.fill_market_check       was every fill at a price the market traded around that second
        gold.excursions             the best and worst point of every position
        gold.replay                 the same entries with a grid of other targets and stops
        gold.decision_context       trend and volatility in the minute before each entry
        gold.day_rules              what simple day rules would have kept
        gold.monte_carlo_paths      the same decisions drawn again at random
        gold.evaluations            each account against its target, trailing drawdown and minimum days
                               |
        marts.*  (SQL views)        fact_decision, fact_position, breakdowns, equity, plan_rules, copy_slippage,
                                    rolling, form, drawdowns, hold_times, dim_date, dim_instrument, dim_account, lineage
                               |
        ops.checks                  every check of the run, with a severity
        the report                  one page, and the same thing as text
```

The Databricks job is four tasks. `fills` and `ticks` run side by side because neither needs the other. `analysis` waits for both and joins them. `report` runs the second calculation, records the checks and fails the run if a check that must pass did not.

## Keeping a position without a loop

This is the part I would point a reviewer at first: `src/journal/gold.py`, function `book`.

The obvious way to pair entries with exits is a queue: walk the fills in order, push entries, pop for exits. That is how `reference.py` does it. Spark works on sets, and a queue is a loop, so the job does the same thing with two ideas instead.

**1. The position is a running total that cannot go below zero.** Entries add contracts, exits remove them. If the data starts from flat, the running total of signed quantity is the position. It does not always start from flat: an export that begins in the middle of a position opens with an exit that has nothing behind it, and the total goes negative. So:

```
position after a fill = running total - min(0, lowest running total so far)
```

and the amount by which that lowest point drops on a fill is the part of the fill that closes nothing. Both are window functions. No state is carried in code.

| fill | running total | lowest so far | position | closes nothing |
|---|---|---|---|---|
| exit 2 | -2 | -2 | 0 | 2 |
| entry 1 | -1 | -2 | 1 | 0 |
| exit 3 | -4 | -4 | 0 | 2 |

**2. First in first out is an overlap of number ranges.** Number every entry contract 1, 2, 3 and so on in time order, and every exit contract that closes something the same way. Entry contract n is closed by exit contract n. An entry fill therefore covers a range of numbers, an exit fill covers a range, and every overlap between the two is one lot. One join.

| | contracts | covers |
|---|---|---|
| entry A | 1 | 1 |
| entry B | 2 | 2 to 3 |
| entry C | 2 | 4 to 5 |
| exit X | 5 | 1 to 5 |

X overlaps A, B and C, so there are three lots of 1, 2 and 2 contracts. NinjaTrader's Trades grid pairs fills the same way, which is what makes the comparison possible.

`tests/test_book_math.py` runs this against the queue on random fills, with exits that close nothing and fills that share a second, for six seeds.

## Eight more things worth reading

**Ticks that are only ever appended** (`market.py`). A tick has no ID, and exports overlap. Each file's ticks are rolled up to seconds on their own, and for every second the file with the most prints supplies that second. Bars are never updated in place: rebuilding a trade date appends a new build, and readers take the newest. A run that loads one new day reads one day of ticks, and every earlier build is still there to audit.

**A time-range join the engine can hash, with the small side broadcast** (`analysis.py`, `_meet`). Joining positions to bars on "between entry and exit" would compare every position with every bar. Each position is expanded into the minutes it spans, so the join is an equality on contract, trade date and minute, and only then narrowed to the exact seconds. The positions are thousands of rows and the bars are millions, so the positions are broadcast and the bars are never shuffled. And the bars are partitioned by trade date, so the dates the positions touch are handed to the scan as a list and every other partition is skipped. `tests/test_plans.py` reads the physical plan and fails if the join stops being a broadcast hash join or the scan loses its partition filter.

**A grid of what-ifs in one pass** (`analysis.py`, `replay`). For every entry, one scan of the seconds after it records the first second the market was far enough in favour for each target, and far enough against for each stop. Every pair of target and stop is then a comparison of two times.

**The breakdowns are SQL** (`sql/`). The grouping columns are turned into rows, so one query measures every breakdown at once, with a 95% Wilson interval on each win rate and the longest run of losses found with a gaps-and-islands window. The report reads these views, so the tests that compare the report with plain Python test the SQL as well.

**Drawdowns and recent form are SQL too** (`sql/70_form.sql`). The last 20 decisions ending at every decision is a window frame. The best and worst 20 there have been are a `QUALIFY` on a ranking. Every stretch spent below a high is gaps and islands again: count the decisions at a high so far, and each stretch has its own number. How long winners and losers were held is an exact percentile. Each is computed again in plain Python with a loop, and the report lines must match.

**A Monte Carlo two engines can agree on** (`stats.py`). Which decision a path draws at a step is a hash of seed, path and step, not a random number generator. Spark and plain Python therefore draw exactly the same 200,000 numbers, and the two must print the same figures.

**The market checks the clock** (`ops.py`). NinjaTrader writes fill times in the computer's local time with no zone, and tick times in UTC. If the time zone setting is wrong, fills stop lining up with the prints around them. That is a check that must pass, and a test sets the wrong zone to prove it fails.

**A load test the engine generates itself** (`scale.py`). The sample's tick files are written by a Python loop, which is no way to make a hundred million prints. The load test makes them with `spark.range`: one row a print, a step of one tick or none from a hash of the row number, and a running total of the steps within each trade date. It then runs the same bar build and the same joins as the daily job and times each step.

## Where each language does its work

**SQL** (`sql/`, eight files of views, and the report reads them)

| Technique | Where | What it answers |
|---|---|---|
| A window frame of the last N rows, with a named `WINDOW` | `70_form.sql`, `rolling` | The last 20 decisions, ending at every decision |
| `QUALIFY` on `ROW_NUMBER` | `70_form.sql`, `form` | The best and the worst 20 in a row |
| Gaps and islands | `70_form.sql`, `drawdowns`, and `30_breakdowns.sql` | Every stretch below a high, and the longest run of losses |
| Aggregate `FILTER`, `MAX_BY` on a struct, `GROUP BY ALL` | `70_form.sql` | The low point of each stretch, the earliest on a tie |
| Exact percentiles | `70_form.sql`, `hold_times` | How long winners and losers were held |
| Columns turned into rows, then one grouped query with CTEs | `20_groups.sql`, `30_breakdowns.sql` | Every breakdown at once, each with a Wilson interval |
| `LATERAL VIEW EXPLODE` | `50_rules.sql` | How often each plan rule was broken |
| A fact joined to itself | `60_copies.sql` | What a copied entry cost beside its leader's |
| Facts, dimensions and row counts by layer | `10_facts.sql`, `80_model.sql` | `fact_decision`, `fact_position`, `dim_date`, `dim_instrument`, `dim_account`, `lineage` |

**PySpark** (`src/journal/`: `ingest`, `silver`, `gold`, `market`, `analysis`, `stats`, `scale`)

| Technique | Where |
|---|---|
| Running totals, a running minimum, and first in first out as an overlap of ranges | `gold.book`, `gold.lots` |
| Gaps and islands over fills, and over gaps in time | `gold.positions`, `gold.tag_decisions` |
| Append-only partitioned tables with a build ID, rebuilt only where a load touched them | `market.build_bars`, `market.current_builds` |
| A broadcast of the small side and a partition filter from a date list, both asserted against the physical plan | `analysis._meet`, `tests/test_plans.py` |
| `sequence` and `explode` to turn a range join into an equality | `analysis.check_fills`, `analysis.excursions_frame`, `analysis.replay` |
| Higher-order functions (`transform`, `zip_with`, `aggregate`, `filter`) over `collect_list` windows | `analysis.minute_features` |
| A 42-cell grid from one scan: an array of structs exploded | `analysis.replay` |
| Randomness from a hash, so a second engine can reproduce it | `stats.monte_carlo`, `scale.synthetic_ticks` |
| Two walks of a balance in one pass of window functions | `stats.evaluations` |
| Map-typed bronze rows, so a new export column needs no schema change | `ingest.py`, `silver.py` |
| No Python function run row by row, no cache, no RDD: a test reads the source for them | `tests/test_report_and_scripts.py` |

**Python** (no Spark needed)

| What | Where |
|---|---|
| The whole calculation a second time: a queue, dataclasses, `Decimal` money, loops | `reference.py`, `reference_market.py` |
| Reading NinjaTrader's files with the standard library only, strict about every value | `exports.py` |
| Settings as frozen dataclasses, with every problem in the YAML reported at once | `settings.py` |
| A self-contained HTML page with SVG charts drawn in code | `html.py` |
| A seeded generator for a market and the trading done in it | `sample.py` |
| Tests in pytest, lint with ruff, both on every push | `tests/`, `pyproject.toml`, `.github/workflows/tests.yml` |

## Two calculations, then NinjaTrader

| | Where | How |
|---|---|---|
| The job | `ingest`, `silver`, `gold`, `market`, `analysis`, `stats`, `marts`, `report`, and `sql/` | PySpark and Spark SQL over tables |
| The second opinion | `reference.py`, `reference_market.py` | Plain Python: a queue, dicts and loops, reading the files line by line |
| The outside check | NinjaTrader's Trades export | NinjaTrader's own pairing and its own profit and commission for every trade |

The two calculations share `settings.py` (the YAML), the part of `exports.py` that finds the files and splits them into rows, and `text.py` (printing). Nothing else: every value is typed twice, by Spark expressions in the job and by Python functions in the second opinion. Each account then gets a verdict against NinjaTrader:

| Verdict | Meaning | What happens |
|---|---|---|
| reconciled | Every trade is the same on both sides: count, net result, commission | Counted |
| held | There are differences, and a known cause: a rejected fill, or an exit with no entry | Left out of the results, and named in the report |
| unexplained | There are differences and no known cause | Left out, and the run fails |
| not compared | No Trades export covers this account | Counted, and the report says it was not checked |

Statistics are never built on an account whose trades cannot be reconciled.

## The checks

`ops.checks` holds the current run's checks and `ops.check_history` every run's.

| Check | If it fails |
|---|---|
| Every trade matches NinjaTrader | The run fails |
| Fills are where the market traded (at least 95% of the fills that have market data) | The run fails |
| The two calculations agree | The run fails |
| No account left out, no fill rejected, no exit without an entry, no tick line rejected, every position has market data | Reported as a warning |

A check with nothing to judge, such as the market checks when no tick data has been loaded, is recorded as not checked.

## What the report says, on the invented sample

The sample market is a random walk with stretches that lean one way, and the sample trader picks a side at random. There is no skill in it to find, so every figure below describes the sample and nothing else.

- **How many decisions, really.** 235 closed positions are 152 decisions. 42 decisions were copied to more than one account.
- **The win rate, and what it has to beat.** 53.9% of decisions won. With 152 decisions the true rate is plausibly between 46.0% and 61.7%. The sample plan (16-tick target, 24-tick stop) needs 61.6% after commission.
- **Recent form.** The last 20 decisions won 70.0% and made $1,040. The worst 20 in a row lost $2,527.
- **Falls from a high.** The running total has been below a high five times. The deepest fall is $4,762, and it has not been made back.
- **Time in a trade.** Half of the winners closed within 51.5 seconds and half of the losers within 79.5.
- **Overtrading.** The first, second and third decision of each day each made money in total. The fourth and later ones lost $3,781.
- **Day rules.** One account taking every decision once lost $1,793. Stopping for the day after two losses in a row would have kept 85 of the 152 decisions and made $1,230.
- **How far trades went.** Half of the winners were never more than 3 ticks against. 14 of the 70 losers were first ahead by half the target or more.
- **Entry conditions.** 28 decisions met both of the plan's conditions as measured here, and 123 did not.
- **Other targets and stops.** 42 pairs were replayed on the same entries. Before commission, the plan's own pair comes out at 2.53 ticks lost per contract, the best pair at 1.63 gained and the worst at 7.89 lost.
- **Chance.** Drawing the same decisions again at random, 18.7% of paths end ahead after 100 decisions.
- **Evaluation rules.** One sample account failed on its planted losing day. Another is $1,402.80 above its trailing threshold on closed trades and $1,399.70 once open profit is counted, and by the tape the closest it came was $707.70.

A journal describes what happened. It does not say what to trade.

## What real exports taught the design

The design came from reading my own exports before any code was written. These are facts about the files, not about my results, and the sample copies each one.

- **NinjaTrader's Trades grid is first in first out by fill**: one row for every entry fill and exit fill that share contracts. Every row of the real export fit that rule.
- **Two rows can be identical and both real.** A two-lot entry closed by two one-lot fills at the same price in the same second gives two rows with nothing to tell them apart. Removing duplicates by content would delete a real trade, so a row is identified by its content and its number among identical rows in its own file.
- **The MAE and MFE columns were not usable.** On almost every row they were equal to each other and to the size of the result: NinjaTrader had no price history to work out how far each trade went. That is why the excursions here are rebuilt from tick data.
- **A trade copier leaves a signature**: the same direction in several accounts, a second or two apart and a tick or so away.
- **The order names were empty**, so where a trade ended has to be judged from prices.
- **"Cum. net profit" runs down the grid across accounts**, so it is not any account's balance.

## The plan and the settings

`config/playbook.yml` is the plan the journal measures against. Any line left out is not checked.

```yaml
name: sample plan
target_ticks: 16
target_tolerance_ticks: 1
stop_ticks: 24
stop_slippage_ticks: 4
max_contracts: 3
entry_window: {time_zone: America/New_York, start: "09:30", end: "11:30"}
cool_off_seconds_after_loss: 60
max_positions_per_day: 8
conditions:
  volatility_rank_below: 40
  with_trend: true
```

| File | Holds |
|---|---|
| `config/analysis.yml` | The replay grid, the day rules to try, the Monte Carlo size, and an optional evaluation (a profit target and a trailing drawdown) |
| `config/accounts.yml` | Rules that belong to an account, such as an evaluation's: starting balance, profit target, trailing drawdown, minimum trading days, daily loss limit. Written per account, or once under `every_account` so that no account has to be named |
| `config/settings.yml` | How to read an export: its time zone and date format, when the exchange's trade date rolls, how close in time copied entries are |
| `config/instruments.yml` | Tick size and point value by contract |

Your own plan and account rules do not go in the repository. Put files with the same names in a private `config` folder and the run uses them in place of these (see "Your own data").

## How it lines up with the job it is modelled on

I built this while applying for data engineering roles at a market operator. The duties in those postings, and where each one is practised here:

| Duty | Here |
|---|---|
| Data onboarding and automation | Three kinds of file dropped in two folders under any name. Each is recognised, loaded once and never counted twice, and the rest is a four-task job defined as code |
| Ingestion pipelines for different kinds of data | CSV exports with a header, and headerless tick text that is far larger and is handled differently: typed on the way in, partitioned by trade date, rebuilt only where it changed |
| Automated checks for completeness, accuracy and reliability | Row rules with the reason kept, a reconciliation against the source system's own figures, a cross-check between two sources that do not share a clock, a second independent calculation, and a checks table with severities that gates the run |
| Distributed batch processing in the cloud | PySpark and Spark SQL written for Databricks serverless compute, Unity Catalog tables, views and a volume, a Declarative Automation Bundle. Run in Databricks on the sample (see Status) |
| Code review culture | 126 tests, a workflow on every push, and [docs/decisions.md](docs/decisions.md): what was decided, why, and what would change it |

It is batch only. Nothing here is real time.

## What the tests check

- **Reading the files** (`test_exports.py`): the two real header lines, a tick file known by its name even when an upload has changed its spaces and dots, money in three notations, every named time format, contract names in both forms, the trade date at the roll and over a weekend.
- **Plain Python by hand** (`test_reference.py`, `test_reference_market.py`): small examples worked out on paper for lots, commission, break-even, ticks rolled up to seconds, excursions, the replay (touch against through, target and stop in one second), trend and volatility rank, day rules, Monte Carlo draws, the Wilson interval, and an evaluation passed, failed and left open, with and without open profit.
- **Window functions against the queue** (`test_book_math.py`): random fills, six seeds.
- **The whole job on the sample** (`test_pipeline.py`): every planted case, the same answer from both calculations, a second run that adds nothing, exports arriving one run at a time, a run with no Trades export, and a tampered Trades file that must fail the gate.
- **The market layer** (`test_market.py`): every one-second bar the same in both, overlapping tick files, only the touched trade dates rebuilt, excursions, the replay grid and entry conditions the same in both, features that never look ahead, SQL views that add back up to the tables, the rolling, drawdown and hold-time views row by row against plain Python and at three window sizes, every fact row finding its dimensions, the checks and the gate, the wrong time zone caught by the market, a run with no tick data, and each account's evaluation the same in both under several sets of rules, including an account the ticks only partly cover.
- **The plans and the load test** (`test_plans.py`): the join of positions to bars is a broadcast hash join on an equality, the scans of bars and ticks carry a partition filter on the trade date, the load test's ticks are a random walk with no two prints at one time, the same seed gives the same tape, and it refuses to run beside real data.
- **The report and the wiring** (`test_report_and_scripts.py`): the page is well formed and fetches nothing, the page from Spark is the page from plain Python, no report shows a whole account number, every job task points at a notebook that exists, nothing the job runs uses what serverless compute forbids or runs a Python function row by row, sample and real data cannot share a catalog, and no data file can be committed.

## Layout

```
config/          settings, instruments, playbook, accounts, analysis (sample values)
sql/             the views: facts, groups, breakdowns, equity, rules, copy slippage, form and drawdowns, dimensions and lineage
src/journal/
  exports.py            reading NinjaTrader's files, standard library only
  settings.py           the YAML, time zones and the trade date
  ingest.py silver.py   grid exports to typed fills and NinjaTrader trades
  gold.py               the book: lots, positions, decisions, accounts, the comparison
  market.py             ticks to one-second bars, built per trade date
  analysis.py           fills against the market, excursions, replay, entry conditions
  stats.py              day rules, Monte Carlo and evaluation rules
  scale.py              the load test: ticks generated by Spark, then the real pipeline
  marts.py              runs sql/
  ops.py                the checks and the gate
  report.py             facts read back from the tables and views
  reference.py reference_market.py    the second calculation, plain Python
  text.py html.py       the report as text and as one self-contained page
  sample.py             the invented market and the trading done in it
  steps.py              the run
notebooks/       00_setup, 01_fills, 02_ticks, 03_analysis, 04_report, 05_scale
resources/       journal_setup, journal_daily and journal_scale, as code
scripts/         check_local.py (no Spark), run_local.py (local Spark)
tests/           126 tests
docs/            decisions.md, the sample report, run records
```

## Run it

**Without Spark.** Needs Python 3.11 or later and PyYAML, nothing else. About three seconds on the sample.

```
python -c "import sys; sys.path.insert(0, 'src'); from journal import sample; sample.write_landing('landing/sample/exports', 'landing/sample/market')"
python scripts/check_local.py landing/sample --html landing/sample/report.html
```

**With local Spark.** Needs Java 17 or later.

```
pip install -r requirements-dev.txt
python -m pytest -q
ruff check .
python scripts/run_local.py
```

**In Databricks** (Free Edition is enough).

1. In Catalog Explorer, create a catalog named `journal_sample`.
2. Add this repository as a Git folder. Open it, choose "Switch to associated bundle" and Deploy.
3. Run the job `journal_setup`, then `journal_daily`. The report is the output of the `report` task.
4. For the load test, run `journal_scale`. It prints how many ticks it wrote, how many bars it built and the seconds each step took. Change `days` and `ticks_per_day` with "Run now with different settings".

## Your own data

1. **Fills and trades.** In NinjaTrader: New, Trade Performance, pick the dates, Generate. On the Executions tab, right-click the grid, Export, CSV. Do the same on the Trades tab. Export both from the same run so they cover the same dates.
2. **Ticks** (optional, and what the market sections need). In NinjaTrader: Tools, Historical Data, Export. Pick the contract, Tick as the interval, Last as the data type, and the dates. It writes a file such as `NQ 03-27.Last.txt`. NinjaTrader writes these times in UTC, which is what `config/analysis.yml` assumes.
3. **Settings.** Check `config/settings.yml`: the time zone NinjaTrader shows times in, and the date format. Write your plan as `playbook.yml`. Keep it out of the repository.

On your own machine, make one folder:

```
journal/
  exports/   the CSV files
  market/    the tick files
  config/    playbook.yml, and any of accounts.yml, analysis.yml, settings.yml
```

```
python scripts/check_local.py ~/journal --html ~/journal/report.html
```

In Databricks, create a catalog named `journal`, then run `journal_setup` with catalog `journal` and data `real` ("Run now with different settings"). Upload to the volume `journal.landing.files`: the CSV files to `exports`, the tick files to `market`, your YAML files to `config`. Run `journal_daily` with the same two settings. Files can overlap and be uploaded again, and nothing is counted twice.

The folders `landing/` and `private/` and any file ending `.local.yml` are ignored by Git, and a test fails if a data file is ever stored anywhere else in the repository.

## Limits

- **Trend and volatility are stand-ins.** They are computed here from one-minute bars. They are not the indicators on a trading chart, and a chart built from other bars will disagree with them. Whether a setup met a chart-based checklist cannot be measured from these files.
- **The replay is hindsight.** It assumes a fill exactly at the target or the stop, with no queue and no slippage. It works in whole seconds, so a target and a stop reached in the same second count as the stop. And the best cell of a grid is always chosen after seeing the results: on the sample, where the trader picks a side at random, some cells still come out ahead.
- **Day rules are hindsight too.** The Monte Carlo assumes each decision is independent of the one before it, and the breakdown by what came before suggests that is not always true.
- **Where a trade ended is judged from prices**, because the order names were empty in my exports.
- **Open profit is an estimate, and it never decides whether an account passed or failed.** A trade's best and worst point are valued at the whole position, to the second, before that trade's commission, and only where ticks cover every trade of an account. Which of the two came first inside one trade is not known, and how a firm marks an open trade is not known either. The estimate can put a balance just past a threshold for a moment when the account's own record shows it open, which is why the status comes from closed trades and the estimate is printed beside it. Without tick data the account figures come from closed trades alone, and a threshold a firm measures on open profit can be closer than shown.
- **An account is one continuous balance from its first trade in the exports.** A reset, a balance carried in from before the first export, and half-day holidays that a firm does not count as trading days are not modelled.
- **A slow copy is not recognised.** Positions are grouped into a decision when they open within five seconds. A follower filled later than that is counted as its own decision, and two accounts that happen to trade the same way in the same seconds are counted as one.
- **An exit with no entry is assumed to have no row in NinjaTrader's Trades grid.** I have not seen a real export that starts in the middle of a position.
- **Entry and Exit labels are trusted.** The job checks that a position never mixes directions. I have not seen how NinjaTrader exports a reversal done in one order.
- **When a fill changes between exports, the job keeps the version loaded last, and the local script keeps the one in the later file name.** They agree when exports are loaded in name order.
- **The trade date rule is the one for CME equity index futures** (17:00 Chicago). Holidays and early closes are not modelled. Four contracts are listed in `instruments.yml`.
- **The size.** My fills are small. Ticks are not: a liquid future prints hundreds of thousands of times a day. The sample is 239,000 ticks, which is enough to test every path. The load test has run at 200 million ticks in Databricks, which shows the pipeline holds its shape at that size. It is two runs on a free workspace, not a benchmark. Its ticks are evenly spaced and move one tick at a time, which real ones do not.

## How it was built

I planned this project with an AI coding assistant (Claude) and approved the design. I exported my own fills and trades from NinjaTrader and described my plan and my rules. The code, the sample generator and the tests were written by the assistant, which also ran both calculations on my fills in its own workspace on 1 January 2027 and reported the results to me. It ran my tick export the same way once I had exported it. I ran the invented sample and the load test in Databricks myself on 1 January 2027. My own data has not run in Databricks yet.
