# Decisions

Each entry: what was decided, why, and what would make me change it.

**Fills are the source. NinjaTrader's trades are the check.**
Everything is rebuilt from the Executions export, which has an ID for every fill. The Trades export is NinjaTrader's own pairing of those fills, with its own profit and commission. Rebuilding from fills and comparing with the trades means every number in the report has been derived once and checked against the system it came from. Reading the Trades export alone would have been less code and would have checked nothing.

**Three grains: lot, position, decision. Results are reported by decision.**
A lot is what NinjaTrader calls a trade. A position is flat to flat. A decision is one position, or several copied ones. Win rate by lot counts a three-fill scale-in as three wins and a trade copied to three accounts as three more. The report gives position-level numbers beside the decision-level ones so the difference is visible. Changes if the accounts trade independently: then position is the right grain and the copy window should be zero.

**The position is kept with window functions, not a loop and not a Python function run per group.**
A queue is the obvious way to pair entries and exits, and Spark offers ways to run one per account (a grouped pandas function, or stateful streaming). Both work. Both also hide the logic inside Python that the engine cannot see into, plan or push down. The running-total form in `gold.book` is plain SQL expressions: a running sum, a running minimum, a lag. It is tested against the queue on random fills. Changes if a rule arrives that genuinely needs carried state and cannot be written as a running aggregate.

**First in first out is a join on overlapping contract-number ranges.**
Once every entry contract and every closing exit contract has a number, matching is an overlap test. The join is within one account and instrument, so it is small. Changes if an account ever needs a different matching rule (last in first out, or by order): the numbering would change, the join would not.

**An exit with no entry behind it is set aside, not guessed at.**
The export can start in the middle of a position. Treating the orphan exit as a new short position would invent a trade and misalign every pairing after it. It goes to `gold.unmatched_exits` and the report counts it.

**A file is recognised by its header and remembered by a hash of its contents.**
NinjaTrader names both exports the same way, and people rename files. The header line says what a file is. The hash means the same export saved twice, or under another name, adds nothing. A CSV that is neither kind is recorded in the ledger as not an export and never looked at again.

**One version of everything, by two different rules.**
Exports overlap, so every fill and trade arrives several times. A fill has an ID: the version loaded last wins, and a fill whose content changed between exports is counted (commission can be posted after the first export). A Trades row has no ID, and two rows can be identical and both real. So a Trades row is identified by its content plus its number among identical rows in its own file. That survives any overlap and never removes a real trade. I found the identical-rows case in my own export, not by thinking about it.

**Entry and Exit labels are trusted, and checked.**
NinjaTrader labels every fill. The job uses the label to decide whether a fill opens or closes, then checks that no position mixes directions. The alternative, deriving open or close from the running position, cannot tell an orphan exit from a new entry in the other direction. Changes if an export arrives without the column.

**An account that does not reconcile is left out of the results.**
If the lots differ from NinjaTrader's trades in an account, statistics on that account would be built on pairings known to be wrong. Where the cause is known (a rejected fill, an unmatched exit) the account is held and named. Where it is not, the run fails. The sample has one held account so that the path is exercised on every run.

**Two calculations that share only the settings and the printing.**
`reference.py` and the Spark modules do not import each other. They meet in `text.py`, which prints a dict of facts. The Databricks job runs both and fails if a line differs. The plain-Python side reads the files, not the tables, so it is independent of the ingest as well. The cost is that every rule is written twice. That cost is the point.

**Money and prices are decimals.**
Comparing with NinjaTrader "to the cent" means something only if nothing is a float. Prices are DECIMAL(18,6), money DECIMAL(18,4) in Spark and `Decimal` in Python. Floats appear only where a result is compared with a setting (the plan's ticks, an account's limits) and in the median time in a trade.

**The trade date is the exchange's, not the calendar's.**
A fill at 20:15 Toronto time on Tuesday belongs to Wednesday's trade date, because CME index futures roll at 17:00 Chicago. Daily results and per-day rules use that date. Times in an export are local wall-clock times with no zone, so the zone is a setting, and the conversion is done once, in silver.

**Where a position ended is judged from prices.**
The order name columns were empty in my exports, so the job cannot see "Stop1" or "Target1". It compares the result in ticks with the plan. The tolerance on the target and the slippage on the stop are settings, because a scale-in moves the average entry a tick or two away from the first fill.

**The plan and the account rules are YAML, and a private folder can replace any file.**
The repository carries sample values. A run looks first in a private folder (on Databricks, a folder on the landing volume) and uses any file it finds there in place of its namesake. A plan line that is left out is not checked, so a partial plan is valid.

**No report shows a whole account number.**
Reports show the last four characters. A test checks that no whole account ID appears in the text or the page. The sample exports are written by code at run time and a test fails if a CSV file is ever stored in the repository.

**Fills are rebuilt on every run. Bars are not.**
Bronze, the ledger and the ticks are the tables that grow. Everything built from fills is rebuilt each run: a rerun gives the same tables, a change to the plan applies to all history, and at this size it takes seconds. Ticks are the opposite case. They are large and a finished trade date never changes, so one-second bars are built only for the trade dates a newly loaded file touches. Changes when fill history is large: the book would be extended per account from its last flat point, since a position never reaches back past one.

**Each step is saved as a table before the next reads it.**
An earlier project of mine ran Spark out of memory planning one long chain of expressions over a tiny dataset. Saving between steps keeps every plan short, and leaves `silver.book` and `silver.positions` there to inspect when a number looks wrong.

**Batch, with a ledger, not a stream.**
An export is a snapshot someone makes by hand, and it overlaps the last one. There is no continuous arrival to follow. Changes if fills come from an API or a message feed: the book is already written as a running aggregate per account, which is the shape a stateful stream needs.

**The report is one HTML page with no libraries.**
It has to open from a file on a laptop and inside a Databricks notebook, with nothing fetched. The charts are SVG drawn in Python. Each is drawn twice, for a wide page and a narrow one, because SVG text scales with its drawing and one size cannot suit both. Every chart has its table underneath, and hover read-outs also work from the keyboard.

**Colour means one thing.**
Blue is a gain and red is a loss, and every bar also carries its signed amount, so nothing depends on colour alone. The two colours were run through a palette validator for colour-blind separation, lightness and contrast: light mode `#257de0` and `#ec4647` on white (worst colour-blind separation 23.1, contrast at least 3:1), dark mode `#338ced` and `#eb6263` on `#191919` (20.7). Text is never coloured by the data.

**Timestamps are formatted by Spark before they reach Python.**
A timestamp collected into Python arrives in the machine's own time zone, not the session's. The first run of the two reports differed on exactly one line for that reason. Anything printed is formatted inside Spark.

**Ticks are appended, and so are bars.**
A tick has no ID and tick exports overlap, so there is nothing to merge on. Each file's ticks are rolled up to seconds on their own, and for each second the file with the most prints supplies it: a file cut off in the middle of a second loses that second to the complete file. A rebuild of a trade date appends a new build of its bars, `ops.market_builds` records it, and readers take the newest build. No table is updated in place, so the same code runs on any table format, a run that fails before it records its build leaves the last good build in use, and every earlier build can still be read. Changes if storage matters more than history: old builds would be deleted on a schedule.

**Ticks are rolled up to one second, and the analysis works in seconds.**
Fill times in the exports have whole seconds, so nothing finer can be lined up with a fill. One second keeps the high, low, first, last, volume and number of prints. The cost is stated wherever it bites: the replay cannot tell which of a target and a stop came first inside one second and counts that as the stop, and a fill is judged against the second it is in and two seconds either side.

**The market checks the fills' clock.**
Fill times are local wall-clock times with no zone. Tick times are UTC. Nothing in the fills export can show that the time zone setting is wrong, but the ticks can: with the wrong zone, fills sit at prices the market was not trading at that second. The share of fills inside the market's range must be at least 95%, and a test sets the wrong zone to see it fail. This is also the only check on the exports' times that does not come from the exports.

**Time-range joins are turned into equality joins.**
Excursions, the replay and the fill check all ask for the bars between two times. Written as a range condition, that compares every position with every bar. Each position is expanded into the minutes it spans, joined on contract and minute, then narrowed to the exact seconds. Changes if positions were held for days: the unit would be the hour or the trade date.

**The small side of a join is broadcast, and the big side is read by trade date.**
Fills, positions and decisions are thousands of rows. Bars are millions. Left to itself the engine sorts and shuffles both sides of a join, or broadcasts the wrong one. So every join to the bars goes through one function. It works out which trade dates the small side touches and filters the bars to that list, which the scan turns into a partition filter. It then broadcasts the small side, so each bar is looked up in a hash table as it is read. A position that meets no bar is put back afterwards with a left join between two small frames. `tests/test_plans.py` reads the physical plan and fails if either property is lost. Changes if the small side stops being small, such as every account of a firm at once: the hint comes off and the join is a sort-merge on contract, trade date and minute.

**The replay scans once and answers every pair.**
For each entry, one pass over the seconds after it records the first second the market reached each target distance and each stop distance. A pair of target and stop is then the earlier of two times. Adding a target or a stop to the grid adds a column, not a pass. The fill rule (the market must trade through the target, or only touch it) and the horizon are settings.

**Entry conditions use only minutes that had finished before the entry.**
Trend and volatility rank are computed from one-minute bars and read from the last complete minute before the entry, so nothing that happened after the decision can leak into it. A test builds the features again from bars cut off at a time of day and checks that no minute before the cut changes. They are stand-ins for chart indicators and the report says so: they are not the indicators a trader looks at, and they are not meant to be.

**Win rates carry an interval.**
A win rate from 30 trades and one from 300 should not look equally certain. Every breakdown row has a 95% Wilson interval, chosen over the usual plus-or-minus because it stays inside 0 and 100% and behaves with few trades.

**Day rules are replayed on the real order of decisions. Chance is a separate question.**
"Stop after two losses" is applied to the decisions in the order they happened, one account taking each decision once, so a rule is judged on the days that occurred. The Monte Carlo asks something else: drawing the same decisions again with replacement, how wide is the range of outcomes. It assumes each decision is independent of the last. Both are hindsight and the report labels them that way.

**An evaluation is walked twice. Closed trades decide the status, and open profit is an estimate beside it.**
A trailing drawdown is measured from the highest balance an account has reached, and a firm may count open profit in that high. A trade that was well ahead and closed flat then leaves the threshold higher than any closed-trade figure shows. So each account's balance is walked trade by trade twice. The first walk uses closed results, which are facts, and it alone decides whether an account is open, passed or failed: a day that closes at or above the target once enough days are traded is a pass, and a balance that closed a trade the whole drawdown below its high first is a failure. The second walk adds each trade's best and worst point from the tick data, valued at the whole position, and is reported for an account whose every trade has market data. It gives the room there is now and the closest the account came to its threshold.

The first version let the second walk decide the status. That was wrong. The estimate is built from one-second bars, a whole-position valuation and a guess at how a firm marks an open trade. It can put a balance past a threshold for part of one second when the account's own record shows it open, and the account's own record is the one that counts. An estimate cannot be trusted to within a few percent of a drawdown, so it no longer decides anything. It is shown as what it is: how close the tape says the account came, with the words "an estimate" beside it when it crosses the line. Changes with the firm's own record of the threshold through time: that would replace the estimate.

**Random draws are a hash, so two engines can be compared.**
A random number generator in Spark and one in Python will never agree. The decision a path draws at a step is `md5(seed:path:step)` taken modulo the number of decisions. Both sides compute it, and the two must print the same figures.

**The breakdowns and the facts are SQL views.**
`sql/` holds them as plain files with placeholders for the schema names. The Python builds tables; the SQL shapes them for reading. The report reads the views, so the comparison with plain Python tests the SQL. Anyone with the catalog can query `marts.fact_decision` without reading any Python.

**What is asked of the result is SQL. What builds the result is PySpark.**
Keeping the book and joining it to the market are long chains of steps that share helpers and settings, and they are tested function by function, so they are PySpark. Rolling form, stretches below a high, hold-time quartiles and every breakdown are questions asked of finished tables, and they are SQL views: anyone with the catalog can read them, change them, or point a dashboard at them. The report reads the views, and plain Python computes each figure again, so a mistake in a view shows up as a report line that differs.

**The load test generates its data with the engine it is testing.**
A hundred million prints cannot come from a Python loop on the driver. `spark.range` makes one row a print on the executors, a hash of the row number decides each step, and a running total inside each trade date turns the steps into a random walk. The same seed gives the same tape on any cluster. The load test runs the daily job's own functions on it, in schemas of its own, and refuses to run anywhere that real exports live.

**Checks have a severity and a history.**
A rejected tick line should be seen, not stop the run. A trade that differs from NinjaTrader with no known cause should stop it. Each check is `fail` or `warn`, each result is pass, fail or not checked, and every run's results are appended to `ops.check_history`. Only a failed `fail` check stops the run.

**Four tasks, two of them side by side.**
Fills and ticks do not depend on each other, so they are separate tasks the job runs at once. The analysis waits for both. The report task runs the second calculation last, so a difference between the two is the last thing that can fail a run.

**Why Spark at all.**
One trader's fills are small, and the plain-Python script answers in a few seconds. Ticks are not small: a liquid future prints hundreds of thousands of times a day, and a year of one contract is more rows than a laptop script should scan for every question. The job is written the way the same problem is built when there are many accounts and many contracts: set-based, no per-account code, append-only sources, tables anyone can query, and a run that fails loudly. The sample is small enough that a second calculation can check all of it.
