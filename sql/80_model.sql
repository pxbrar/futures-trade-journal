-- The dimensions the facts join to, and how many rows each layer holds.
-- fact_decision and fact_position carry trade_date, root and account, so these are a star around them.

CREATE OR REPLACE VIEW ${marts}.dim_date AS
WITH dates AS (
  SELECT trade_date FROM ${gold}.positions WHERE trade_date IS NOT NULL
  UNION
  SELECT opened_trade_date FROM ${gold}.positions
)
SELECT
  trade_date,
  DENSE_RANK() OVER (ORDER BY trade_date) AS trading_day,
  YEAR(trade_date) AS year, MONTH(trade_date) AS month, WEEKOFYEAR(trade_date) AS iso_week,
  DATE_FORMAT(trade_date, 'EEEE') AS weekday,
  WEEKDAY(trade_date) + 1 AS weekday_number   -- Monday is 1
FROM dates;

CREATE OR REPLACE VIEW ${marts}.dim_instrument AS
SELECT
  p.root, p.instrument, p.contract_month, i.name, i.tick_size, i.point_value, i.tick_size * i.point_value AS tick_value
FROM (SELECT DISTINCT root, instrument, contract_month FROM ${gold}.positions) p
LEFT JOIN ${ops}.instruments i ON i.root = p.root;

-- Accounts are shown by their last four characters everywhere a person reads them.
CREATE OR REPLACE VIEW ${marts}.dim_account AS
SELECT
  s.account, CONCAT('…', RIGHT(s.account, 4)) AS shown_as, s.status AS against_ninjatrader, s.counted,
  a.positions, a.days AS trade_dates, a.net
FROM ${ops}.account_status s
LEFT JOIN ${gold}.accounts a ON a.account = s.account;

-- Row counts from the files to the decisions: where rows are added, merged or set aside.
CREATE OR REPLACE VIEW ${marts}.lineage AS
          SELECT 1 AS step, 'files in the ledger' AS layer, COUNT(*) AS row_count FROM ${ops}.files
UNION ALL SELECT 2, 'export rows kept as they arrived', COUNT(*) FROM ${bronze}.export_rows
UNION ALL SELECT 3, 'fills, newest version of each', COUNT(*) FROM ${silver}.fills
UNION ALL SELECT 4, 'fills that pass every rule', COUNT(*) FROM ${silver}.fills WHERE SIZE(failed_rules) = 0
UNION ALL SELECT 5, 'lots', COUNT(*) FROM ${gold}.lots
UNION ALL SELECT 6, 'positions in counted accounts', COUNT(*) FROM ${gold}.positions
UNION ALL SELECT 7, 'decisions', COUNT(*) FROM ${gold}.decisions
UNION ALL SELECT 8, 'decisions closed', COUNT(*) FROM ${marts}.fact_decision
UNION ALL SELECT 9, 'ticks', COUNT(*) FROM ${silver}.ticks
UNION ALL SELECT 10, 'one-second bars, every build', COUNT(*) FROM ${silver}.bars_1s;
