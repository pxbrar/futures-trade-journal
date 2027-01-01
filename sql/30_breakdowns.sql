-- The headline numbers for every group of every breakdown.

CREATE OR REPLACE VIEW ${marts}.breakdowns AS
WITH ordered AS (
  SELECT
    g.breakdown, g.grp, f.net,
    -- A run of losses ends at any result that is not a loss. Counting the results that are not
    -- losses so far gives every run its own number.
    SUM(CASE WHEN f.net < 0 THEN 0 ELSE 1 END) OVER (
      PARTITION BY g.breakdown, g.grp ORDER BY f.opened_utc, f.decision ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS stretch
  FROM ${marts}.decision_groups g
  JOIN ${marts}.fact_decision f ON f.decision = g.decision
),
runs AS (
  SELECT breakdown, grp, MAX(length) AS longest_losing_run
  FROM (SELECT breakdown, grp, stretch, COUNT(*) AS length FROM ordered WHERE net < 0 GROUP BY breakdown, grp, stretch)
  GROUP BY breakdown, grp
),
totals AS (
  SELECT
    breakdown, grp,
    COUNT(*) AS decisions,
    SUM(CASE WHEN net > 0 THEN 1 ELSE 0 END) AS wins,
    SUM(CASE WHEN net < 0 THEN 1 ELSE 0 END) AS losses,
    SUM(net) AS net,
    MAX(CASE WHEN net > 0 THEN net END) AS largest_win,
    MIN(CASE WHEN net < 0 THEN net END) AS largest_loss,
    AVG(CASE WHEN net > 0 THEN net END) AS average_win,
    -AVG(CASE WHEN net < 0 THEN net END) AS average_loss,
    SUM(CASE WHEN net > 0 THEN net END) AS won,
    -SUM(CASE WHEN net < 0 THEN net END) AS lost
  FROM ordered
  GROUP BY breakdown, grp
),
rated AS (
  SELECT *, CAST(wins AS DOUBLE) / decisions AS p, CAST(decisions AS DOUBLE) AS n, 1.959963984540054 AS z FROM totals
)
SELECT
  r.breakdown, r.grp, r.decisions, r.wins, r.losses, r.decisions - r.wins - r.losses AS flat,
  r.net, r.largest_win, r.largest_loss, r.average_win, r.average_loss,
  CAST(r.wins AS DECIMAL(18, 0)) / r.decisions AS win_rate,
  r.net / r.decisions AS expectancy,
  r.average_win / r.average_loss AS payoff,
  r.won / r.lost AS profit_factor,
  r.average_loss / (r.average_win + r.average_loss) AS breakeven_win_rate,
  -- The 95% Wilson interval: the range the true win rate plausibly lies in, given this few decisions.
  (r.p + r.z * r.z / (2 * r.n)) / (1 + r.z * r.z / r.n)
    - r.z * SQRT(r.p * (1 - r.p) / r.n + r.z * r.z / (4 * r.n * r.n)) / (1 + r.z * r.z / r.n) AS win_rate_low,
  (r.p + r.z * r.z / (2 * r.n)) / (1 + r.z * r.z / r.n)
    + r.z * SQRT(r.p * (1 - r.p) / r.n + r.z * r.z / (4 * r.n * r.n)) / (1 + r.z * r.z / r.n) AS win_rate_high,
  COALESCE(u.longest_losing_run, 0) AS longest_losing_run
FROM rated r
LEFT JOIN runs u ON u.breakdown = r.breakdown AND u.grp = r.grp;

CREATE OR REPLACE VIEW ${marts}.headline AS
SELECT * FROM ${marts}.breakdowns WHERE breakdown = 'all';
