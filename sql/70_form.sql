-- Recent form, falls from a high, and time in a trade. All three read the running result in ${marts}.equity.
-- ${window} is the number of decisions in the rolling window (config/analysis.yml, form.window) and
-- ${window_before} is one less: the rows before the current one that the window reaches back over.

-- The last N decisions, ending at every decision.
CREATE OR REPLACE VIEW ${marts}.rolling AS
SELECT
  number, decision, trade_date, net, total,
  COUNT(*) OVER w AS in_window,
  COUNT(*) FILTER (WHERE net > 0) OVER w AS wins_in_window,
  SUM(net) OVER w AS net_in_window
FROM ${marts}.equity
WINDOW w AS (ORDER BY number ROWS BETWEEN ${window_before} PRECEDING AND CURRENT ROW);

-- One row: the window that ends at the latest decision, and the best and the worst full window there has been.
-- QUALIFY keeps the one row each ranking asks for. Ties go to the earlier window.
CREATE OR REPLACE VIEW ${marts}.form AS
WITH latest AS (
  SELECT * FROM ${marts}.rolling QUALIFY number = MAX(number) OVER ()
),
full_windows AS (
  SELECT * FROM ${marts}.rolling WHERE in_window = ${window}
),
best AS (
  SELECT number, net_in_window FROM full_windows QUALIFY ROW_NUMBER() OVER (ORDER BY net_in_window DESC, number) = 1
),
worst AS (
  SELECT number, net_in_window FROM full_windows QUALIFY ROW_NUMBER() OVER (ORDER BY net_in_window, number) = 1
)
SELECT
  ${window} AS window_size,
  l.in_window AS last_decisions, l.wins_in_window AS last_wins, l.net_in_window AS last_net,
  b.net_in_window AS best_net, b.number AS best_ended_at,
  w.net_in_window AS worst_net, w.number AS worst_ended_at
FROM latest l
LEFT JOIN best b ON TRUE
LEFT JOIN worst w ON TRUE;

-- Every stretch spent below a high. A decision that is back at the high ends the stretch before it, so counting
-- the decisions at a high so far gives each stretch its own number (gaps and islands).
CREATE OR REPLACE VIEW ${marts}.drawdowns AS
WITH marked AS (
  SELECT
    number, total, fall_from_high,
    COUNT(*) FILTER (WHERE fall_from_high = 0) OVER (ORDER BY number ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS stretch,
    MAX(number) OVER () AS latest
  FROM ${marts}.equity
),
stretches AS (
  SELECT
    stretch,
    MIN(number) AS first_below,
    MAX(number) AS last_below,
    COUNT(*) AS decisions_below,
    MAX(fall_from_high) AS depth,
    -- the decision at the lowest point, the earliest if the low was reached twice
    MAX_BY(number, STRUCT(fall_from_high, -number)) AS lowest_at,
    MAX(number) < MAX(latest) AS recovered
  FROM marked
  WHERE fall_from_high > 0
  GROUP BY stretch
)
SELECT
  ROW_NUMBER() OVER (ORDER BY depth DESC, first_below) AS deepest_rank,
  ROW_NUMBER() OVER (ORDER BY decisions_below DESC, first_below) AS longest_rank,
  first_below, lowest_at, last_below, decisions_below, depth, recovered
FROM stretches;

-- How long winners and losers were held. PERCENTILE is exact and interpolates between the two middle values.
CREATE OR REPLACE VIEW ${marts}.hold_times AS
SELECT
  CASE WHEN net > 0 THEN 'won' WHEN net < 0 THEN 'lost' ELSE 'flat' END AS outcome,
  COUNT(*) AS decisions,
  PERCENTILE(seconds_held, 0.25) AS quarter_under,
  PERCENTILE(seconds_held, 0.5) AS half_under,
  PERCENTILE(seconds_held, 0.75) AS three_quarters_under,
  MAX(seconds_held) AS longest
FROM ${marts}.fact_decision
GROUP BY ALL;
