-- Every way a decision can be grouped, as rows: (decision, breakdown, group).
-- Turning the grouping columns into rows means one query below measures every breakdown at once,
-- and a new breakdown is one more line here.

CREATE OR REPLACE VIEW ${marts}.decision_groups AS
          SELECT decision, 'all' AS breakdown, 'all' AS grp FROM ${marts}.fact_decision
UNION ALL SELECT decision, 'exit_kind', exit_kind FROM ${marts}.fact_decision
UNION ALL SELECT decision, 'half_hour', half_hour FROM ${marts}.fact_decision
UNION ALL SELECT decision, 'side', side FROM ${marts}.fact_decision
UNION ALL SELECT decision, 'session', session FROM ${marts}.fact_decision
UNION ALL SELECT decision, 'after', after FROM ${marts}.fact_decision
UNION ALL SELECT decision, 'trade_date', CAST(trade_date AS STRING) FROM ${marts}.fact_decision
UNION ALL SELECT decision, 'accounts', CAST(accounts AS STRING) FROM ${marts}.fact_decision
UNION ALL SELECT decision, 'number_in_day',
                 CASE number_in_day WHEN 1 THEN '1st' WHEN 2 THEN '2nd' WHEN 3 THEN '3rd' ELSE '4th or later' END FROM ${marts}.fact_decision
UNION ALL SELECT decision, 'alignment', alignment FROM ${marts}.fact_decision
UNION ALL SELECT decision, 'volatility_band', volatility_band FROM ${marts}.fact_decision
UNION ALL SELECT decision, 'conditions', conditions FROM ${marts}.fact_decision;
