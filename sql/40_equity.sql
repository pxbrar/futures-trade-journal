-- The running result, decision by decision: every account together, and one account taking each decision once.

CREATE OR REPLACE VIEW ${marts}.equity AS
WITH running AS (
  SELECT
    decision, trade_date, opened_utc, opened_local, accounts, net, leader_net,
    ROW_NUMBER() OVER (ORDER BY opened_utc, decision) AS number,
    SUM(net) OVER (ORDER BY opened_utc, decision ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS total,
    SUM(leader_net) OVER (ORDER BY opened_utc, decision ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS one_account_total
  FROM ${marts}.fact_decision
)
SELECT
  *,
  GREATEST(0, MAX(total) OVER (ORDER BY number ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)) AS high,
  GREATEST(0, MAX(total) OVER (ORDER BY number ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)) - total AS fall_from_high
FROM running;
