-- What copying cost: each follower's entry beside its leader's.
-- worse_by_ticks is positive when the follower got a worse price than the leader did.

CREATE OR REPLACE VIEW ${marts}.copy_slippage AS
SELECT
  f.decision, f.account AS follower, l.account AS leader, f.side, f.trade_date,
  CAST(f.opened_utc AS BIGINT) - CAST(l.opened_utc AS BIGINT) AS seconds_behind,
  CASE WHEN f.side = 'Long' THEN f.avg_entry - l.avg_entry ELSE l.avg_entry - f.avg_entry END / i.tick_size AS worse_by_ticks,
  f.net - l.net AS result_difference
FROM ${marts}.fact_position f
JOIN ${marts}.fact_position l ON l.decision = f.decision AND l.is_leader
JOIN ${ops}.instruments i ON i.root = f.root
WHERE NOT f.is_leader;
