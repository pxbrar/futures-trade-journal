-- The facts. One row per closed decision with everything known about it, and one row per position.
-- ${gold}, ${ops} and ${marts} are replaced with the schema names of the run (src/journal/marts.py).

CREATE OR REPLACE VIEW ${marts}.fact_decision AS
SELECT
  d.decision, d.instrument, d.root, d.contract_month, d.side,
  d.trade_date, d.opened_trade_date, d.opened_utc, d.opened_local, d.closed_utc, d.session, d.half_hour, d.number_in_day,
  d.accounts, d.contracts, d.gross, d.commission, d.net, d.ticks,
  d.leader_account, d.leader_first_execution_id, d.leader_avg_entry, d.leader_net, d.leader_ticks,
  d.exit_kind, d.after, d.seconds_held, d.entry_spread_ticks, d.broken_rules,
  c.trend, c.alignment, c.volatility_rank, c.volatility_band, c.conditions, c.condition_breaches,
  COALESCE(x.covered, FALSE) AS has_market_data, x.mfe_ticks, x.mae_ticks
FROM ${gold}.decisions d
LEFT JOIN ${gold}.decision_context c ON c.decision = d.decision
LEFT JOIN ${gold}.excursions x ON x.account = d.leader_account AND x.first_execution_id = d.leader_first_execution_id
WHERE d.status = 'closed';

CREATE OR REPLACE VIEW ${marts}.fact_position AS
SELECT
  p.account, p.first_execution_id, p.decision, p.instrument, p.root, p.contract_month, p.side, p.status,
  p.trade_date, p.opened_trade_date, p.opened_utc, p.closed_utc, p.session, p.half_hour, p.number_in_day,
  p.contracts, p.peak_contracts, p.entry_fills, p.exit_fills, p.avg_entry, p.avg_exit, p.ticks, p.gross, p.commission, p.net,
  p.seconds_held, p.exit_kind, p.after, p.broken_rules,
  CONCAT(p.account, ':', p.first_execution_id) = p.decision AS is_leader,
  COALESCE(x.covered, FALSE) AS has_market_data, x.mfe_ticks, x.mae_ticks
FROM ${gold}.positions p
LEFT JOIN ${gold}.excursions x ON x.account = p.account AND x.first_execution_id = p.first_execution_id;
