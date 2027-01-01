-- How often each plan rule was broken, and each entry condition missed.

CREATE OR REPLACE VIEW ${marts}.plan_rules AS
SELECT rule, COUNT(*) AS times
FROM ${gold}.positions LATERAL VIEW EXPLODE(broken_rules) broken AS rule
GROUP BY rule;

CREATE OR REPLACE VIEW ${marts}.entry_conditions AS
SELECT breach, COUNT(*) AS times
FROM ${marts}.fact_decision LATERAL VIEW EXPLODE(condition_breaches) missed AS breach
GROUP BY breach;
