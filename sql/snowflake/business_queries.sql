-- Snowflake variant of curated mart queries
USE DATABASE INSURANCE_LAKEHOUSE;
USE SCHEMA CURATED;

SELECT state, COUNT(*) AS claim_count, SUM(claim_amount) AS total_incurred
FROM fact_claims
GROUP BY state
ORDER BY claim_count DESC;

SELECT
  policy_type,
  SUM(claim_amount) AS incurred,
  SUM(premium_amount) AS premium,
  DIV0(SUM(claim_amount), SUM(premium_amount)) AS loss_ratio
FROM fact_claims
GROUP BY policy_type
ORDER BY loss_ratio DESC;
