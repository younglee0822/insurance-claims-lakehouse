-- Athena / PrestoSQL business queries against curated lakehouse tables
-- Database: insurance_claims_db

-- 1) Claim count by state
SELECT
  state,
  COUNT(*) AS claim_count,
  ROUND(SUM(claim_amount), 2) AS total_incurred
FROM fact_claims
WHERE year >= 2024
GROUP BY state
ORDER BY claim_count DESC;

-- 2) Loss ratio proxy by policy type (claims / premium)
SELECT
  policy_type,
  COUNT(*) AS claims,
  ROUND(SUM(claim_amount), 2) AS incurred,
  ROUND(SUM(premium_amount), 2) AS premium,
  ROUND(SUM(claim_amount) / NULLIF(SUM(premium_amount), 0), 4) AS loss_ratio
FROM fact_claims
GROUP BY policy_type
ORDER BY loss_ratio DESC;

-- 3) Late-reported claims (reported > 14 days after loss)
SELECT
  claim_id,
  policy_id,
  loss_date,
  reported_ts,
  date_diff('day', loss_date, date(reported_ts)) AS report_lag_days,
  claim_amount
FROM fact_claims
WHERE date_diff('day', loss_date, date(reported_ts)) > 14
ORDER BY report_lag_days DESC
LIMIT 50;

-- 4) Paid vs incurred by month
SELECT
  year,
  month,
  ROUND(SUM(claim_amount), 2) AS incurred,
  ROUND(SUM(total_paid), 2) AS paid,
  ROUND(SUM(total_paid) / NULLIF(SUM(claim_amount), 0), 4) AS paid_ratio
FROM fact_claims
GROUP BY year, month
ORDER BY year, month;
