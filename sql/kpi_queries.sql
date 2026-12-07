-- Run these in Trino:  docker compose exec trino trino --catalog lake

-- Headline numbers
SELECT source, kpi, value, unit FROM gold.kpis ORDER BY source, kpi;

-- Which model won for each source
SELECT source, model, validation_pr_auc, test_pr_auc FROM gold.model_results WHERE chosen = 1;

-- Daily fraud value that was blocked, reviewed or missed (card payments)
SELECT substr(event_time, 1, 10) AS day, action, count(*) AS payments, round(sum(amount_gbp), 2) AS value_gbp
FROM gold.scored_ulb WHERE is_fraud = 1 GROUP BY 1, 2 ORDER BY 1, 2;

-- Sanctions hits for a person to check
SELECT payee_name, closest_list_name, score FROM gold.screening WHERE is_hit = 1 ORDER BY score DESC;

-- System: slowest steps and failures
SELECT step, round(avg(seconds), 1) AS avg_seconds, count_if(status = 'failed') AS failures
FROM ops.step_log GROUP BY step ORDER BY avg_seconds DESC;

-- Iceberg history: every version of the KPI table
SELECT committed_at, operation, snapshot_id FROM gold."kpis$snapshots" ORDER BY committed_at;
