-- ======================================================================
-- 01b. Pipeline Execution Daily Trend (Từ Airflow dag_run)
-- Nguồn: airflow_db (PostgreSQL)
-- ======================================================================

SELECT
    DATE(dr.start_date AT TIME ZONE 'Asia/Ho_Chi_Minh') AS run_date,
    COUNT(*) AS total_runs,
    COUNT(*) FILTER (WHERE dr.state = 'success') AS success_count,
    COUNT(*) FILTER (WHERE dr.state = 'failed') AS failed_count,
    COUNT(*) FILTER (WHERE dr.state = 'running') AS running_count,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE dr.state = 'success') / NULLIF(COUNT(*), 0),
        1
    ) AS success_rate_pct,
    ROUND(AVG(EXTRACT(EPOCH FROM (dr.end_date - dr.start_date)))::numeric, 2) AS avg_duration_sec
FROM dag_run dr
JOIN dag d ON dr.dag_id = d.dag_id
WHERE d.is_active = true
  AND dr.start_date >= NOW() - INTERVAL '30 days'
GROUP BY DATE(dr.start_date AT TIME ZONE 'Asia/Ho_Chi_Minh')
ORDER BY run_date ASC;
