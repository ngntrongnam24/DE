-- ======================================================================
-- 01. Pipeline Monitoring (Trực tiếp từ Airflow Metadata DB: dag + dag_run)
-- Nguồn: airflow_db (PostgreSQL)
-- ======================================================================

WITH latest_run AS (
    SELECT
        dag_id,
        run_id,
        state,
        run_type,
        start_date,
        end_date,
        EXTRACT(EPOCH FROM (COALESCE(end_date, NOW()) - start_date)) AS duration_sec,
        ROW_NUMBER() OVER (PARTITION BY dag_id ORDER BY start_date DESC) AS rn
    FROM dag_run
),
dag_stats AS (
    SELECT
        dag_id,
        COUNT(*) AS total_runs,
        COUNT(*) FILTER (WHERE state = 'success') AS success_runs,
        COUNT(*) FILTER (WHERE state = 'failed') AS failed_runs,
        ROUND(AVG(EXTRACT(EPOCH FROM (end_date - start_date)))::numeric, 2) AS avg_duration_sec
    FROM dag_run
    WHERE end_date IS NOT NULL
      AND start_date >= NOW() - INTERVAL '30 days'
    GROUP BY dag_id
)
SELECT
    d.dag_id,
    d.is_paused,
    d.schedule_interval,
    d.timetable_description,
    lr.state AS latest_state,
    CASE
        WHEN lr.state = 'running' THEN 'Running'
        WHEN lr.state = 'failed' THEN 'Failed'
        WHEN d.is_paused = false AND d.next_dagrun IS NOT NULL AND d.next_dagrun < NOW() - INTERVAL '1 hour' THEN 'Delayed'
        WHEN lr.state = 'success' THEN 'Success'
        ELSE COALESCE(INITCAP(lr.state), 'Never Run')
    END AS pipeline_state,
    ROUND(lr.duration_sec::numeric, 2) AS last_duration_sec,
    COALESCE(ds.avg_duration_sec, 0) AS avg_duration_sec,
    COALESCE(ds.total_runs, 0) AS total_runs_30d,
    COALESCE(ds.success_runs, 0) AS success_runs_30d,
    COALESCE(ds.failed_runs, 0) AS failed_runs_30d,
    (lr.start_date AT TIME ZONE 'Asia/Ho_Chi_Minh') AS last_run_vn,
    (d.next_dagrun AT TIME ZONE 'Asia/Ho_Chi_Minh') AS next_scheduled_vn
FROM dag d
LEFT JOIN latest_run lr ON d.dag_id = lr.dag_id AND lr.rn = 1
LEFT JOIN dag_stats ds ON d.dag_id = ds.dag_id
WHERE d.is_active = true
ORDER BY
    CASE
        WHEN lr.state = 'running' THEN 1
        WHEN lr.state = 'failed' THEN 2
        ELSE 3
    END,
    d.dag_id;
