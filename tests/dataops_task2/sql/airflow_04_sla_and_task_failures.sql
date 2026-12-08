-- ======================================================================
-- 04b. Airflow SLA Misses & Failed/Retrying Task Instances
-- Nguồn: airflow_db (PostgreSQL)
-- ======================================================================

SELECT
    (sm.timestamp AT TIME ZONE 'Asia/Ho_Chi_Minh') AS event_time_vn,
    'SLA Miss' AS event_type,
    'Warning' AS severity,
    sm.dag_id,
    sm.task_id,
    (sm.execution_date AT TIME ZONE 'Asia/Ho_Chi_Minh')::text AS details
FROM sla_miss sm
WHERE sm.timestamp >= NOW() - INTERVAL '30 days'

UNION ALL

SELECT
    (ti.start_date AT TIME ZONE 'Asia/Ho_Chi_Minh') AS event_time_vn,
    'Task ' || INITCAP(ti.state) AS event_type,
    CASE WHEN ti.state = 'failed' THEN 'Critical' ELSE 'Warning' END AS severity,
    ti.dag_id,
    ti.task_id,
    'try=' || ti.try_number || ' | run_id=' || ti.run_id AS details
FROM task_instance ti
JOIN dag d ON ti.dag_id = d.dag_id
WHERE d.is_active = true
  AND ti.state IN ('failed', 'up_for_retry', 'upstream_failed')
  AND ti.start_date >= NOW() - INTERVAL '30 days'

ORDER BY event_time_vn DESC
LIMIT 50;
