-- name: runs_jobs_detail(ts_start, ts_end, source_app, tenant_id, status, cursor_id, lim)
SELECT r.event_id, r.job_ref, r.tenant_id, r.source_app,
       r.source_app_version, r.environment,
       r.timestamp_start AS run_timestamp_start,
       r.timestamp_end AS run_timestamp_end,
       j.internal_id, j.country, j.catalog_id, j.status,
       j.timestamp_start, j.timestamp_end, j.message, j.additional_info
  FROM public_cps_za_runs_jobs j
 INNER JOIN public_cps_za_runs r ON j.event_id = r.event_id
 WHERE r.timestamp_start >= :ts_start AND r.timestamp_start <= :ts_end
   AND (:source_app IS NULL OR r.source_app = :source_app)
   AND (:tenant_id IS NULL OR r.tenant_id = :tenant_id)
   AND (:status IS NULL OR j.status = :status)
   AND (CAST(:cursor_id AS bigint) IS NULL OR j.internal_id < :cursor_id)
 ORDER BY j.internal_id DESC
 LIMIT :lim;

-- name: runs_jobs_detail_aggregation_summary(ts_start, ts_end, source_app, tenant_id, status)
-- Window-wide summary aggregates for runs_jobs_detail (job-row grain).
SELECT COUNT(*) AS total_runs,
       COUNT(DISTINCT r.tenant_id) AS total_tenants,
       COUNT(DISTINCT j.catalog_id) AS total_catalogs,
       COUNT(*) FILTER (WHERE j.status = 'succeeded') AS succeeded,
       COUNT(*) FILTER (WHERE j.status = 'failed') AS failed,
       COUNT(*) FILTER (WHERE j.status = 'killed') AS killed,
       COUNT(*) FILTER (WHERE j.status = 'skipped') AS skipped,
       AVG(j.timestamp_end - j.timestamp_start)
           FILTER (WHERE j.timestamp_start IS NOT NULL AND j.timestamp_end IS NOT NULL) AS avg_duration_ms
  FROM public_cps_za_runs_jobs j
 INNER JOIN public_cps_za_runs r ON j.event_id = r.event_id
 WHERE r.timestamp_start >= :ts_start AND r.timestamp_start <= :ts_end
   AND (:source_app IS NULL OR r.source_app = :source_app)
   AND (:tenant_id IS NULL OR r.tenant_id = :tenant_id)
   AND (:status IS NULL OR j.status = :status);

-- name: runs_jobs_detail_aggregation_timeline(ts_start, ts_end, source_app, tenant_id, status, bucket)
-- UTC timeline buckets (non-empty buckets only), oldest first.
SELECT (EXTRACT(EPOCH FROM date_trunc(:bucket, to_timestamp(r.timestamp_start / 1000.0), 'UTC')) * 1000)::bigint
           AS bucket_start,
       COUNT(*) AS total,
       COUNT(*) FILTER (WHERE j.status = 'succeeded') AS succeeded,
       COUNT(*) FILTER (WHERE j.status = 'failed') AS failed,
       COUNT(*) FILTER (WHERE j.status = 'killed') AS killed,
       COUNT(*) FILTER (WHERE j.status = 'skipped') AS skipped
  FROM public_cps_za_runs_jobs j
 INNER JOIN public_cps_za_runs r ON j.event_id = r.event_id
 WHERE r.timestamp_start >= :ts_start AND r.timestamp_start <= :ts_end
   AND (:source_app IS NULL OR r.source_app = :source_app)
   AND (:tenant_id IS NULL OR r.tenant_id = :tenant_id)
   AND (:status IS NULL OR j.status = :status)
 GROUP BY bucket_start
 ORDER BY bucket_start ASC;

-- name: runs_jobs_detail_breakdowns(ts_start, ts_end, source_app, tenant_id, status)
-- Complete breakdowns at the same job-row grain as runs_jobs_detail.
SELECT GROUPING(r.tenant_id) AS is_source,
       (CASE WHEN GROUPING(r.tenant_id) = 0 THEN r.tenant_id ELSE r.source_app END) COLLATE "C" AS identifier,
       COUNT(*) AS total,
       COUNT(*) FILTER (WHERE j.status = 'succeeded') AS succeeded,
       COUNT(*) FILTER (WHERE j.status = 'failed') AS failed,
       COUNT(*) FILTER (WHERE j.status = 'killed') AS killed,
       COUNT(*) FILTER (WHERE j.status = 'skipped') AS skipped
  FROM public_cps_za_runs_jobs j
 INNER JOIN public_cps_za_runs r ON j.event_id = r.event_id
 WHERE r.timestamp_start >= :ts_start AND r.timestamp_start <= :ts_end
   AND (:source_app IS NULL OR r.source_app = :source_app)
   AND (:tenant_id IS NULL OR r.tenant_id = :tenant_id)
   AND (:status IS NULL OR j.status = :status)
 GROUP BY GROUPING SETS ((r.tenant_id), (r.source_app))
 ORDER BY is_source ASC, identifier ASC;
