-- Evidence for the review. Run USE CATALOG meridian_t14_dev; first (or meridian_t14 for prod).

-- Phase 1: each update read only the new files
SELECT _batch_no, count(*) AS row_count, count(DISTINCT _source_file) AS files, min(_ingested_at) AS ingested_at
FROM bronze.clickstream GROUP BY _batch_no ORDER BY _batch_no;

-- Phase 1: Delta history and time travel
DESCRIBE HISTORY bronze.clickstream;
SELECT 'version 1' AS version, count(*) AS row_count FROM bronze.clickstream VERSION AS OF 1
UNION ALL SELECT 'current', count(*) FROM bronze.clickstream;

-- Phase 2: Bronze = Silver + quarantine
SELECT (SELECT count(*) FROM bronze.clickstream) AS bronze_rows,
       (SELECT count(*) FROM silver.clickstream_events) AS silver_rows,
       (SELECT count(*) FROM ops.quarantine WHERE entity = 'clickstream') AS quarantined_rows;
SELECT entity, explode(reasons) AS reason, count(*) AS row_count FROM ops.quarantine GROUP BY ALL ORDER BY ALL;

-- Phase 2: users with three versions
SELECT user_id, user_type, __START_AT, __END_AT FROM silver.users
WHERE user_id IN (SELECT user_id FROM silver.users GROUP BY user_id HAVING count(*) = 3 LIMIT 5)
ORDER BY user_id, __START_AT;

-- Challenge 1: no gap inside a session is longer than 30 minutes (must return 0)
SELECT count(*) AS long_gaps_inside_sessions FROM (
  SELECT event_at, lag(event_at) OVER (PARTITION BY session_key ORDER BY event_no) AS previous_at
  FROM silver.sessionised_events)
WHERE timestampdiff(SECOND, previous_at, event_at) > 1800;

-- Challenge 2: missing keys became 'unknown' and new keys were kept
SELECT device, count(*) AS events, count_if(map_contains_key(metadata_extra, 'app_version')) AS with_new_key
FROM silver.clickstream_events GROUP BY device;

-- Challenge 3: each booking is credited at most once (credited must not exceed total)
SELECT (SELECT sum(attributed_booking_count) FROM gold.fct_sessions) AS credited_bookings,
       (SELECT count(*) FROM silver.bookings) AS all_bookings;

-- Phase 7: try the system tables again later, because they can take hours to fill
SELECT 'job_run_timeline' AS source, count(*) AS row_count FROM system.lakeflow.job_run_timeline
UNION ALL SELECT 'pipeline_update_timeline', count(*) FROM system.lakeflow.pipeline_update_timeline
UNION ALL SELECT 'billing.usage', count(*) FROM system.billing.usage
UNION ALL SELECT 'query.history', count(*) FROM system.query.history;
