-- Phase 0 evidence: keys, missing values and date ranges of the source tables.
-- total_rows and distinct_keys must match for a column to be a real key.
SELECT 'clickstream' AS source, count(*) AS total_rows, NULL AS distinct_keys,
  count_if(user_id IS NULL) AS missing_user, count_if(property_id IS NULL) AS missing_property,
  count_if(metadata.device IS NULL OR metadata.referrer IS NULL) AS other_missing,
  CAST(min(timestamp) AS STRING) AS first_time, CAST(max(timestamp) AS STRING) AS last_time
FROM samples.wanderbricks.clickstream
UNION ALL
SELECT 'reviews', count(*), count(DISTINCT review_id), count_if(user_id IS NULL), count_if(property_id IS NULL),
  count_if(rating IS NULL OR comment IS NULL), CAST(min(created_at) AS STRING), CAST(max(created_at) AS STRING)
FROM samples.wanderbricks.reviews
UNION ALL
SELECT 'bookings', count(*), count(DISTINCT booking_id), count_if(user_id IS NULL), count_if(property_id IS NULL),
  count_if(total_amount IS NULL OR status IS NULL), CAST(min(created_at) AS STRING), CAST(max(created_at) AS STRING)
FROM samples.wanderbricks.bookings
UNION ALL
SELECT 'users', count(*), count(DISTINCT user_id), count_if(user_id IS NULL), NULL,
  count_if(email IS NULL OR country IS NULL), CAST(min(created_at) AS STRING), CAST(max(created_at) AS STRING)
FROM samples.wanderbricks.users
UNION ALL
SELECT 'properties', count(*), count(DISTINCT property_id), NULL, count_if(property_id IS NULL),
  count_if(base_price IS NULL OR property_type IS NULL), CAST(min(created_at) AS STRING), CAST(max(created_at) AS STRING)
FROM samples.wanderbricks.properties;
