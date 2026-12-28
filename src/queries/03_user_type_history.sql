-- Users whose type changed, with every version. Proves SCD Type 2 and the point-in-time join.
-- Parameters: min_versions (Integer, default 3), changed_after (Date, default 2025-01-01)
SELECT d.user_id, d.version_no, d.user_type, d.valid_from, d.valid_to, count(s.session_key) AS sessions_in_this_version
FROM gold.dim_user d
LEFT JOIN gold.fct_sessions s ON s.user_version_key = d.user_version_key
WHERE d.user_id IN (SELECT user_id FROM gold.dim_user GROUP BY user_id
                    HAVING count(*) >= :min_versions AND max(valid_from) >= :changed_after)
GROUP BY ALL
ORDER BY d.user_id, d.version_no;
