-- Engagement KPIs for one country and period, from the metric view.
-- Parameters: country (Text, default All), date_from (Date, 2025-01-01), date_to (Date, 2025-06-30)
SELECT user_country, MEASURE(active_users) AS active_users, MEASURE(sessions) AS sessions,
  round(MEASURE(events_per_session), 2) AS events_per_session,
  round(MEASURE(search_to_booking_rate), 4) AS search_to_booking_rate
FROM gold.mv_engagement
WHERE (:country = 'All' OR user_country = :country) AND session_date BETWEEN :date_from AND :date_to
GROUP BY user_country
ORDER BY sessions DESC;
