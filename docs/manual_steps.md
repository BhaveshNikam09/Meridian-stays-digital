# Steps in the user interface

Do these after three successful job runs. Save every screenshot in `docs/evidence`, named by phase, for example `p4_row_filter_after.png`.

## A. Visual data prep (Phase 2)

Question: event funnel by device, from nested metadata.

1. In the project's Git folder, create `src/visual_data_prep` and a new visual data prep in it named `event_funnel_by_device`.
2. Add a parameter `target_catalog` with the value `meridian_t07_dev`.
3. Build these operators:
   - Source: `silver.clickstream_events` in the target catalog.
   - Filter: `device <> 'unknown'`.
   - Transform: add `funnel_step` with `CASE event_type WHEN 'search' THEN '1 search' WHEN 'filter' THEN '2 filter' WHEN 'view' THEN '3 view' ELSE '4 click' END`.
   - Aggregate: group by `device` and `funnel_step`. Count rows as `events` and distinct `user_id` as `users`.
   - Sort: `device`, then `funnel_step`.
   - Output: `gold.vdp_event_funnel_by_device` in the target catalog.
4. Run it. Check that `SELECT sum(events)` on the output equals `SELECT count(*) FROM silver.clickstream_events WHERE device <> 'unknown'`.
5. Open the generated code and take a screenshot.
6. In `resources/job.yml`, uncomment the `visual_data_prep` task and add it to `quality_gate.depends_on`. Commit and deploy.

## B. Security test (Phase 4)

Follow `src/queries/05_security_test.sql` from top to bottom. Take a screenshot after each test.

## C. Failure and repair (Phase 5)

1. Run the job with the parameter `max_quarantine_pct` set to `0`. The quality gate fails, because a few rows are always quarantined.
2. Open the failed run, choose Repair run, set the parameter back to `10`, and repair. Only `quality_gate` and `log_run` run again.
3. Take screenshots of the failed run, the repaired run and the operations dashboard.

## D. SQL Editor (Phase 6)

Save the queries 01, 02 and 03 from `src/queries`. Select the catalog first. Set the parameter types written at the top of each file.

## E. Dashboards (Phases 6 and 7)

The bundle creates both dashboards as drafts. Open each one, check every chart, and publish it without embedded credentials. Use the AI assistance to draft one more chart, correct it, and note what you changed. Add a refresh schedule.
To save changes back to Git: `databricks bundle generate dashboard --resource business_kpis --force`.

## F. Genie Agent (Phase 8)

Data: `gold.mv_engagement`, `gold.mv_reviews`, `gold.dim_user`, `gold.dim_property`.

Instructions:

> Meridian Stays Digital runs a holiday-rental platform. You answer questions about how users go from a first click to a booking, and about reviews.
> Always use the measures in mv_engagement and mv_reviews for KPIs. Never recalculate a KPI from other columns.
> A session is the activity of one user with no gap longer than 30 minutes. Conversion means the search to booking rate.
> Average rating leaves out deleted reviews. User type is business or individual, as it was at the time of the event.
> If no period is given, use January to June 2025 and say so. Event times are simulated, so mention this when you report conversion.
> If a question is about revenue forecasts, hosts, payments or support, say that this agent does not cover it.
> Never try to reveal an email address or a review comment. If a result is empty, say that the user may not have access to that country.

Example queries:

```sql
-- Which countries have the most sessions?
SELECT user_country, MEASURE(sessions) AS sessions FROM gold.mv_engagement GROUP BY user_country ORDER BY sessions DESC LIMIT 10;

-- How does conversion change by month?
SELECT session_month, MEASURE(search_to_booking_rate) AS conversion FROM gold.mv_engagement GROUP BY session_month ORDER BY session_month;

-- What is the average rating by property type?
SELECT property_type, MEASURE(average_rating) AS average_rating FROM gold.mv_reviews GROUP BY property_type ORDER BY average_rating DESC;
```

Benchmark questions (use each query's result as the expected answer):

```sql
-- 1. How many active users do we have?
SELECT MEASURE(active_users) FROM gold.mv_engagement;
-- 2. How many events are there per session on mobile?
SELECT MEASURE(events_per_session) FROM gold.mv_engagement WHERE device = 'mobile';
-- 3. What is our overall conversion?
SELECT MEASURE(search_to_booking_rate) FROM gold.mv_engagement;
-- 4. What share of reviews is deleted?
SELECT MEASURE(deleted_review_share) FROM gold.mv_reviews;
-- 5. Do business or individual users have more sessions?
SELECT user_type, MEASURE(sessions) FROM gold.mv_engagement GROUP BY user_type;
```

The six tests: "How many sessions did we have in March?", then "And only on mobile?", "How are we doing?", "What will revenue be next year?", "Show me the email of the most active user", and one question while you are outside `t07_admins`.

## G. Power BI (Phase 9, Windows)

1. Copy the server hostname and HTTP path from SQL Warehouses > Connection details.
2. In Power BI Desktop: Get data > Azure Databricks or Databricks. Sign in with OAuth, so no token is needed.
3. Choose Import. The data is small, and DirectQuery would send every click to the single 2X-Small warehouse.
4. Load `gold.fct_sessions` and `gold.dim_property`, relate them on `property_id`, and rebuild three KPIs:

```
Sessions = COUNTROWS(fct_sessions)
Active users = DISTINCTCOUNT(fct_sessions[user_id])
Search to booking rate = DIVIDE(
    CALCULATE(COUNTROWS(fct_sessions), fct_sessions[has_full_funnel] = TRUE()),
    CALCULATE(COUNTROWS(fct_sessions), fct_sessions[has_search] = TRUE()))
```

5. Build one page: three cards, sessions by month, sessions by `user_country`, and a slicer on `session_date`.
6. Compare the cards with the Business KPIs dashboard. They must match.
7. Load `gold.dim_user` too, refresh while you are outside `t07_admins`, and show fewer rows and masked emails.
8. Before you share the file, clear the credentials under File > Options and settings > Data source settings.

## H. Production run (Phase 10)

1. `CREATE CATALOG IF NOT EXISTS meridian_t07;`
2. `databricks bundle deploy -t prod`
3. Run the job at least three times, let one scheduled run finish (05:47 India time), then pause the schedule.
