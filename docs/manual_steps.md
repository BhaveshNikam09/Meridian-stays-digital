# Steps in the user interface

Do these after three successful job runs. Save every screenshot in `docs/evidence`, named by phase, for example `p4_row_filter_after.png`.

## A. Visual data prep (Phase 2)

Question: event funnel by device, from nested metadata.

1. Push your latest work, then pull it in the Databricks Git folder. In that Git folder, create `src/visual_data_prep` and a new visual data prep in it named `event_funnel_by_device`.
2. Open Parameters and add `catalog` with the value `meridian_t14_dev`. The name must be exactly `catalog`, because the job passes a parameter with that name.
3. Build these operators:
   - Source: use a parameter expression for the table: `:catalog || '.silver.clickstream_events'`
   - Filter: `device <> 'unknown'`
   - Transform: add `funnel_step` with `CASE event_type WHEN 'search' THEN '1 search' WHEN 'filter' THEN '2 filter' WHEN 'view' THEN '3 view' ELSE '4 click' END`
   - Aggregate: group by `device` and `funnel_step`. Count rows as `events` and distinct `user_id` as `users`.
   - Sort: `device`, then `funnel_step`
   - Output: catalog `:catalog`, schema `gold`, table `vdp_event_funnel_by_device`, write mode overwrite
4. Run it. Both numbers must match:

```sql
SELECT (SELECT sum(events) FROM meridian_t14_dev.gold.vdp_event_funnel_by_device) AS prep_events,
       (SELECT count(*) FROM meridian_t14_dev.silver.clickstream_events WHERE device <> 'unknown') AS silver_events;
```

5. Take screenshots of the canvas, the generated code and the output table.
6. Commit and push from the Git folder. On your computer run `git pull`, and check that `src/visual_data_prep/event_funnel_by_device.designer.ipynb` is there.
7. Copy `later/job.yml` over `resources/job.yml`. It adds the `visual_data_prep` task. Deploy and run the job.

## B. Security test (Phase 4)

Follow `src/queries/05_security_test.sql` from top to bottom. Take a screenshot after each test.

## C. Failure and repair (Phase 5)

1. Run the job with the parameter `max_quarantine_pct` set to `0`. The quality gate fails, because a few rows are always quarantined.
2. Open the failed run, choose Repair run, set the parameter back to `10`, and repair. Only `quality_gate` and `log_run` run again.
3. Take screenshots of the failed run, the repaired run and the operations dashboard.

## D. SQL Editor (Phase 6)

Save the queries 01, 02 and 03 from `src/queries`. Select the catalog first. Set the parameter types written at the top of each file.

## E. Databricks AI/BI dashboards (Phases 6 and 7)

1. `databricks bundle deploy` creates both dashboards from `resources/dashboards.yml`.
2. Open each one and check every chart. Correct anything that does not display.
3. Business KPIs: use the AI assistance to draft one more chart, correct it, and note what you changed.
4. Publish both without embedded credentials. Add a refresh schedule to Business KPIs, and pause it after your demo.
5. Leave `t14_admins`, open Business KPIs as a restricted user, and take a screenshot. Rejoin the group.
6. Save your changes to Git: `databricks bundle generate dashboard --resource business_kpis --force`, and the same for `operations`.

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

The six tests: "How many sessions did we have in March?", then "And only on mobile?", "How are we doing?", "What will revenue be next year?", "Show me the email of the most active user", and one question while you are outside `t14_admins`.

## G. Power BI dashboard (Phases 6, 7 and 9, Windows)

Do this after at least one successful job run, because the report reads the Gold and ops tables.

1. In Databricks, open SQL Warehouses > your warehouse > Connection details. Copy the server hostname and the HTTP path.
2. Open `powerbi/MeridianDashboard.pbip` in Power BI Desktop. If Desktop does not accept the format, turn on the Power BI Project, TMDL and PBIR options under File > Options and settings > Options > Preview features, then restart.
3. Choose Home > Transform data > Edit parameters. Fill in `HttpPath`. `CatalogName` is `meridian_t14_dev`. Use `meridian_t14` after the production deploy.
4. Refresh. Sign in with your Databricks account (OAuth), so no token is needed.
5. Check these numbers against Databricks. They must match:

```sql
SELECT MEASURE(active_users), MEASURE(sessions), MEASURE(events_per_session), MEASURE(search_to_booking_rate) FROM gold.mv_engagement;
SELECT MEASURE(average_rating), MEASURE(deleted_review_share) FROM gold.mv_reviews;
```

6. Security evidence: leave `t14_admins`, add two countries with `src/queries/05_security_test.sql`, and refresh. The country chart must show only those two, and the email column in Table view > dim_user must be masked. Rejoin the group and refresh again.
7. Import is used because the data is small, and DirectQuery would send every click to the single 2X-Small warehouse.
8. Save as a .pbix file if the trainer wants one. Before sharing, clear the credentials under File > Options and settings > Data source settings.

## H. Production run (Phase 10)

1. `CREATE CATALOG IF NOT EXISTS meridian_t14;`
2. `databricks bundle deploy -t prod`
3. Run the job at least three times, let one scheduled run finish (05:47 India time), then pause the schedule.
