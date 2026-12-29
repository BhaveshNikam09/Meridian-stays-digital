# Build the two report pages by hand

Use this only if the pages Business KPIs and Operations do not appear after the data has loaded.
The tables, relationships and measures are already in the file, so you only place visuals. Measures are in the Key Measures table.

## Page: Business KPIs

Text box at the top: Meridian Stays Digital: from first click to booking / Event times are simulated, so conversion shows that the logic works, not how real customers behave.

1. Slicer: Date
   - Field: Date[Date]
   - Style: Between
2. Slicer: Country
   - Field: dim_user[user_country]
   - Style: Dropdown
3. Slicer: User type
   - Field: dim_user[user_type]
   - Style: Dropdown
4. Card: Active Users
   - Fields: Active Users
5. Card: Sessions
   - Fields: Sessions
6. Card: Events per Session
   - Fields: Events per Session
7. Card: Search to Booking Rate
   - Fields: Search to Booking Rate
8. Card: Average Rating
   - Fields: Average Rating
9. Card: Deleted Review Share
   - Fields: Deleted Review Share
10. Line chart: Sessions per month
   - X-axis: Date[Month]
   - Y-axis: Sessions
11. Line chart: Search to booking rate per month
   - X-axis: Date[Month]
   - Y-axis: Search to Booking Rate
12. Clustered column chart: Funnel rates by device
   - X-axis: fct_sessions[device]
   - Y-axis: Search to View Rate, Search to Booking Rate
13. Clustered bar chart: Sessions by country
   - Y-axis: dim_user[user_country]
   - X-axis: Sessions
   - Sort: Sessions, descending
14. Table: Detail by country and user type
   - Columns: dim_user[user_country], dim_user[user_type], Active Users, Sessions, Events per Session, Search to Booking Rate, Attributed Bookings, Average Rating
   - Sort: Sessions, descending

## Page: Operations

Text box at the top: Operations: is the platform healthy? / Sources: Jobs API, Query History API, quality gate and landing log, stored in the ops schema.

1. Card: Last Run Result
   - Fields: Last Run Result
2. Card: Failed Checks in Latest Gate
   - Fields: Failed Checks in Latest Gate
3. Card: Task Minutes in Last Run
   - Fields: Task Minutes in Last Run
4. Card: Rows Landed
   - Fields: Rows Landed
5. Card: Quarantined Rows
   - Fields: Quarantined Rows
6. Clustered bar chart: Slowest tasks (average seconds)
   - Y-axis: job_task_runs[task_key]
   - X-axis: Average Task Seconds
   - Sort: Average Task Seconds, descending
7. Clustered bar chart: Quarantined rows by entity
   - Y-axis: quarantine[entity]
   - X-axis: Quarantined Rows
   - Sort: Quarantined Rows, descending
8. Table: Rows landed per batch
   - Columns: landing_log[batch_no], landing_log[entity], Rows Landed
9. Table: Task attempts, failures and repairs included
   - Columns: job_task_runs[run_started_at], job_task_runs[task_key], job_task_runs[attempt], job_task_runs[result_state], job_task_runs[duration_seconds]
   - Sort: run_started_at, descending
10. Table: Failed quality checks
   - Columns: dq_results[checked_at], dq_results[check_name], dq_results[observed_value], dq_results[rule], Failed Check Count
   - Sort: checked_at, descending
11. Table: Slowest warehouse queries
   - Columns: query_log[query_text], query_log[status], query_log[duration_seconds]
   - Sort: duration_seconds, descending

In date axes, choose Month itself and not the date hierarchy.
