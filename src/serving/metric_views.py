# Databricks notebook source
# MAGIC %md
# MAGIC # Metric views
# MAGIC Every KPI is defined here once. Dashboards, SQL, the Genie Agent and Power BI all read these two views.
# MAGIC There are two because sessions and reviews are separate facts with different grains.
# MAGIC Every ratio is a ratio of sums, so it stays correct at any level of grouping.

# COMMAND ----------

dbutils.widgets.text("catalog", "meridian_t14_dev")
C = dbutils.widgets.get("catalog")

# COMMAND ----------

ENGAGEMENT = f"""
version: 1.1
source: {C}.gold.fct_sessions
comment: "Engagement KPIs for Meridian Stays Digital. One source row is one user session."
joins:
  - name: property
    source: {C}.gold.dim_property
    'on': source.property_id = property.property_id
fields:
  - name: session_month
    expr: "CAST(date_trunc('MONTH', source.session_date) AS DATE)"
    display_name: "Session month"
    comment: "First day of the month in which the session started"
  - name: session_date
    expr: source.session_date
    display_name: "Session date"
    comment: "Date on which the session started"
  - name: user_country
    expr: source.user_country
    display_name: "User country"
    comment: "Country of the user. Rows are limited to the countries the reader may see"
    synonyms: ["country", "market"]
  - name: user_type
    expr: source.user_type
    display_name: "User type"
    comment: "business or individual at the time of the session"
    synonyms: ["segment"]
  - name: device
    expr: source.device
    display_name: "Device"
    comment: "Device of the first event in the session"
  - name: referrer
    expr: source.referrer
    display_name: "Referrer"
    comment: "Where the session came from"
  - name: property_type
    expr: property.property_type
    display_name: "Property type"
    comment: "Type of the last property touched in the session"
measures:
  - name: active_users
    expr: COUNT(DISTINCT source.user_id)
    display_name: "Active users"
    comment: "Distinct users with at least one session. Do not add this up across groups"
  - name: sessions
    expr: COUNT(1)
    display_name: "Sessions"
    comment: "Number of sessions. 30 minutes without activity ends a session"
    synonyms: ["visits"]
  - name: events_per_session
    expr: SUM(source.event_count) / NULLIF(COUNT(1), 0)
    display_name: "Events per session"
    comment: "Total events divided by total sessions"
  - name: search_to_view_rate
    expr: "COUNT(1) FILTER (WHERE source.has_view_after_search) / NULLIF(COUNT(1) FILTER (WHERE source.has_search), 0)"
    display_name: "Search to view rate"
    comment: "Share of sessions with a search in which a property view followed"
  - name: search_to_booking_rate
    expr: "COUNT(1) FILTER (WHERE source.has_full_funnel) / NULLIF(COUNT(1) FILTER (WHERE source.has_search), 0)"
    display_name: "Search to booking rate"
    comment: "Share of sessions with a search that led to a view and then to a booking within 24 hours"
    synonyms: ["conversion", "conversion rate", "funnel conversion"]
  - name: attributed_bookings
    expr: SUM(source.attributed_booking_count)
    display_name: "Attributed bookings"
    comment: "Bookings credited to a session. Each booking counts once"
"""

REVIEWS = f"""
version: 1.1
source: {C}.gold.fct_reviews
comment: "Review KPIs for Meridian Stays Digital. One source row is one review."
joins:
  - name: property
    source: {C}.gold.dim_property
    'on': source.property_id = property.property_id
fields:
  - name: review_month
    expr: "CAST(date_trunc('MONTH', source.review_date) AS DATE)"
    display_name: "Review month"
    comment: "First day of the month in which the review was written"
  - name: user_country
    expr: source.user_country
    display_name: "User country"
    comment: "Country of the reviewer. Rows are limited to the countries the reader may see"
    synonyms: ["country", "market"]
  - name: user_type
    expr: source.user_type
    display_name: "User type"
    comment: "business or individual when the review was written"
  - name: property_type
    expr: property.property_type
    display_name: "Property type"
    comment: "Type of the reviewed property"
measures:
  - name: reviews
    expr: COUNT(1)
    display_name: "Reviews"
    comment: "All reviews, deleted ones included"
  - name: average_rating
    expr: "SUM(source.rating) FILTER (WHERE NOT source.is_deleted) / NULLIF(COUNT(source.rating) FILTER (WHERE NOT source.is_deleted), 0)"
    display_name: "Average rating"
    comment: "Average rating of reviews that are not deleted"
    synonyms: ["rating", "score"]
  - name: deleted_review_share
    expr: "COUNT(1) FILTER (WHERE source.is_deleted) / NULLIF(COUNT(1), 0)"
    display_name: "Deleted review share"
    comment: "Deleted reviews divided by all reviews"
"""

for name, definition in {"mv_engagement": ENGAGEMENT, "mv_reviews": REVIEWS}.items():
    spark.sql(f"CREATE OR REPLACE VIEW {C}.gold.{name} WITH METRICS LANGUAGE YAML AS $${definition}$$")
    print(f"Created {C}.gold.{name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reconciliation: metric view against a direct calculation on the fact table

# COMMAND ----------

display(spark.sql(f"""
SELECT 'metric view' AS calculated_from, MEASURE(sessions) AS sessions,
       round(MEASURE(events_per_session), 4) AS events_per_session,
       round(MEASURE(search_to_booking_rate), 4) AS search_to_booking_rate
FROM {C}.gold.mv_engagement
UNION ALL
SELECT 'fact table', count(*), round(sum(event_count) / count(*), 4),
       round(count_if(has_full_funnel) / nullif(count_if(has_search), 0), 4)
FROM {C}.gold.fct_sessions
"""))
