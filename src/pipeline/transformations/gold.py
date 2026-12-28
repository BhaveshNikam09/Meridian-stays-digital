"""Gold: star schema. Two facts (sessions, reviews) share two conformed dimensions (user, property).

Row filters and column masks are declared here, not added with ALTER, because the pipeline owns these
tables and its definition is the source of truth. The pipeline reads only Silver, which has no filters.
So a Gold table can never be filtered by the identity that refreshes it.
"""
from pyspark import pipelines as dp

CATALOG = spark.conf.get("meridian.catalog")
S = f"{CATALOG}.silver"
G = f"{CATALOG}.gold"
COUNTRY_FILTER = f"ROW FILTER {CATALOG}.gov.country_filter ON (user_country)"


@dp.materialized_view(
    name=f"{G}.dim_user",
    comment="User dimension with history (SCD Type 2). Grain: one row per user and version.",
    row_filter=COUNTRY_FILTER,
    schema=f"""
      user_version_key STRING COMMENT 'Surrogate key of one version of a user',
      user_id BIGINT COMMENT 'Business key of the user',
      email STRING COMMENT 'Contact email. Partly masked unless the reader may see personal data'
        MASK {CATALOG}.gov.mask_email,
      user_country STRING COMMENT 'Country of the user. Row-level security uses this column',
      user_type STRING COMMENT 'business or individual, as it was during this version',
      registered_at TIMESTAMP COMMENT 'When the user registered',
      valid_from TIMESTAMP COMMENT 'Start of this version. The first version is open-ended (1900-01-01)',
      valid_to TIMESTAMP COMMENT 'End of this version, exclusive. NULL for the current version',
      version_no INT COMMENT 'Version number, starting at 1',
      is_current BOOLEAN COMMENT 'True for the latest version'
    """,
)
def dim_user():
    return spark.sql(f"""
    WITH versions AS (
      SELECT *, CAST(row_number() OVER (PARTITION BY user_id ORDER BY __START_AT) AS INT) AS version_no
      FROM {S}.users
    )
    SELECT sha2(concat_ws('|', user_id, __START_AT), 256) AS user_version_key,
      user_id, email, coalesce(user_country, 'Unknown') AS user_country, user_type, registered_at,
      CASE WHEN version_no = 1 THEN TIMESTAMP '1900-01-01 00:00:00' ELSE __START_AT END AS valid_from,
      __END_AT AS valid_to, version_no, __END_AT IS NULL AS is_current
    FROM versions
    """)


# The facts need the unfiltered dimension, so they join to this internal view and not to gold.dim_user.
@dp.temporary_view(name="user_versions")
def user_versions():
    return spark.sql(f"""
    SELECT sha2(concat_ws('|', user_id, __START_AT), 256) AS user_version_key, user_id,
      coalesce(user_country, 'Unknown') AS user_country, user_type,
      CASE WHEN row_number() OVER (PARTITION BY user_id ORDER BY __START_AT) = 1
           THEN TIMESTAMP '1900-01-01 00:00:00' ELSE __START_AT END AS valid_from,
      coalesce(__END_AT, TIMESTAMP '9999-12-31 00:00:00') AS valid_to
    FROM {S}.users
    """)


@dp.materialized_view(
    name=f"{G}.dim_property",
    comment="Property dimension, current values only (SCD Type 1). Grain: one row per property.",
    schema="""
      property_id BIGINT COMMENT 'Business key of the property',
      property_title STRING COMMENT 'Listing title',
      property_type STRING COMMENT 'Kind of property',
      destination_id BIGINT COMMENT 'Destination of the property',
      base_price DECIMAL(12,2) COMMENT 'Listed base price',
      max_guests INT COMMENT 'Maximum number of guests',
      bedrooms INT COMMENT 'Number of bedrooms',
      listed_date DATE COMMENT 'When the property was listed'
    """,
)
def dim_property():
    return spark.sql(f"""
    SELECT property_id, property_title, property_type, destination_id, base_price, max_guests, bedrooms, listed_date
    FROM {S}.properties
    """)


@dp.materialized_view(
    name=f"{G}.fct_sessions",
    comment="Session fact. Grain: one row per user session (30 minutes of inactivity ends a session).",
    row_filter=COUNTRY_FILTER,
    schema="""
      session_key STRING COMMENT 'Key of the session',
      user_version_key STRING COMMENT 'Version of the user that was valid when the session started',
      user_id BIGINT COMMENT 'Business key of the user',
      property_id BIGINT COMMENT 'Last property touched in the session',
      user_country STRING COMMENT 'Country of the user. Row-level security uses this column',
      user_type STRING COMMENT 'User type at the time of the session, not today',
      session_start_at TIMESTAMP COMMENT 'Time of the first event',
      session_end_at TIMESTAMP COMMENT 'Time of the last event',
      session_date DATE COMMENT 'Date of the first event',
      device STRING COMMENT 'Device of the first event',
      referrer STRING COMMENT 'Referrer of the first event',
      event_count BIGINT COMMENT 'Number of events in the session',
      has_search BOOLEAN COMMENT 'The session contains a search',
      has_view_after_search BOOLEAN COMMENT 'A property view follows a search in the session',
      has_booking BOOLEAN COMMENT 'At least one booking is credited to the session',
      has_full_funnel BOOLEAN COMMENT 'Search, then view, then a credited booking',
      attributed_booking_count BIGINT COMMENT 'Bookings credited to the session',
      attributed_booking_amount DECIMAL(22,2) COMMENT 'Total amount of the credited bookings'
    """,
)
def fct_sessions():
    # Attribution is last touch: a booking belongs to the latest session of the same user that started before
    # it, if the booking came no later than 24 hours after that session ended. Each booking counts once.
    return spark.sql(f"""
    WITH events AS (
      SELECT *, min(CASE WHEN event_type = 'search' THEN event_at END)
                  OVER (PARTITION BY session_key) AS first_search_at
      FROM {S}.sessionised_events
    ),
    sessions AS (
      SELECT session_key, user_id,
        max_by(property_id, event_no) AS property_id,
        min(event_at) AS session_start_at, max(event_at) AS session_end_at,
        min_by(device, event_no) AS device, min_by(referrer, event_no) AS referrer,
        count(*) AS event_count,
        max(first_search_at) IS NOT NULL AS has_search,
        min(CASE WHEN event_type = 'view' AND event_at > first_search_at THEN event_at END) AS viewed_at
      FROM events GROUP BY session_key, user_id
    ),
    candidates AS (
      SELECT b.booking_id, b.total_amount, b.booked_at, s.session_key, s.session_end_at, s.viewed_at,
        row_number() OVER (PARTITION BY b.booking_id ORDER BY s.session_start_at DESC) AS recency
      FROM {S}.bookings b
      JOIN sessions s ON s.user_id = b.user_id AND s.session_start_at <= b.booked_at
    ),
    credited AS (
      SELECT session_key, count(*) AS booking_count, sum(total_amount) AS booking_amount,
        max(coalesce(booked_at > viewed_at, false)) AS booked_after_view
      FROM candidates
      WHERE recency = 1 AND booked_at <= session_end_at + INTERVAL 24 HOURS
      GROUP BY session_key
    )
    SELECT s.session_key, u.user_version_key, s.user_id, s.property_id,
      coalesce(u.user_country, 'Unknown') AS user_country, u.user_type,
      s.session_start_at, s.session_end_at, CAST(s.session_start_at AS DATE) AS session_date,
      s.device, s.referrer, s.event_count, s.has_search,
      s.viewed_at IS NOT NULL AS has_view_after_search,
      c.session_key IS NOT NULL AS has_booking,
      coalesce(c.booked_after_view, false) AS has_full_funnel,
      coalesce(c.booking_count, 0) AS attributed_booking_count,
      CAST(coalesce(c.booking_amount, 0) AS DECIMAL(22,2)) AS attributed_booking_amount
    FROM sessions s
    LEFT JOIN credited c ON c.session_key = s.session_key
    LEFT JOIN user_versions u ON u.user_id = s.user_id
      AND s.session_start_at >= u.valid_from AND s.session_start_at < u.valid_to
    """)


@dp.materialized_view(
    name=f"{G}.fct_reviews",
    comment="Review fact. Grain: one row per review, soft-deleted ones included and flagged.",
    row_filter=COUNTRY_FILTER,
    schema=f"""
      review_key STRING COMMENT 'Key of the review',
      review_id BIGINT COMMENT 'Review number from the source. Not unique, use review_key',
      user_version_key STRING COMMENT 'Version of the user that was valid when the review was written',
      user_id BIGINT COMMENT 'Business key of the user',
      property_id BIGINT COMMENT 'Reviewed property',
      booking_id BIGINT COMMENT 'Booking the review refers to',
      user_country STRING COMMENT 'Country of the user. Row-level security uses this column',
      user_type STRING COMMENT 'User type when the review was written',
      reviewed_at TIMESTAMP COMMENT 'When the review was written',
      review_date DATE COMMENT 'Date of the review',
      rating DOUBLE COMMENT 'Rating given. Leave out deleted reviews when you average it',
      review_comment STRING COMMENT 'Free text, redacted unless the reader may see personal data. Empty if deleted'
        MASK {CATALOG}.gov.mask_free_text,
      is_deleted BOOLEAN COMMENT 'True if the review was soft-deleted'
    """,
)
def fct_reviews():
    return spark.sql(f"""
    SELECT r.review_key, r.review_id, u.user_version_key, r.user_id, r.property_id, r.booking_id,
      coalesce(u.user_country, 'Unknown') AS user_country, u.user_type,
      r.reviewed_at, CAST(r.reviewed_at AS DATE) AS review_date, r.rating,
      CASE WHEN NOT r.is_deleted THEN r.review_comment END AS review_comment, r.is_deleted
    FROM {S}.reviews r
    LEFT JOIN user_versions u ON u.user_id = r.user_id
      AND r.reviewed_at >= u.valid_from AND r.reviewed_at < u.valid_to
    """)
