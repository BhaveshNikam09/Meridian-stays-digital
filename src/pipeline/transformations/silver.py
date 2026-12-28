"""Silver: typed, validated, deduplicated and historised.

Each entity has a "checked" view that types every column, lists the reasons a row is invalid and ranks
duplicates. The Silver table keeps rows with no reason and rank 1. ops.quarantine keeps all the others.
So for every entity: Bronze rows = Silver rows + quarantined rows.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("meridian.catalog")
B = f"{CATALOG}.bronze"
S = f"{CATALOG}.silver"
LINEAGE = "_source_file, _ingested_at, _batch_no"

# --------------------------------------------------------------------------- clickstream


@dp.temporary_view(name="clickstream_checked")
def clickstream_checked():
    # get_json_object returns NULL for a missing key, and unknown keys are kept in metadata_extra,
    # so neither a missing key nor a new one can fail the update.
    return spark.sql(f"""
    WITH typed AS (
      SELECT
        sha2(concat_ws('|', user_id, property_id, event, timestamp, source_timestamp, metadata), 256) AS event_id,
        try_cast(user_id AS BIGINT) AS user_id,
        try_cast(property_id AS BIGINT) AS property_id,
        lower(trim(event)) AS event_type,
        try_cast(timestamp AS TIMESTAMP) AS event_at,
        try_cast(source_timestamp AS TIMESTAMP) AS source_event_at,
        coalesce(nullif(lower(trim(get_json_object(metadata, '$.device'))), ''), 'unknown') AS device,
        coalesce(nullif(lower(trim(get_json_object(metadata, '$.referrer'))), ''), 'unknown') AS referrer,
        map_filter(from_json(metadata, 'map<string,string>'),
                   (k, v) -> k NOT IN ('device', 'referrer')) AS metadata_extra,
        {LINEAGE}
      FROM {B}.clickstream
    ),
    checked AS (
      SELECT *, array_compact(array(
        CASE WHEN user_id IS NULL THEN 'missing_user_id' END,
        CASE WHEN event_type IS NULL OR event_type NOT IN ('search', 'view', 'click', 'filter')
             THEN 'unknown_event_type' END,
        CASE WHEN event_at IS NULL THEN 'invalid_event_time' END)) AS _reasons
      FROM typed
    )
    SELECT *, row_number() OVER (PARTITION BY event_id, size(_reasons) = 0
                                 ORDER BY _batch_no, _ingested_at, _source_file) AS _dup_rank
    FROM checked
    """)


@dp.materialized_view(
    name=f"{S}.clickstream_events",
    comment="Valid click events with metadata flattened. Grain: one row per event_id.",
)
@dp.expect_all_or_drop({
    "has_user_id": "user_id IS NOT NULL",
    "known_event_type": "event_type IN ('search', 'view', 'click', 'filter')",
    "valid_event_time": "event_at IS NOT NULL",
    "first_copy_of_event": "_dup_rank = 1",
})
@dp.expect_all({"device_known": "device <> 'unknown'", "has_property_id": "property_id IS NOT NULL"})
@dp.expect_or_fail("traceable_to_file", "_source_file IS NOT NULL AND _batch_no IS NOT NULL")
def clickstream_events():
    return spark.read.table("clickstream_checked").drop("_reasons")


# --------------------------------------------------------------------------- sessions


@dp.materialized_view(
    name=f"{S}.sessionised_events",
    comment="Events with their session. A gap of more than 30 minutes starts a new session. "
            "Grain: one row per event_id.",
)
def sessionised_events():
    # Recomputed from all events, not streamed, so a session that crosses two batches is still one session.
    return spark.sql(f"""
    WITH gaps AS (
      SELECT event_id, user_id, property_id, event_type, event_at, device, referrer, _batch_no,
        lag(event_at) OVER (PARTITION BY user_id ORDER BY event_at, event_id) AS previous_event_at
      FROM {S}.clickstream_events
    ),
    flagged AS (
      SELECT *, CASE WHEN previous_event_at IS NULL
                       OR unix_micros(event_at) - unix_micros(previous_event_at) > 30 * 60 * 1000000L
                     THEN 1 ELSE 0 END AS starts_session
      FROM gaps
    ),
    numbered AS (
      SELECT *, sum(starts_session) OVER (PARTITION BY user_id ORDER BY event_at, event_id
                                          ROWS UNBOUNDED PRECEDING) AS session_no
      FROM flagged
    )
    SELECT event_id,
      sha2(concat_ws('|', user_id, first_value(event_at) OVER w), 256) AS session_key,
      user_id, CAST(session_no AS INT) AS session_no,
      CAST(row_number() OVER w AS INT) AS event_no,
      property_id, event_type, event_at, device, referrer, _batch_no
    FROM numbered
    WINDOW w AS (PARTITION BY user_id, session_no ORDER BY event_at, event_id)
    """)


# --------------------------------------------------------------------------- reviews


@dp.temporary_view(name="reviews_checked")
def reviews_checked():
    # review_id is not unique in the source: one id is shared by reviews of different users and bookings.
    # review_key therefore combines the columns that identify one review. An edit keeps the same review_key and
    # has a later updated_at, so the latest version still wins.
    return spark.sql(f"""
    WITH typed AS (
      SELECT sha2(concat_ws('|', review_id, booking_id, user_id, property_id, created_at), 256) AS review_key,
        try_cast(review_id AS BIGINT) AS review_id, try_cast(booking_id AS BIGINT) AS booking_id,
        try_cast(user_id AS BIGINT) AS user_id, try_cast(property_id AS BIGINT) AS property_id,
        try_cast(rating AS DOUBLE) AS rating, nullif(trim(comment), '') AS review_comment,
        coalesce(try_cast(is_deleted AS BOOLEAN), false) AS is_deleted,
        try_cast(created_at AS TIMESTAMP) AS reviewed_at, try_cast(updated_at AS TIMESTAMP) AS updated_at,
        {LINEAGE}
      FROM {B}.reviews
    ),
    checked AS (
      SELECT *, array_compact(array(
        CASE WHEN review_id IS NULL THEN 'missing_review_id' END,
        CASE WHEN user_id IS NULL THEN 'missing_user_id' END,
        CASE WHEN rating IS NULL OR rating NOT BETWEEN 0 AND 5 THEN 'rating_out_of_range' END,
        CASE WHEN reviewed_at IS NULL THEN 'invalid_review_time' END)) AS _reasons
      FROM typed
    )
    SELECT *, row_number() OVER (PARTITION BY review_key, size(_reasons) = 0
                                 ORDER BY updated_at DESC NULLS LAST, _batch_no DESC, _ingested_at DESC) AS _dup_rank
    FROM checked
    """)


@dp.materialized_view(
    name=f"{S}.reviews",
    comment="Latest valid version of each review, soft-deleted ones included and flagged. "
            "Grain: one row per review_key, because review_id repeats in the source.",
)
@dp.expect_all_or_drop({
    "has_review_id": "review_id IS NOT NULL",
    "has_user_id": "user_id IS NOT NULL",
    "rating_in_range": "rating BETWEEN 0 AND 5",
    "valid_review_time": "reviewed_at IS NOT NULL",
    "latest_version_only": "_dup_rank = 1",
})
@dp.expect_or_fail("traceable_to_file", "_source_file IS NOT NULL AND _batch_no IS NOT NULL")
def reviews():
    return spark.read.table("reviews_checked").drop("_reasons")


# --------------------------------------------------------------------------- bookings


@dp.temporary_view(name="bookings_checked")
def bookings_checked():
    return spark.sql(f"""
    WITH typed AS (
      SELECT try_cast(booking_id AS BIGINT) AS booking_id, try_cast(user_id AS BIGINT) AS user_id,
        try_cast(property_id AS BIGINT) AS property_id, try_cast(check_in AS DATE) AS check_in_date,
        try_cast(check_out AS DATE) AS check_out_date, try_cast(guests_count AS INT) AS guest_count,
        try_cast(total_amount AS DECIMAL(12,2)) AS total_amount, lower(trim(status)) AS booking_status,
        try_cast(created_at AS TIMESTAMP) AS booked_at, try_cast(updated_at AS TIMESTAMP) AS updated_at,
        {LINEAGE}
      FROM {B}.bookings
    ),
    checked AS (
      SELECT *, array_compact(array(
        CASE WHEN booking_id IS NULL THEN 'missing_booking_id' END,
        CASE WHEN user_id IS NULL THEN 'missing_user_id' END,
        CASE WHEN total_amount IS NULL OR total_amount < 0 THEN 'invalid_amount' END,
        CASE WHEN booked_at IS NULL THEN 'invalid_booking_time' END)) AS _reasons
      FROM typed
    )
    SELECT *, row_number() OVER (PARTITION BY booking_id, size(_reasons) = 0
                                 ORDER BY updated_at DESC NULLS LAST, _batch_no DESC, _ingested_at DESC) AS _dup_rank
    FROM checked
    """)


@dp.materialized_view(
    name=f"{S}.bookings",
    comment="Latest valid version of each booking. Grain: one row per booking_id.",
)
@dp.expect_all_or_drop({
    "has_booking_id": "booking_id IS NOT NULL",
    "has_user_id": "user_id IS NOT NULL",
    "amount_not_negative": "total_amount >= 0",
    "valid_booking_time": "booked_at IS NOT NULL",
    "latest_version_only": "_dup_rank = 1",
})
@dp.expect("checkout_not_before_checkin", "check_out_date >= check_in_date")
@dp.expect_or_fail("traceable_to_file", "_source_file IS NOT NULL AND _batch_no IS NOT NULL")
def bookings():
    return spark.read.table("bookings_checked").drop("_reasons")


# --------------------------------------------------------------------------- properties


@dp.temporary_view(name="properties_checked")
def properties_checked():
    return spark.sql(f"""
    WITH typed AS (
      SELECT try_cast(property_id AS BIGINT) AS property_id, try_cast(host_id AS BIGINT) AS host_id,
        try_cast(destination_id AS BIGINT) AS destination_id, trim(title) AS property_title,
        lower(trim(property_type)) AS property_type, try_cast(base_price AS DECIMAL(12,2)) AS base_price,
        try_cast(max_guests AS INT) AS max_guests, try_cast(bedrooms AS INT) AS bedrooms,
        try_cast(bathrooms AS INT) AS bathrooms, try_cast(created_at AS DATE) AS listed_date, {LINEAGE}
      FROM {B}.properties
    ),
    checked AS (
      SELECT *, array_compact(array(
        CASE WHEN property_id IS NULL THEN 'missing_property_id' END,
        CASE WHEN base_price IS NULL OR base_price < 0 THEN 'invalid_price' END)) AS _reasons
      FROM typed
    )
    SELECT *, row_number() OVER (PARTITION BY property_id, size(_reasons) = 0
                                 ORDER BY _batch_no DESC, _ingested_at DESC) AS _dup_rank
    FROM checked
    """)


@dp.materialized_view(
    name=f"{S}.properties",
    comment="Valid properties, latest version only (SCD Type 1). Grain: one row per property_id.",
)
@dp.expect_all_or_drop({
    "has_property_id": "property_id IS NOT NULL",
    "price_not_negative": "base_price >= 0",
    "latest_version_only": "_dup_rank = 1",
})
def properties():
    return spark.read.table("properties_checked").drop("_reasons")


# --------------------------------------------------------------------------- users, SCD Type 2

USER_COLUMNS = f"""
  try_cast(user_id AS BIGINT) AS user_id, lower(trim(email)) AS email, trim(name) AS full_name,
  trim(country) AS user_country, lower(trim(user_type)) AS user_type,
  try_cast(is_business AS BOOLEAN) AS is_business, company_name,
  try_cast(created_at AS TIMESTAMP) AS registered_at, try_cast(effective_at AS TIMESTAMP) AS effective_at,
  {LINEAGE}"""


@dp.temporary_view(name="user_changes_valid")
@dp.expect_all_or_drop({
    "has_user_id": "user_id IS NOT NULL",
    "known_user_type": "user_type IN ('business', 'individual')",
    "valid_effective_time": "effective_at IS NOT NULL",
})
def user_changes_valid():
    return spark.readStream.table(f"{B}.users").selectExpr(*split_columns(USER_COLUMNS))


def split_columns(text):
    """Split a select list on the commas that are outside brackets."""
    parts, depth, current = [], 0, ""
    for ch in text:
        depth += (ch == "(") - (ch == ")")
        if ch == "," and depth == 0:
            parts.append(current.strip())
            current = ""
        else:
            current += ch
    return parts + [current.strip()]


@dp.table(
    name=f"{S}.user_changes",
    comment="Valid user change records. Grain: one row per user_id and effective_at.",
)
def user_changes():
    # AUTO CDC needs exactly one record per key and sequence value.
    return spark.readStream.table("user_changes_valid").dropDuplicates(["user_id", "effective_at"])


dp.create_streaming_table(
    name=f"{S}.users",
    comment="User history, SCD Type 2 on user_type. Grain: one row per user_id and version.",
)
dp.create_auto_cdc_flow(
    target=f"{S}.users",
    source=f"{S}.user_changes",
    keys=["user_id"],
    sequence_by=F.col("effective_at"),
    except_column_list=["_source_file", "_ingested_at", "_batch_no", "effective_at"],
    stored_as_scd_type=2,
    track_history_column_list=["user_type"],
)


@dp.temporary_view(name="users_checked")
def users_checked():
    return spark.sql(f"""
    WITH checked AS (
      SELECT *, array_compact(array(
        CASE WHEN user_id IS NULL THEN 'missing_user_id' END,
        CASE WHEN user_type IS NULL OR user_type NOT IN ('business', 'individual') THEN 'unknown_user_type' END,
        CASE WHEN effective_at IS NULL THEN 'invalid_effective_time' END)) AS _reasons
      FROM (SELECT {USER_COLUMNS} FROM {B}.users)
    )
    SELECT *, row_number() OVER (PARTITION BY user_id, effective_at, size(_reasons) = 0
                                 ORDER BY _batch_no, _ingested_at) AS _dup_rank
    FROM checked
    """)


# --------------------------------------------------------------------------- quarantine

QUARANTINED = {   # entity: (business key, columns left out because they are personal data)
    "clickstream": ("event_id", []),
    "reviews": ("review_key", ["review_comment"]),
    "bookings": ("booking_id", []),
    "properties": ("property_id", []),
    "users": ("user_id", ["email", "full_name"]),
}


@dp.materialized_view(
    name=f"{CATALOG}.ops.quarantine",
    comment="Every Bronze row that did not reach Silver, with the reasons. Grain: one row per rejected record.",
)
def quarantine():
    result = None
    for entity, (key, private) in QUARANTINED.items():
        rejected = spark.read.table(f"{entity}_checked").where("size(_reasons) > 0 OR _dup_rank > 1")
        payload = [c for c in rejected.columns if c not in private and not c.startswith("_")]
        part = rejected.select(
            F.lit(entity).alias("entity"),
            F.col(key).cast("string").alias("business_key"),
            F.expr("CASE WHEN size(_reasons) > 0 THEN _reasons ELSE array('duplicate') END").alias("reasons"),
            F.to_json(F.struct(*payload)).alias("record_json"),
            "_source_file", "_ingested_at", "_batch_no",
        )
        result = part if result is None else result.unionByName(part)
    return result
