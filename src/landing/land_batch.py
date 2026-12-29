# Databricks notebook source
# MAGIC %md
# MAGIC # Landing simulator
# MAGIC Writes one numbered batch of JSON files per entity into the landing volume.
# MAGIC
# MAGIC **Why clickstream is re-timed.** In `samples.wanderbricks.clickstream` all 100,000 events fall within
# MAGIC about 13 seconds on 4 Sep 2025, after the last booking (30 Jul 2025). With those times a 30-minute
# MAGIC session rule can never split anything and no session can precede a booking. The simulator therefore gives
# MAGIC the events new times in Jan to Jun 2025. User, property, event type and metadata stay as they are in the
# MAGIC source, and the original time is kept in `source_timestamp`.
# MAGIC
# MAGIC **So conversion figures show that the logic works. They are not a finding about real behaviour.**

# COMMAND ----------

dbutils.widgets.text("catalog", "meridian_t14_dev")
dbutils.widgets.text("batch_no", "auto")
dbutils.widgets.text("rows_per_batch", "5000")
C = dbutils.widgets.get("catalog")
BATCH = dbutils.widgets.get("batch_no").strip().lower()
MAX_ROWS = int(dbutils.widgets.get("rows_per_batch"))

SRC = "samples.wanderbricks"
VOLUME = f"/Volumes/{C}/landing/raw_files"
WINDOW_START = "2025-01-01"   # batch 1 = January (plus older history for reviews and bookings)
BATCHES = 6                   # one calendar month per batch
USER_LIMIT = 4000             # the most active users registered before the window
ANCHOR_PCT = 70               # share of users with a booking whose last click is placed shortly before it

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {C}.ops.landing_log (
  batch_no INT, entity STRING, rows_landed BIGINT, rows_available BIGINT, bad_rows_injected BIGINT,
  path STRING, landed_at TIMESTAMP
) COMMENT 'One row per entity and batch written by the landing simulator'
""")

last = spark.sql(f"SELECT coalesce(max(batch_no), 0) AS n FROM {C}.ops.landing_log").first()["n"]
batch = last + 1 if BATCH == "auto" else int(BATCH)
if batch > BATCHES:
    dbutils.notebook.exit(f"All {BATCHES} batches are already landed. Nothing to do.")
if batch <= last:
    dbutils.notebook.exit(f"Batch {batch} is already landed. Nothing to do.")
if batch != last + 1:
    raise ValueError(f"Batch {batch} requested, but the next batch in order is {last + 1}.")
print(f"Landing batch {batch}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Plan
# MAGIC Built once and stored, so batches can never overlap even if parameters change later.
# MAGIC Every choice uses a hash of the key, so a rebuild gives the same plan.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {C}.ops.landing_plan_users AS
SELECT u.user_id, count(*) AS event_count
FROM {SRC}.users u JOIN {SRC}.clickstream c ON c.user_id = u.user_id
WHERE u.created_at < TIMESTAMP '{WINDOW_START}'
GROUP BY u.user_id
ORDER BY event_count DESC, xxhash64(u.user_id)
LIMIT {USER_LIMIT}
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {C}.ops.landing_plan_clicks AS
WITH target_booking AS (   -- one booking per user inside the window
  SELECT user_id, min_by(created_at, xxhash64(booking_id)) AS booked_at
  FROM {SRC}.bookings
  WHERE created_at >= TIMESTAMP '{WINDOW_START}'
    AND created_at < add_months(DATE '{WINDOW_START}', {BATCHES})
  GROUP BY user_id
),
anchors AS (               -- the time of each user's last click
  SELECT p.user_id,
    CASE WHEN b.booked_at IS NOT NULL AND pmod(xxhash64(p.user_id, 'anchor'), 100) < {ANCHOR_PCT}
         THEN timestampadd(MINUTE, -CAST(5 + pmod(xxhash64(p.user_id, 'lead'), 115) AS INT), b.booked_at)
         ELSE timestampadd(SECOND, CAST(pmod(xxhash64(p.user_id, 'spread'),
                datediff(add_months(DATE '{WINDOW_START}', {BATCHES}), DATE '{WINDOW_START}') * 86400) AS INT),
                TIMESTAMP '{WINDOW_START}')
    END AS last_click_at
  FROM {C}.ops.landing_plan_users p LEFT JOIN target_booking b ON b.user_id = p.user_id
),
numbered AS (              -- 1 = the user's last event in source order
  SELECT c.*, row_number() OVER (PARTITION BY c.user_id
      ORDER BY c.timestamp DESC, c.event, c.property_id, c.metadata.device, c.metadata.referrer) AS pos
  FROM {SRC}.clickstream c JOIN {C}.ops.landing_plan_users p ON p.user_id = c.user_id
),
gaps AS (                  -- 30% of gaps are long enough to start a new session
  SELECT *, CASE
      WHEN pos = 1 THEN 0
      WHEN pmod(xxhash64(user_id, pos, 'gap'), 100) < 30
        THEN 2700 + pmod(xxhash64(user_id, pos, 'long'), 259200)
      ELSE 20 + pmod(xxhash64(user_id, pos, 'short'), 700) END AS gap_seconds
  FROM numbered
),
timed AS (
  SELECT g.user_id, g.property_id, g.event, g.metadata.device AS device, g.metadata.referrer AS referrer,
    g.timestamp AS source_timestamp,
    timestampadd(SECOND, -CAST(sum(g.gap_seconds) OVER (PARTITION BY g.user_id ORDER BY g.pos) AS INT),
                 a.last_click_at) AS event_at
  FROM gaps g JOIN anchors a ON a.user_id = g.user_id
)
SELECT *, CAST(greatest(1, least({BATCHES},
    (year(event_at) - year(DATE '{WINDOW_START}')) * 12 + month(event_at) - month(DATE '{WINDOW_START}') + 1)) AS INT)
  AS batch_no
FROM timed
""")

# COMMAND ----------

def month_batch(col):
    """Batch number of a source timestamp. History before the window belongs to batch 1."""
    return (f"greatest(1, (year({col}) - year(DATE '{WINDOW_START}')) * 12 "
            f"+ month({col}) - month(DATE '{WINDOW_START}') + 1)")


def land(entity, good, null_col=None, invalid=None, cap=True):
    """Write one entity folder. Bad rows are extra corrupted copies, so no genuine row is lost."""
    available = good.count()
    if cap and available > MAX_ROWS:
        print(f"WARNING {entity}: {available} rows available, only {MAX_ROWS} landed (rows_per_batch)")
        good = good.orderBy("_order").limit(MAX_ROWS)
    landed = min(available, MAX_ROWS) if cap else available
    if null_col:
        bad_rows = max(2, min(15, landed // 100))   # about 1% of each kind: null key, duplicate, invalid value
        bad = (good.orderBy(F.xxhash64("_order", F.lit("null"))).limit(bad_rows).withColumn(null_col, F.lit(None).cast("string"))
               .unionByName(good.orderBy(F.xxhash64("_order", F.lit("dup"))).limit(bad_rows)))
        broken = good.orderBy(F.xxhash64("_order", F.lit("bad"))).limit(bad_rows)
        for column, value in invalid.items():
            broken = broken.withColumn(column, F.lit(value))
        out = good.unionByName(bad).unionByName(broken)
    else:
        out = good
    path = f"{VOLUME}/{entity}/batch_{batch:03d}"
    out.drop("_order").coalesce(1).write.mode("overwrite").json(path)
    total = spark.read.text(path).count()
    print(f"{entity}: {total} rows, {total - landed} of them bad, in {path}")
    return (batch, entity, total, available, total - landed, path)

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql import functions as F

log = []

# Clickstream. Some rows lose a metadata key, and from batch 3 a new key appears (app_version).
clicks = spark.sql(f"""
SELECT CAST(user_id AS STRING) user_id, CAST(property_id AS STRING) property_id, event,
  date_format(event_at, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS") AS timestamp,
  date_format(source_timestamp, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS") AS source_timestamp,
  named_struct(
    'device',   CASE WHEN pmod(xxhash64(user_id, event_at, 'device'), 100) >= 2 THEN device END,
    'referrer', CASE WHEN pmod(xxhash64(user_id, event_at, 'referrer'), 100) >= 2 THEN referrer END,
    'app_version', CASE WHEN {batch} >= 3 AND pmod(xxhash64(user_id, event_at, 'app'), 100) < 20
                        THEN concat('5.', {batch}) END) AS metadata,
  xxhash64(user_id, event_at) AS _order
FROM {C}.ops.landing_plan_clicks WHERE batch_no = {batch}""")
log.append(land("clickstream", clicks, "user_id", {"timestamp": "not-a-timestamp", "event": "???"}))

reviews = spark.sql(f"""
SELECT CAST(r.review_id AS STRING) review_id, CAST(r.booking_id AS STRING) booking_id,
  CAST(r.user_id AS STRING) user_id, CAST(r.property_id AS STRING) property_id,
  CAST(r.rating AS STRING) rating, r.comment, CAST(r.is_deleted AS STRING) is_deleted,
  CAST(r.created_at AS STRING) created_at, CAST(r.updated_at AS STRING) updated_at,
  xxhash64(r.review_id) AS _order
FROM {SRC}.reviews r JOIN {C}.ops.landing_plan_users p ON p.user_id = r.user_id
WHERE {month_batch('r.created_at')} = {batch}""")
log.append(land("reviews", reviews, "review_id", {"rating": "99"}))

bookings = spark.sql(f"""
SELECT CAST(b.booking_id AS STRING) booking_id, CAST(b.user_id AS STRING) user_id,
  CAST(b.property_id AS STRING) property_id, CAST(b.check_in AS STRING) check_in,
  CAST(b.check_out AS STRING) check_out, CAST(b.guests_count AS STRING) guests_count,
  CAST(b.total_amount AS STRING) total_amount, b.status,
  CAST(b.created_at AS STRING) created_at, CAST(b.updated_at AS STRING) updated_at,
  xxhash64(b.booking_id) AS _order
FROM {SRC}.bookings b JOIN {C}.ops.landing_plan_users p ON p.user_id = b.user_id
WHERE {month_batch('b.created_at')} = {batch}""")
log.append(land("bookings", bookings, "booking_id", {"total_amount": "-1"}, cap=False))

# COMMAND ----------

USER_COLS = """CAST(u.user_id AS STRING) user_id, u.email, u.name, u.country, {type} AS user_type,
  CAST(u.created_at AS STRING) created_at, CAST({business} AS STRING) is_business, u.company_name,
  date_format({effective}, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS") AS effective_at, xxhash64(u.user_id) AS _order"""
JOINED = f"FROM {SRC}.users u JOIN {C}.ops.landing_plan_users p ON p.user_id = u.user_id"

if batch == 1:
    users = spark.sql("SELECT " + USER_COLS.format(type="u.user_type", business="u.is_business",
                                                   effective="u.created_at") + " " + JOINED)
    log.append(land("users", users, "user_id", {"user_type": "???"}, cap=False))
    properties = spark.sql(f"""
    SELECT CAST(p.property_id AS STRING) property_id, CAST(p.host_id AS STRING) host_id,
      CAST(p.destination_id AS STRING) destination_id, p.title, p.property_type,
      CAST(p.base_price AS STRING) base_price, CAST(p.max_guests AS STRING) max_guests,
      CAST(p.bedrooms AS STRING) bedrooms, CAST(p.bathrooms AS STRING) bathrooms,
      CAST(p.created_at AS STRING) created_at, xxhash64(p.property_id) AS _order
    FROM {SRC}.properties p""")
    log.append(land("properties", properties, "property_id", {"base_price": "-1"}, cap=False))

# User type changes arrive in batches 2 and 3. Users in the overlap change twice, so they end up with
# three versions. Every change takes effect within the first 15 days of its month.
FLIP = "CASE u.user_type WHEN 'business' THEN 'individual' ELSE 'business' END"
BUCKET = "pmod(xxhash64(u.user_id, 'scd'), 100)"
CHANGES = {
    2: (f"{BUCKET} < 15", FLIP),                                                       # first change
    3: (f"{BUCKET} < 8 OR {BUCKET} BETWEEN 15 AND 19",                                 # back again, or first change
        f"CASE WHEN {BUCKET} < 8 THEN u.user_type ELSE {FLIP} END"),
}
if batch in CHANGES:
    condition, new_type = CHANGES[batch]
    effective = (f"timestampadd(HOUR, CAST(pmod(xxhash64(u.user_id, 'when'), 360) AS INT), "
                 f"CAST(add_months(DATE '{WINDOW_START}', {batch - 1}) AS TIMESTAMP))")
    changes = spark.sql("SELECT " + USER_COLS.format(type=new_type, business=f"({new_type}) = 'business'",
                                                     effective=effective) + f" {JOINED} WHERE {condition}")
    log.append(land("users", changes, cap=False))

# COMMAND ----------

now = datetime.now(timezone.utc).replace(tzinfo=None)
(spark.createDataFrame([row + (now,) for row in log],
    "batch_no INT, entity STRING, rows_landed BIGINT, rows_available BIGINT, bad_rows_injected BIGINT, "
    "path STRING, landed_at TIMESTAMP")
 .write.mode("append").saveAsTable(f"{C}.ops.landing_log"))
display(spark.sql(f"SELECT * FROM {C}.ops.landing_log ORDER BY batch_no, entity"))
