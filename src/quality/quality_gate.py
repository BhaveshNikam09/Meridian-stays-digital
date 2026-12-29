# Databricks notebook source
# MAGIC %md
# MAGIC # Data quality gate
# MAGIC Records every check in `ops.dq_results`, then fails the run if any check failed.

# COMMAND ----------

dbutils.widgets.text("catalog", "meridian_t14_dev")
dbutils.widgets.text("trainee", "14")
dbutils.widgets.text("max_quarantine_pct", "10")
dbutils.widgets.text("run_id", "manual")
C = dbutils.widgets.get("catalog")
NN = dbutils.widgets.get("trainee")
MAX_PCT = float(dbutils.widgets.get("max_quarantine_pct"))
RUN_ID = dbutils.widgets.get("run_id")

# COMMAND ----------

# Each query returns one number. The check passes when the number meets the rule.
CHECKS = [
    # If this fails, the row filter is hiding rows from the job itself and the counts below cannot be trusted.
    ("gate_identity_sees_all_rows", f"SELECT CAST(is_account_group_member('t{NN}_admins') AS INT)", "=", 1),
    ("gold_sessions_not_empty", f"SELECT count(*) FROM {C}.gold.fct_sessions", ">", 0),
    ("gold_reviews_not_empty", f"SELECT count(*) FROM {C}.gold.fct_reviews", ">", 0),
    ("duplicate_session_keys", f"SELECT count(*) - count(DISTINCT session_key) FROM {C}.gold.fct_sessions", "=", 0),
    ("duplicate_review_keys", f"SELECT count(*) - count(DISTINCT review_key) FROM {C}.gold.fct_reviews", "=", 0),
    ("duplicate_user_versions", f"SELECT count(*) - count(DISTINCT user_version_key) FROM {C}.gold.dim_user", "=", 0),
    ("orphan_sessions_without_user", f"SELECT count(*) FROM {C}.gold.fct_sessions f "
        f"LEFT ANTI JOIN {C}.gold.dim_user d ON d.user_version_key = f.user_version_key", "=", 0),
    ("orphan_reviews_without_user", f"SELECT count(*) FROM {C}.gold.fct_reviews f "
        f"LEFT ANTI JOIN {C}.gold.dim_user d ON d.user_version_key = f.user_version_key", "=", 0),
    ("orphan_reviews_without_property", f"SELECT count(*) FROM {C}.gold.fct_reviews f "
        f"LEFT ANTI JOIN {C}.gold.dim_property d ON d.property_id = f.property_id", "=", 0),
    ("users_without_one_current_version", f"SELECT count(*) FROM (SELECT user_id FROM {C}.gold.dim_user "
        f"GROUP BY user_id HAVING count_if(is_current) <> 1)", "=", 0),
    ("events_lost_between_silver_and_gold", f"SELECT abs((SELECT count(*) FROM {C}.silver.clickstream_events) "
        f"- (SELECT coalesce(sum(event_count), 0) FROM {C}.gold.fct_sessions))", "=", 0),
    ("metric_view_differs_from_fact", f"SELECT abs((SELECT MEASURE(sessions) FROM {C}.gold.mv_engagement) "
        f"- (SELECT count(*) FROM {C}.gold.fct_sessions))", "=", 0),
    ("sensitive_gold_columns_without_mask", f"SELECT count(*) FROM {C}.information_schema.column_tags t "
        f"LEFT ANTI JOIN {C}.information_schema.column_masks m ON m.table_schema = t.schema_name "
        f"AND m.table_name = t.table_name AND m.column_name = t.column_name "
        f"WHERE t.tag_name = 'sensitivity' AND t.tag_value = 'restricted' AND t.schema_name = 'gold'", "=", 0),
    ("sensitive_gold_columns_tagged", f"SELECT count(*) FROM {C}.information_schema.column_tags "
        f"WHERE tag_name = 'sensitivity' AND tag_value = 'restricted' AND schema_name = 'gold'", ">=", 2),
]
SILVER = {"clickstream": "clickstream_events", "reviews": "reviews", "bookings": "bookings",
          "properties": "properties", "users": "user_changes"}
for entity, table in SILVER.items():
    CHECKS.append((f"{entity}_bronze_minus_silver_minus_quarantine",
        f"SELECT abs((SELECT count(*) FROM {C}.bronze.{entity}) - (SELECT count(*) FROM {C}.silver.{table}) "
        f"- (SELECT count(*) FROM {C}.ops.quarantine WHERE entity = '{entity}'))", "=", 0))
for entity in ("clickstream", "reviews", "bookings"):
    CHECKS.append((f"{entity}_quarantine_pct",
        f"SELECT 100.0 * (SELECT count(*) FROM {C}.ops.quarantine WHERE entity = '{entity}') "
        f"/ nullif((SELECT count(*) FROM {C}.bronze.{entity}), 0)", "<=", MAX_PCT))

# COMMAND ----------

from datetime import datetime, timezone

RULES = {"=": lambda v, t: v == t, ">": lambda v, t: v > t, ">=": lambda v, t: v >= t, "<=": lambda v, t: v <= t}
now = datetime.now(timezone.utc).replace(tzinfo=None)
results = []
for name, query, rule, target in CHECKS:
    try:
        value = spark.sql(query).first()[0]
        value = None if value is None else float(value)
        passed, detail = value is not None and RULES[rule](value, target), ""
    except Exception as e:   # a check that cannot run counts as failed
        value, passed, detail = None, False, str(e)[:300]
    results.append((RUN_ID, now, name, value, f"{rule} {target:g}", passed, detail))

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {C}.ops.dq_results (
  run_id STRING, checked_at TIMESTAMP, check_name STRING, observed_value DOUBLE, rule STRING,
  passed BOOLEAN, detail STRING
) COMMENT 'Quality gate results. Grain: one row per run attempt and check.'
""")
frame = spark.createDataFrame(results, "run_id STRING, checked_at TIMESTAMP, check_name STRING, "
                                       "observed_value DOUBLE, rule STRING, passed BOOLEAN, detail STRING")
frame.write.mode("append").saveAsTable(f"{C}.ops.dq_results")
display(frame.orderBy("passed", "check_name"))

# COMMAND ----------

failed = [r for r in results if not r[5]]
if failed:
    raise Exception(f"{len(failed)} quality checks failed: " + "; ".join(f"{r[2]} = {r[3]}, expected {r[4]}" for r in failed))
print(f"All {len(results)} quality checks passed")
