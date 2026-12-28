# Databricks notebook source
# MAGIC %md
# MAGIC # Run log
# MAGIC Copies job run and query history from the Databricks APIs into `ops`. This is the documented alternative
# MAGIC to the system tables, which are readable in this Free Edition workspace but returned no rows on 28 Dec 2026.
# MAGIC It runs even when the quality gate fails, then fails too, so the job still ends as failed.

# COMMAND ----------

dbutils.widgets.text("catalog", "meridian_t07_dev")
dbutils.widgets.text("job_id", "")
dbutils.widgets.text("run_id", "")
C = dbutils.widgets.get("catalog")
JOB_ID, RUN_ID = int(dbutils.widgets.get("job_id")), int(dbutils.widgets.get("run_id"))

# COMMAND ----------

from datetime import datetime, timezone
from itertools import islice
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()


def when(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).replace(tzinfo=None) if ms else None


def seconds(start, end):
    return (end - start) / 1000.0 if start and end else None


task_rows = []
for run in islice(w.jobs.list_runs(job_id=JOB_ID, expand_tasks=True), 25):
    for t in run.tasks or []:
        if t.task_key == "log_run":
            continue
        result = t.state.result_state.value if t.state and t.state.result_state else "RUNNING"
        task_rows.append((run.run_id, when(run.start_time), t.run_id, t.task_key, t.attempt_number or 0,
                          when(t.start_time), seconds(t.start_time, t.end_time), result))

SCHEMA = ("job_run_id BIGINT, run_started_at TIMESTAMP, task_run_id BIGINT, task_key STRING, attempt INT, "
          "task_started_at TIMESTAMP, duration_seconds DOUBLE, result_state STRING")
spark.sql(f"CREATE TABLE IF NOT EXISTS {C}.ops.job_task_runs ({SCHEMA}) COMMENT 'One row per task run, from the Jobs API'")
spark.createDataFrame(task_rows, SCHEMA).createOrReplaceTempView("new_task_runs")
spark.sql(f"""
MERGE INTO {C}.ops.job_task_runs t USING new_task_runs n ON t.task_run_id = n.task_run_id
WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *
""")

# COMMAND ----------

# Query history is a bonus: a problem here must not hide the result of the run.
try:
    page = w.query_history.list(max_results=200)
    query_rows = [(q.query_id, (q.query_text or "")[:200], q.status.value if q.status else None,
                   when(q.query_start_time_ms), (q.duration or 0) / 1000.0, q.rows_produced)
                  for q in (page.res or [])]
    QSCHEMA = ("query_id STRING, query_text STRING, status STRING, started_at TIMESTAMP, "
               "duration_seconds DOUBLE, rows_produced BIGINT")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {C}.ops.query_log ({QSCHEMA}) COMMENT 'Warehouse queries, from the Query History API'")
    spark.createDataFrame(query_rows, QSCHEMA).createOrReplaceTempView("new_queries")
    spark.sql(f"""
    MERGE INTO {C}.ops.query_log t USING new_queries n ON t.query_id = n.query_id
    WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *
    """)
except Exception as e:
    print(f"Query history not copied: {str(e)[:300]}")

# COMMAND ----------

# The latest attempt of each task decides, so a repaired run counts as repaired.
latest = {}
for row in sorted((r for r in task_rows if r[0] == RUN_ID), key=lambda r: (r[4], r[2])):
    latest[row[3]] = row[7]
bad = {k: v for k, v in latest.items() if v not in ("SUCCESS", "RUNNING")}
print(latest)
if bad:
    raise Exception(f"Run logged. The job run is marked as failed because of: {bad}")
