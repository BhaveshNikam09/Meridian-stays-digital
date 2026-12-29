# Databricks notebook source
# MAGIC %md
# MAGIC # Classify columns
# MAGIC Applies governed tags to every sensitive column in Bronze, Silver and Gold. Runs after the
# MAGIC pipeline, because the tables must exist first.

# COMMAND ----------

dbutils.widgets.text("catalog", "meridian_t14_dev")
C = dbutils.widgets.get("catalog")

SENSITIVE = [
    ("bronze.users", "email", "contact"), ("bronze.users", "name", "name"),
    ("bronze.reviews", "comment", "free_text"),
    ("silver.user_changes", "email", "contact"), ("silver.user_changes", "full_name", "name"),
    ("silver.users", "email", "contact"), ("silver.users", "full_name", "name"),
    ("silver.reviews", "review_comment", "free_text"),
    ("gold.dim_user", "email", "contact"), ("gold.fct_reviews", "review_comment", "free_text"),
]
for table, column, pii in SENSITIVE:
    spark.sql(f"SET TAG ON COLUMN {C}.{table}.{column} sensitivity = restricted")
    spark.sql(f"SET TAG ON COLUMN {C}.{table}.{column} pii_type = {pii}")
print(f"Tagged {len(SENSITIVE)} columns")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Audit: tagged Gold columns without a mask (must return no rows)

# COMMAND ----------

display(spark.sql(f"""
SELECT t.schema_name, t.table_name, t.column_name, t.tag_value
FROM {C}.information_schema.column_tags t
LEFT JOIN {C}.information_schema.column_masks m
  ON  m.table_schema = t.schema_name AND m.table_name = t.table_name AND m.column_name = t.column_name
WHERE t.tag_name = 'sensitivity' AND t.tag_value = 'restricted'
  AND t.schema_name = 'gold' AND m.column_name IS NULL
"""))
