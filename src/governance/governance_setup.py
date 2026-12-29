# Databricks notebook source
# MAGIC %md
# MAGIC # Governance setup
# MAGIC Runs before the pipeline, because the Gold tables refer to these functions when they are created.

# COMMAND ----------

dbutils.widgets.text("catalog", "meridian_t02_dev")
dbutils.widgets.text("trainee", "02")
C = dbutils.widgets.get("catalog")
NN = dbutils.widgets.get("trainee")
ADMINS, PII, CONSUMERS = f"t{NN}_admins", f"t{NN}_pii_readers", f"t{NN}_consumers"

# COMMAND ----------

# Entitlements live in a table, not in code. One user can have several countries.
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {C}.gov.country_entitlements (
  user_email STRING COMMENT 'Login of the entitled user',
  country    STRING COMMENT 'Country whose rows the user may see'
) COMMENT 'Row-level security mapping. Grain: one row per user and country.'
""")

# Row filter: admins see every row, everyone else sees only the countries mapped to them.
spark.sql(f"""
CREATE OR REPLACE FUNCTION {C}.gov.country_filter(row_country STRING)
RETURNS BOOLEAN
COMMENT 'Row filter on user country'
RETURN is_account_group_member('{ADMINS}')
    OR EXISTS (SELECT 1 FROM {C}.gov.country_entitlements e
               WHERE e.user_email = session_user() AND e.country = row_country)
""")

# Partial mask: keeps the first letter and the domain.
spark.sql(f"""
CREATE OR REPLACE FUNCTION {C}.gov.mask_email(raw_email STRING)
RETURNS STRING
COMMENT 'Partial mask for contact data'
RETURN CASE
  WHEN raw_email IS NULL OR is_account_group_member('{PII}') THEN raw_email
  ELSE concat(left(raw_email, 1), '***@', split_part(raw_email, '@', 2)) END
""")

# Full redaction: free text can contain anything, so no part of it is safe to show.
spark.sql(f"""
CREATE OR REPLACE FUNCTION {C}.gov.mask_free_text(raw_text STRING)
RETURNS STRING
COMMENT 'Full redaction for free text'
RETURN CASE
  WHEN raw_text IS NULL OR is_account_group_member('{PII}') THEN raw_text
  ELSE '[REDACTED]' END
""")

# COMMAND ----------

# Governed tags are account-level objects, so dev and prod share them.
GOVERNED_TAGS = {
    "sensitivity": ["public", "internal", "restricted"],
    "pii_type": ["none", "contact", "name", "free_text"],
    "medallion_layer": ["landing", "bronze", "silver", "gold", "support"],
}
for key, values in GOVERNED_TAGS.items():
    allowed = ", ".join(f"'{v}'" for v in values)
    try:
        spark.sql(f"CREATE GOVERNED TAG {key} DESCRIPTION 'Project Meridian classification' VALUES ({allowed})")
        print(f"Created governed tag {key}")
    except Exception as e:
        if "ALREADY_EXISTS" in str(e).upper().replace(" ", "_"):
            print(f"Governed tag {key} already exists")
        else:
            print(f"ACTION NEEDED: could not create {key} from SQL. Create it in Catalog > Govern > "
                  f"Governed Tags with values {values}. Reason: {str(e)[:200]}")

LAYERS = {"landing": ("landing", "restricted"), "bronze": ("bronze", "restricted"),
          "silver": ("silver", "restricted"), "gold": ("gold", "internal"),
          "gov": ("support", "restricted"), "ops": ("support", "internal")}
for schema, (layer, sensitivity) in LAYERS.items():
    spark.sql(f"SET TAG ON SCHEMA {C}.{schema} medallion_layer = {layer}")
    spark.sql(f"SET TAG ON SCHEMA {C}.{schema} sensitivity = {sensitivity}")

# COMMAND ----------

# Least privilege: consumers get Gold and nothing else.
try:
    spark.sql(f"GRANT USE CATALOG ON CATALOG {C} TO `{CONSUMERS}`")
    spark.sql(f"GRANT USE SCHEMA, SELECT ON SCHEMA {C}.gold TO `{CONSUMERS}`")
    print(f"Gold granted to {CONSUMERS}")
except Exception as e:
    print(f"ACTION NEEDED: create the group {CONSUMERS}, then rerun. Reason: {str(e)[:200]}")

for g in (ADMINS, PII):
    member = spark.sql(f"SELECT is_account_group_member('{g}') AS m").first()["m"]
    print(f"Current user in {g}: {member}")
