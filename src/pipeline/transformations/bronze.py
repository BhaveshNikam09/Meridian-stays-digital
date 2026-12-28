"""Bronze: append-only streaming tables, one per entity.

Every business column is read as text. A wrong type therefore cannot break ingestion, and Silver decides
what is valid. Clickstream metadata stays as raw JSON text, so new keys never need a schema change here.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("meridian.catalog")
VOLUME = spark.conf.get("meridian.volume_root")

ENTITIES = {
    "clickstream": "user_id, property_id, event, timestamp, source_timestamp, metadata",
    "reviews": "review_id, booking_id, user_id, property_id, rating, comment, is_deleted, created_at, updated_at",
    "bookings": "booking_id, user_id, property_id, check_in, check_out, guests_count, total_amount, status, "
                "created_at, updated_at",
    "users": "user_id, email, name, country, user_type, created_at, is_business, company_name, effective_at",
    "properties": "property_id, host_id, destination_id, title, property_type, base_price, max_guests, "
                  "bedrooms, bathrooms, created_at",
}


def bronze_table(entity, columns):
    ddl = ", ".join(f"`{c.strip()}` STRING" for c in columns.split(","))

    @dp.table(
        name=f"{CATALOG}.bronze.{entity}",
        comment=f"Raw {entity} exactly as landed. Append-only. Grain: one row per landed record.",
    )
    def load():
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("rescuedDataColumn", "_rescued_data")
            .schema(ddl)
            .load(f"{VOLUME}/{entity}/")
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_batch_no", F.regexp_extract("_source_file", r"batch_(\d+)", 1).cast("int"))
        )


for entity, columns in ENTITIES.items():
    bronze_table(entity, columns)
