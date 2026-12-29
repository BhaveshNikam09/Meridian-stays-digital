# Project Meridian: Meridian Stays Digital (Package 14)

Business unit: engagement funnel to booking. Source: `samples.wanderbricks`. Platform: Databricks Free Edition.

One bundle deploys the project. One job runs governance setup, landing, the Bronze to Gold pipeline, metric views, column classification, a quality gate and a run log.

## Run it

1. In the SQL Editor: `CREATE CATALOG IF NOT EXISTS meridian_t14_dev;`
2. In Settings > Identity and access > Groups, create `t14_admins`, `t14_pii_readers` and `t14_consumers`. Add yourself to `t14_admins` only.
3. Check that this returns `true`: `SELECT is_account_group_member('t14_admins');`
4. Deploy and run:

```
databricks auth login --host https://<your-workspace-url>
databricks bundle validate
databricks bundle deploy
databricks bundle run meridian_job
```

Each run lands the next batch, 1 to 6. Run it three times for the Phase 1 evidence.

If your trainee number is not 14, change `bundle.name` and `variables.trainee` in `databricks.yml`.
If your warehouse is not called "Serverless Starter Warehouse", change the `warehouse_id` lookup there too.

The steps that need the user interface are in `docs/manual_steps.md`.

## Data profile (28 December 2026)

- clickstream: 100,000 rows. Event times run from 2025-09-04 23:26:48 to 23:27:01, which is about 13 seconds. No event key. Events are search, view, click and filter, spread evenly over desktop, mobile and tablet.
- reviews: 99,793 rows, 2023-03-11 to 2025-07-31. Has a soft-delete flag. `review_id` is not a key: it has only 1,000 distinct values. 476 rows have no rating or no comment.
- users: 124,509 rows, registered 2022-10-01 to 2025-07-30. 62,542 business and 61,967 individual. `user_id` is unique. 124 rows have no email or no country.
- properties: 18,163 rows. `property_id` is unique.
- bookings: 72,247 rows, created 2022-12-08 to 2025-07-30. `booking_id` is unique.

Keys and missing values were checked with `src/queries/00_data_profile.sql`. No table has a missing user or property reference.

System tables, tested on 28 December 2026: `billing.usage`, `lakeflow.jobs`, `lakeflow.job_run_timeline`, `lakeflow.pipeline_update_timeline`, `query.history` and `access.table_lineage` were readable but returned no rows.

Two facts shaped the design:

- The clickstream has no booking event, so conversion must come from the bookings table.
- Every click happened after the last booking and within 13 seconds. See deviation 1.

## Design note

- `fct_sessions`: one row per user session.
- `fct_reviews`: one row per review.
- `dim_user`: one row per user and version (SCD Type 2 on user type). Shared by both facts.
- `dim_property`: one row per property (SCD Type 1). Shared by both facts.
- Row-filter dimension: user country, stored on both facts and on `dim_user`.
- Sensitive columns: user email and review comment. User name stays in Silver and never reaches Gold.

```mermaid
erDiagram
  dim_user ||--o{ fct_sessions : user_version_key
  dim_user ||--o{ fct_reviews : user_version_key
  dim_property ||--o{ fct_sessions : property_id
  dim_property ||--o{ fct_reviews : property_id
```

## Silver contract

Naming: business names in snake_case. Times end in `_at`, dates in `_date`, technical columns start with `_`.
Types: Bronze stores text. Silver casts with `try_cast`, so a bad value becomes NULL and is caught by a rule.

Rules and actions:

- Drop the row and quarantine it: missing key, unknown event type, invalid time, rating outside 0 to 5, negative amount or price, duplicate. Such rows would make a KPI wrong.
- Keep the row and record it: unknown device, missing property, check-out before check-in. The row is still useful.
- Fail the update: a row without a source file or batch number. Lineage would be broken.

Uniqueness: one row per event_id, review_key, booking_id, property_id, and user_id with version.
`event_id` is a hash of the event's content, because the source has no key.
`review_key` is a hash of review_id, booking_id, user_id, property_id and creation time, because review_id repeats in the source. The quality gate found this: it stopped a run in which 19.5% of the reviews were quarantined.
History: user type is SCD Type 2. Everything else keeps the latest version.
Reconciliation: Bronze rows = Silver rows + `ops.quarantine` rows, for every entity. The gate checks this on each run.

One row can break several rules, so the expectation counts can add up to more than the number of dropped rows.

## Advanced challenges

1. Sessionisation. `lag` finds the previous event of the user, a gap of more than 30 minutes marks a new session, and a running sum numbers the sessions. The table is recomputed from all events, so a session that crosses two batches stays one session.
2. Nested data. Bronze keeps metadata as raw JSON text. Silver reads known keys with `get_json_object`, turns missing ones into `unknown`, and keeps new keys in `metadata_extra`. The simulator removes some keys and adds `app_version` from batch 3 to prove it.
3. Attribution and soft deletes. Last touch: a booking belongs to the user's latest session that started before it, if it came within 24 hours after the session ended. Each booking counts once. Deleted reviews stay in the fact with a flag, are left out of the average rating, and lose their comment.

Point-in-time joins: facts join to the user version valid at event time. The first version is open-ended, so older events also find a version. User types change in batches 2 and 3, and some users change in both, which gives them three versions.

## KPI definitions

In `gold.mv_engagement`:

- Active users: distinct users with a session.
- Sessions: number of sessions.
- Events per session: total events / total sessions.
- Search to view rate: sessions with a view after a search / sessions with a search.
- Search to booking rate: sessions with a search, then a view, then a booking / sessions with a search.
- Attributed bookings: bookings credited to a session.

In `gold.mv_reviews`:

- Average rating: average over reviews that are not deleted.
- Deleted review share: deleted reviews / all reviews.

There are two metric views because the two facts have different grains. One view over both would double count.

## Security model

| Who | Rows | Email and review comment | Layers |
|---|---|---|---|
| `t14_admins` | All | Masked | All (workspace admin) |
| `t14_admins` and `t14_pii_readers` | All | Clear | All (workspace admin) |
| Any other user | Only the countries listed for them in `gov.country_entitlements` | Masked | Depends on grants |
| `t14_consumers` | As above, by entitlement | Masked | Gold only |

Email shows only the first letter and the domain. Review comments are fully redacted.

The filter and masks are part of the pipeline's table definitions, because an ALTER on a pipeline table can be reverted by the pipeline.
The pipeline reads only Silver, which has no filter, so Gold cannot be filtered by the identity that refreshes it. The quality gate reads Gold, so its first check confirms that the job's identity sees all rows.
The AI/BI dashboards use no embedded credentials, so each viewer's own filter and masks apply. Power BI signs in as the person who refreshes it, so the imported data has that person's filter and masks.
Bronze and Silver columns are tagged but not masked. Masks there could write masked values into Gold. They are protected by having no consumer grants.

## Design decisions

- One pipeline for all layers, because Free Edition allows one active pipeline per type.
- Two targets with separate catalogs. `dev` is `meridian_t14_dev` with paused schedules, and `prod` is `meridian_t14` with an active schedule. Two targets in one catalog would compete for the same tables.
- The bundle owns the schemas and the volume. Only the catalog is created by hand. If the Section 5 script already created the schemas, bind each one before you deploy, for example `databricks bundle deployment bind gold meridian_t14.gold -t prod`.
- Silver and Gold are materialized views. With this data volume a recompute is cheap, and sessions need all events of a user. Bronze and the user changes are streaming tables, so they read only new files.
- The first batch holds one month of clicks plus the older history of reviews and bookings.

## Deviations from the brief

1. Clickstream times are simulated. The source has 13 seconds of events, all after the last booking, so sessions and attribution cannot be shown with the original times. The landing simulator spreads the events of the 4,000 most active users over January to June 2025. For 70% of those with a booking in that period, the last click is placed 5 to 120 minutes before it. User, property, event type and order do not change, and the original time is kept in `source_timestamp`. **Conversion figures therefore show that the logic works. They are not a finding about customers.**
2. The simulator removes the device or referrer key from about 2% of events each, and adds a new key to about 20% from batch 3.
3. System tables were readable on 28 December 2026 but returned no rows. The operations dashboard reads the Jobs API, the Query History API, the pipeline event log and the gate results from the `ops` schema. `src/queries/04_evidence_queries.sql` ends with a query that checks the system tables again.
4. The Power BI report has a second page with operations data, in addition to the page that the brief asks for.
5. The documentation lists `SCHEMA_NAME` in `information_schema.column_masks`, but this workspace has `table_schema`. The code uses `table_schema`.
6. A third group, `t14_consumers`, was added to show the Gold-only grant.

## Documentation used

- https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
- https://docs.databricks.com/aws/en/discover/wanderbricks-dataset
- https://docs.databricks.com/aws/en/dev-tools/bundles/resources
- https://docs.databricks.com/aws/en/dev-tools/bundles/workspace
- https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-materialized-view
- https://docs.databricks.com/gcp/en/ldp/developer/ldp-python-ref-apply-changes
- https://docs.databricks.com/aws/en/data-governance/unity-catalog/filters-and-masks/manually-apply
- https://docs.databricks.com/aws/en/admin/governed-tags/manage-governed-tags
- https://docs.databricks.com/aws/en/uc-semantics/metric-views/yaml-reference
- https://docs.databricks.com/aws/en/designer/production
