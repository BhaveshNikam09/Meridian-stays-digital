# Evidence checklist

Save screenshots in `docs/evidence`. Tick each item when the file is there.

Phase 0
- [ ] p0_catalog_schemas_volume.png
- [ ] p0_data_profile.png (`src/queries/00_data_profile.sql`), with the result in the README

Phase 1
- [ ] p1_volume_three_batches.png
- [ ] p1_pipeline_graph.png
- [ ] p1_rows_per_batch.png, p1_history.png, p1_time_travel.png (`src/queries/04_evidence_queries.sql`)

Phase 2
- [ ] p2_expectations.png
- [ ] p2_reconciliation.png
- [ ] p2_scd2_versions.png
- [ ] p2_visual_data_prep_canvas.png, p2_visual_data_prep_code.png, p2_visual_data_prep_output.png

Phase 3
- [ ] p3_pipeline_all_layers.png
- [ ] p3_metric_view.png
- [ ] p3_metric_view_reconciliation.png (output of the metric_views task)

Phase 4
- [ ] p4_governed_tags.png (Catalog > Govern > Governed Tags must list sensitivity, pii_type and medallion_layer)
- [ ] p4_mask_audit.png (output of the classify_columns task)
- [ ] p4_row_filter_before.png, p4_row_filter_after.png
- [ ] p4_email_mask_before.png, p4_email_mask_after.png
- [ ] p4_comment_mask_before.png, p4_comment_mask_after.png

Phase 5
- [ ] p5_bundle_validate.png, p5_bundle_deploy.png
- [ ] p5_job_success.png, p5_job_failed.png, p5_job_repaired.png

Phase 6
- [ ] p6_saved_queries.png (three)
- [ ] p6_kpi_dashboard.png, p6_kpi_dashboard_restricted.png

Phase 7
- [ ] p7_operations_run_health.png, p7_operations_cost_usage.png

Phase 8
- [ ] p8_genie_configuration.png, p8_genie_benchmark.png, p8_genie_six_tests.png

Phase 9
- [ ] p9_powerbi_report.png, p9_powerbi_reconciliation.png, p9_powerbi_restricted_refresh.png

Phase 10
- [ ] p10_scheduled_run.png
