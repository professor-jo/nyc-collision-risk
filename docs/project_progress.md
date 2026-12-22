# Project Progress

| Phase | Goal | Status |
|-------|------|--------|
| P0: Cloud Foundations | Set up a secure, reproducible AWS environment | ✅ Complete |
| P1: Batch Data Ingestion | Collect NYC collision data automatically and store it safely | ✅ Complete |
| P2: Silver Layer | Turn raw, duplicated JSON into a clean, queryable Iceberg table | ✅ Core implementation complete |
| P3: Pipeline Orchestration | Run ingestion and Silver as one scheduled, safe pipeline | ✅ Complete |
| P4: Gold Layer & SQL Analysis | Model Silver as a star schema in Redshift and answer the four analysis questions | ✅ Complete |
| P5: Streaming | Live traffic and weather through Kinesis | 🟡 In progress (not yet tracked here) |
| P6: Collision Risk Model | Predict the chance of a crash per H3 res-8 cell and hour | 🟡 In progress |

`infra/infra/infra_stack.py` holds P0–P4 in one CDK stack. P5 lives in `infra/infra/streaming_stack.py`.

---

## P0 — Cloud Foundations Completion Checklist

**Status: ✅ Complete**

### Checklist

#### Infrastructure as Code

- [x] Set up an AWS CDK app in Python.
- [x] Define all infrastructure in a single CDK stack.
- [x] Pass environment-specific settings (budget email) as CDK context.
- [x] Pin CDK and test dependencies.

#### Storage

- [x] Create Bronze, Silver and Gold S3 buckets.
- [x] Enable S3-managed encryption.
- [x] Require HTTPS for all bucket access.
- [x] Block all public access.
- [x] Enable versioning and expire old versions after 30 days.
- [x] Retain buckets if the stack is deleted.

#### Access & Cost Control

- [x] Use IAM Identity Center (SSO) instead of IAM users or long-lived access keys.
- [x] Grant service permissions in the stack as each service is added.
- [x] Create an AWS Budgets email alert when monthly spend passes $5.
- [x] Tag resources for the project.

#### Testing

- [x] Unit-test security, retention, tagging and budget settings before deployment.

---

### Final Outcome

**P0 — Cloud Foundations: COMPLETE ✅**

Built a secure, reproducible AWS foundation defined entirely in code, with encrypted, private, versioned storage for each lakehouse layer and a spending alert.

**Key Technologies:** AWS CDK, Amazon S3, IAM Identity Center, AWS Budgets.

**Key Files:** `infra/app.py`, `infra/cdk.json`, `infra/infra/infra_stack.py`, `infra/tests/unit/test_infra_stack.py`.

**Next Phase:** P1 — Batch Data Ingestion.

---

## P1 — Batch Data Ingestion Completion Checklist

**Status: ✅ Complete**

### Checklist

#### Ingestion

- [x] Fetch collision records from the NYC Open Data API.
- [x] Ingest in time-budgeted batches with keyset pagination.
- [x] Validate records before upload.
- [x] Store raw JSON in S3 Bronze, organized by ingestion date.

#### Reliability

- [x] Track progress with a checkpoint stored in S3.
- [x] Advance the checkpoint only after an upload succeeds.
- [x] Prevent overlapping runs with a DynamoDB lock that expires.
- [x] Re-fetch the previous 14 days to capture late-arriving records.
- [x] Keep the lookback from moving the checkpoint, and upload only complete windows.

#### Automation & Monitoring

- [x] Run ingestion in AWS Lambda.
- [x] Schedule ingestion daily at 00:00 UTC with EventBridge.
- [x] Send email alerts for Lambda errors through CloudWatch and SNS.
- [x] Alert when the lookback stays incomplete three days in a row.

#### Build & Testing

- [x] Build the Lambda package reproducibly with pinned dependencies.
- [x] Unit-test checkpointing, recovery, batching, the lock, the handler and the lookback.
- [x] Document operation, deployment and limitations in the README.

---

### Final Outcome

**P1 — Batch Data Ingestion: COMPLETE ✅**

Built an automated, incremental, serverless pipeline that collects NYC collision data every day and preserves it unchanged in S3 Bronze, recovering safely from failures and late-arriving records.

**Key Technologies:** AWS Lambda, Amazon EventBridge, Amazon DynamoDB, Amazon S3, Amazon CloudWatch, Amazon SNS, NYC Open Data API.

**Key Files:** `ingestion/lambda_handler.py`, `ingestion/ingest_collisions.py`, `ingestion/checkpoint.py`, `ingestion/lock.py`, `ingestion/lookback_collisions.py`, `ingestion/config.py`, `scripts/build_lambda_package.sh`, `tests/`.

**Next Phase:** P2 — Silver Layer.

---

## P2 — Silver Layer Completion Checklist

**Status: ✅ Core Implementation Complete**

### Checklist

#### Architecture & Infrastructure

- [x] Profile Bronze schema and duplicates.
- [x] Design Bronze-to-Silver ETL architecture.
- [x] Define Silver schema and transformation rules.
- [x] Provision AWS Glue infrastructure using CDK.
- [x] Configure IAM permissions for Bronze and Silver S3 buckets.
- [x] Create Glue Data Catalog database.
- [x] Deploy Glue PySpark ETL job.
- [x] Configure Apache Iceberg integration.

#### Data Extraction & Transformation

- [x] Read Bronze JSON files recursively from S3.
- [x] Track source files and S3 modification timestamps.
- [x] Convert dates, coordinates, and injury counts into appropriate data types.
- [x] Generate temporal features (hour, day of week, month).
- [x] Implement data quality validation.
- [x] Flag invalid coordinates and critical errors.
- [x] Deduplicate records using `collision_id`.
- [x] Implement deterministic source-version ordering.

#### Iceberg & Incremental Processing

- [x] Create Silver Apache Iceberg table.
- [x] Store processed data as Parquet in S3.
- [x] Partition records by crash month.
- [x] Implement incremental `MERGE INTO`.
- [x] Insert new records and update newer collision versions.
- [x] Validate persisted record uniqueness.
- [x] Verify idempotency through repeated Glue executions.

#### H3 Geographic Enrichment

- [x] Implement H3 coordinate conversion.
- [x] Generate `h3_res8` and `h3_res9` identifiers.
- [x] Handle missing and invalid coordinates.
- [x] Configure H3 dependency in Glue.
- [x] Evolve Iceberg schema and backfill existing records.
- [x] Validate H3 geographic coverage and consistency.

#### Athena & Integration Testing

- [x] Configure Athena query-result storage.
- [x] Query Silver Iceberg table using SQL.
- [x] Verify record counts and uniqueness.
- [x] Validate missing and invalid fields.
- [x] Execute H3 geographic hotspot aggregation.
- [x] Verify Iceberg schema and monthly partitioning.
- [x] Confirm Parquet storage and ZSTD compression.
- [x] Successfully execute end-to-end Glue ETL pipeline.

#### Follow-ups

- [ ] Persist quarantined records. They are counted but not saved anywhere.
- [ ] Define the Athena query-result location in CDK. It is currently set only in the console.
- [ ] Publish an explicit Silver column list, so new Bronze fields can't break `MERGE INTO`.
- [ ] Investigate the ~2,000 Bronze records stored outside an `ingestion_date=` folder.
- [ ] Update the README's "What Silver must do" section to the `source_version_at` ordering.

---

### Final Outcome

**P2 — Silver Layer: COMPLETE ✅**

Built and deployed an AWS Glue PySpark ETL pipeline that transforms raw NYC collision data from Amazon S3 Bronze into a validated, deduplicated, and geographically enriched Apache Iceberg Silver table.

**Latest Run:** 31,296 Bronze records → 8,275 unique collisions, 0 duplicates. All 8,030 collisions with usable coordinates have H3 cells. The remaining 245 have missing or out-of-bounds coordinates.

**Key Technologies:** AWS Glue, PySpark, Amazon S3, Apache Iceberg, AWS Glue Data Catalog, Amazon Athena, H3, AWS CDK.

**Key Files:** `glue/silver_collisions.py`, `docs/p2_silver_design.md`, `infra/infra/infra_stack.py`, `scripts/inspect_bronze_schema.py`, `scripts/inspect_bronze_duplicates.py`.

**Next Phase:** P3 — Pipeline Orchestration with AWS Step Functions.

---

## P3 — Pipeline Orchestration Checklist

**Status: ✅ Complete**

### Checklist

#### Design

- [x] Inspect existing P1 Lambda/EventBridge triggers and P2 Glue inputs/outputs.
- [x] Define pipeline run ID, date window, watermark and replay/backfill parameters.
- [x] Design state transitions and success/failure contracts.
- [x] Decide how to prevent overlapping runs and duplicate processing.

#### Build

- [x] Return a structured result from the ingestion Lambda and raise `IngestionLockHeld` instead of returning 409.
- [x] Run the lookback only on the final catch-up loop.
- [x] Add a backfill mode that fetches a date range without moving the watermark.
- [x] Set Glue `MaxConcurrentRuns = 1`.
- [x] Build the Step Functions state machine with the pipeline lock, catch-up loop and Silver gate.
- [x] Point the daily EventBridge rule at the state machine instead of the Lambda.
- [x] Add SNS failure notification and an `ExecutionsFailed` alarm.
- [x] Test scheduled, replay and failure runs end to end on AWS.

#### Follow-ups

- [x] Run a successful backfill on AWS before P6.1 depends on it. So far only the reversed-dates failure path has run there; the success path is covered by unit tests.
  - 2026-12-22: the 2023-01 to 2026-09 backfill ran with 1,000-record pages, followed by a replay to rebuild Silver. Silver holds 354,861 rows with 0 duplicate `collision_id`s, and every month from 2023-01 to 2026-12 is present.
- [ ] Pass `--PIPELINE_RUN_ID` to the Glue job, so a Silver run can be traced to its execution.
- [ ] EventBridge names scheduled executions with a generated ID, not `scheduled-<run_date>` as the design proposed, so duplicate-name protection doesn't apply. The pipeline lock still prevents overlap.
- [ ] Exercise a real lock conflict and a real Glue failure on AWS. Both are covered by `test-state` and unit tests.

---

### Final Outcome

**P3 — Pipeline Orchestration: COMPLETE ✅**

A Step Functions workflow runs every day at 00:00 UTC: pipeline lock, up to 5 ingestion attempts, lookback, Silver only when Bronze changed, then lock release, with SNS alerts on failure.

**Scheduled runs (checked 2026-12-21):** daily since 2026-11-10, 40 succeeded and 2 failed. Both failures (2026-12-08 and 2026-12-20) were NYC Open Data API timeouts. The lock was released, an alert was sent, and the next day's run caught up from the watermark.

**Key Technologies:** AWS Step Functions, Amazon EventBridge, AWS Lambda, AWS Glue, Amazon DynamoDB, Amazon SNS, Amazon SQS, Amazon CloudWatch.

**Key Files:** `infra/infra/infra_stack.py`, `ingestion/lambda_handler.py`, `ingestion/lookback_collisions.py`, `docs/p3_orchestration_design.md`, README [AWS test results](../README.md#aws-test-results).

**Next Phase:** P4 — Gold Layer and SQL Analysis.

---

## P4 — Gold Layer & SQL Analysis Checklist

**Status: ✅ Complete**

### Checklist

#### Warehouse

- [x] Provision Redshift Serverless (4 RPU base and max) with CDK, reachable only from listed developer CIDRs.
- [x] Keep the admin password in Secrets Manager and create a dedicated `dbt_user`.
- [x] Read Silver through a Redshift Spectrum external schema on the Glue catalog.
- [x] Turn the public endpoint off by default (`-c redshift_public=true` for a dbt session).

#### dbt Models

- [x] Scaffold the dbt project and Redshift profile.
- [x] Staging: `stg_collisions`, a late-binding view over Silver.
- [x] Gold star schema: `fact_collision`, `dim_time`, `dim_location` (H3 res 9), `dim_factor` and `bridge_collision_factor`.
- [x] Marts: temporal, hotspots, severity and contributing factors.
- [x] Describe every model's grain, keys and caveats.

#### Testing & Verification

- [x] 19 data tests: not-null and unique keys on the source, staging and every Gold table, and four relationship tests between the fact, the bridge and the dimensions.
- [x] `dbt build` on Redshift: 29 of 29 passed (2026-12-21).
- [x] Reconcile the marts against `fact_collision` by hand: row counts, injuries, deaths and severity shares.

#### Analysis

- [x] Answer the four domain questions, with queries in `dbt/nyc_collision_analytics/analyses/`.
- [x] Write up findings and materialization notes in `docs/p4_sql_findings.md`.

#### Follow-ups

- [ ] Add mart tests: totals match `fact_collision`, counts are never negative, severity shares sum to 100.
- [ ] Treat `Does Not Apply` and `Unspecified` as placeholders in `mart_collision_factors`, and update its comment.
- [ ] Rebuild Gold after the daily pipeline. Today `dbt build` is run by hand.

---

### Final Outcome

**P4 — Gold Layer & SQL Analysis: COMPLETE ✅**

Silver now feeds a tested Redshift star schema and four analytical marts, built with dbt.

**Latest Build:** 18,598 collisions (2026-10-01 to 2026-12-17) at every layer. `dbt build` passed 29 of 29.

**Headline findings:** collisions peak at 17:00, but night has the most deaths (16 of 40). Unsafe speed kills at 11 times the rate of driver inattention. Pedestrians account for 17 of the 40 deaths. At H3 res 9, 11 weeks of data are too sparse to rank single cells, so P6 should roll up to res 8 or wait for backfilled history.

**Key Technologies:** Amazon Redshift Serverless, Redshift Spectrum, dbt (dbt-redshift), AWS Glue Data Catalog, H3.

**Key Files:** `dbt/nyc_collision_analytics/models/`, `dbt/nyc_collision_analytics/analyses/`, `docs/p4_sql_findings.md`, `dbt/setup/01_dbt_user.sql`.

**Next Phase:** P6 — Collision risk modelling on the Gold tables.

---

## P6 — Collision Risk Model Checklist

**Status: 🟡 In progress**

### Checklist

#### P6.1 Label, History, Weather and Budget

- [x] Decide the label: whether an H3 res-8 cell has at least one crash in an hour. At res 8, 0.84% of cell-hours have a crash (1,141 cells × 34,465 hours); at res 9 it's 0.15%, too sparse to learn from.
- [x] Backfill collision history from 2023-01 to 2026-09 with 1,000-record pages. Silver holds 354,861 rows with no duplicate `collision_id`s.
- [x] Ingest hourly Open-Meteo weather (UTC) for five borough points into Bronze with a daily Lambda and a yearly backfill, and publish `silver_weather_hourly` in New York local time with Glue Data Quality gating the write. Each borough has 34,868 local hours, with the 4 November fall-back hours merged. 100% of crashes from 2023-01-01 to 2026-12-15 match a weather hour.
- [x] Create the `nyc-risk-sp6` budget: $10 a month on SageMaker, email at 80%.

#### P6.2 Training Table

- [x] Build `int_cell_hour_spine`: every cell × every hour from 2023-01-01 up to 2026-12-01, crash or not. 1,140 cells × 34,316 hours = 39,120,240 rows, holding all 330,513 crashes in the window; 0.833% positive.
- [x] Build `ml_cell_hour_features`: 7- and 28-day crash counts ending a week before the predicted hour, a 52-week same-hour-of-week crash rate, calendar fields and Manhattan weather. 28,970,820 rows from 2024-01-07 00:00 to 2026-11-30 23:00, 0.817% positive, no null history or weather. Built in about 1 minute; `assert_spine_complete` and `assert_no_future_leakage` pass.
- [ ] Sample the "no crash" rows for training and export the table to S3 as Parquet.

#### Limitations

- Training uses observed weather, but live scoring will use a forecast, so the model will see noisier weather in production than in training.
- One Manhattan grid point stands in for citywide weather.

