-- Phase 2 logical Delta control-plane schema.
-- Before execution, replace <catalog>.<schema> with an existing Unity Catalog
-- catalog and schema. Grant access using the platform's least-privilege model.
-- These tables use Delta, Databricks' default table format.
--
-- Logical keys are documented in docs/metadata-model.md. Delta does not enforce
-- these key constraints; validate them on publication and serialize writers.

CREATE TABLE IF NOT EXISTS <catalog>.<schema>.pipeline_definitions (
  pipeline_id STRING NOT NULL,
  definition_version STRING NOT NULL,
  metadata_schema_version STRING NOT NULL,
  metadata_json STRING NOT NULL,
  content_sha256 STRING NOT NULL,
  git_commit STRING,
  published_by STRING NOT NULL,
  published_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS <catalog>.<schema>.pipeline_assignments (
  environment_name STRING NOT NULL,
  pipeline_id STRING NOT NULL,
  definition_version STRING NOT NULL,
  enabled BOOLEAN NOT NULL,
  updated_by STRING NOT NULL,
  updated_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS <catalog>.<schema>.pipeline_runs (
  run_id STRING NOT NULL,
  pipeline_id STRING NOT NULL,
  environment_name STRING NOT NULL,
  definition_version STRING NOT NULL,
  metadata_schema_version STRING NOT NULL,
  code_revision STRING NOT NULL,
  status STRING NOT NULL,
  started_at TIMESTAMP NOT NULL,
  ended_at TIMESTAMP,
  databricks_job_id STRING,
  databricks_job_run_id STRING,
  records_read BIGINT,
  records_inserted BIGINT,
  records_updated BIGINT,
  records_rejected BIGINT,
  error_code STRING,
  error_message STRING
);

CREATE TABLE IF NOT EXISTS <catalog>.<schema>.pipeline_stage_runs (
  stage_run_id STRING NOT NULL,
  run_id STRING NOT NULL,
  stage_id STRING NOT NULL,
  attempt_number INT NOT NULL,
  status STRING NOT NULL,
  started_at TIMESTAMP NOT NULL,
  ended_at TIMESTAMP,
  records_read BIGINT,
  records_written BIGINT,
  error_code STRING,
  error_message STRING
);

CREATE TABLE IF NOT EXISTS <catalog>.<schema>.pipeline_state (
  environment_name STRING NOT NULL,
  pipeline_id STRING NOT NULL,
  source_id STRING NOT NULL,
  state_json STRING NOT NULL,
  last_successful_run_id STRING,
  updated_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS <catalog>.<schema>.pipeline_quality_results (
  quality_result_id STRING NOT NULL,
  run_id STRING NOT NULL,
  pipeline_id STRING NOT NULL,
  stage_id STRING NOT NULL,
  rule_id STRING NOT NULL,
  severity STRING NOT NULL,
  status STRING NOT NULL,
  rows_checked BIGINT,
  rows_failed BIGINT,
  threshold DOUBLE,
  measured_value STRING,
  evaluated_at TIMESTAMP NOT NULL,
  message STRING
);

-- Phase 8 append-only run log, written with blind INSERTs only (never UPDATE
-- or MERGE), so parallel load-group tasks cannot conflict on it. Created on
-- first use by the task runner with this definition. See docs/orchestration.md.
CREATE TABLE IF NOT EXISTS <catalog>.<schema>.pipeline_run_events (
  event_id STRING NOT NULL,
  event_type STRING NOT NULL,
  event_time TIMESTAMP NOT NULL,
  environment STRING NOT NULL,
  load_group STRING,
  job_run_id STRING NOT NULL,
  task_run_id STRING,
  pipeline_id STRING NOT NULL,
  definition_version STRING NOT NULL,
  layer STRING NOT NULL,
  target_table STRING NOT NULL,
  action STRING,
  rows_inserted BIGINT,
  rows_updated BIGINT,
  rows_deleted BIGINT,
  rows_quarantined BIGINT,
  target_version BIGINT,
  quality_status STRING,
  duration_ms BIGINT,
  error_class STRING,
  error_message STRING
);
