# Databricks Free Edition runbook

Status: notebooks 00 to 04 ran in Databricks Free Edition on Dec 21, 2026.
Evidence: `results/databricks-run-2026-12-21.md`. Catalog `nikhil_lab` was
created Dec 20, 2026 and verified again after the run.

## Guardrails

- Synthetic data only. No employer, client, or personal data.
- Serverless compute only. Do not create always-on resources.
- Run one notebook at a time. Save printed checks before moving on.
- Stop if a table already exists with unexpected data.
- Stop if Free Edition quota, identity verification, or permissions block a
  step. Record the exact message instead of working around it silently.
- Do not quote a Databricks number until it matches saved output.

## Run order

1. Notebook `00_setup_synthetic_bronze.py`
   - Creates `nikhil_lab.bronze.orders_raw`.
   - Creates `nikhil_lab.bronze.order_updates_raw`.
   - Save row counts and defect counts.
2. Notebook `01_silver_quality_quarantine.py`
   - Creates `nikhil_lab.silver.orders_quarantine`.
   - Creates `nikhil_lab.silver.order_updates_valid`.
   - Creates `nikhil_lab.silver.orders_valid_deduped`.
   - Save quarantine reason counts and dedupe counts.
3. Notebook `02_delta_merge_scd2.py`
   - Creates `nikhil_lab.silver.orders_current`.
   - Creates `nikhil_lab.silver.accepted_order_updates`.
   - Creates `nikhil_lab.silver.orders_history_scd2`.
   - Save current count, accepted update count, history count, current SCD2
     count, duplicate current id check, and replay rejection count.
4. Notebook `03_gold_metrics_liquid_clustering.py`
   - Creates `nikhil_lab.gold.daily_order_metrics` with liquid clustering.
   - Runs `OPTIMIZE` and `DESCRIBE DETAIL`.
   - Save reconciliation diff and benchmark query output.
5. Notebook `04_genie_eval_dashboard_queries.py`
   - Creates gold views and `nikhil_lab.gold.genie_eval_results`.
   - Save dashboard query outputs.
6. Genie evaluation
   - Create a Genie Agent on `nikhil_lab.gold.daily_order_metrics` and gold
     views.
   - Add metric definitions: recognized revenue is delivered orders only,
     refund rate uses current orders as denominator, last 30 order days means
     the last 30 days present in the dataset.
   - Run all 30 questions from `evals/genie_questions.json`.
   - Save question, expected answer, Genie answer, generated SQL, score, and
     failure note for every question.
7. Bundle validation, only after manual proof
   - Configure a Databricks CLI profile locally. Do not commit host secrets.
   - Run `databricks bundle validate -t dev`.
   - Deploy only after Nikhil approves the exact resources.
8. Lakeflow pipeline, only after notebook proof
   - Review `pipelines/orders_pipeline.py` against the workspace runtime.
   - Confirm target catalog and schema behavior before starting the pipeline.

## Screenshots to capture

Capture clean screenshots with no email, account id, token, or personal URL
query string visible.

1. Catalog Explorer showing `nikhil_lab.bronze`, `silver`, and `gold`.
2. Bronze tables with row counts.
3. Quarantine table grouped by reason.
4. Silver current table status summary.
5. SCD2 history for one order with multiple versions.
6. Gold daily metrics table and `DESCRIBE DETAIL` output.
7. Reconciliation query showing diff 0.00, if the workspace run confirms it.
8. Genie Agent with one correct answer and generated SQL.
9. Genie evaluation results table with real score.
10. Lakeflow Job graph after bundle deploy, if approved and successful.
11. Dashboard built from gold views.

## Checks to save

Save a dated evidence folder outside the public repo first, then copy only
clean, approved evidence into the repo.

- Notebook printed outputs for 00 to 04
- Query history links or exported results for reconciliation queries
- Genie generated SQL for all 30 questions
- Bundle validate output
- Job run id and task durations, if a job is deployed
- Any blocker message from Free Edition quota or identity verification

## Cost and quota guardrails

- Keep data at the designed synthetic scale.
- Do not schedule the job until manual runs pass.
- Do not enable continuous pipeline mode for this lab.
- Stop after each notebook and check that no compute is left running.
- If quota is exhausted, wait for reset and record the limit as a finding.

## Cleanup

Cleanup is destructive, so it needs explicit approval first.

Approved cleanup options:

- Drop lab tables only, keep `nikhil_lab` catalog and schemas.
- Drop `nikhil_lab.bronze`, `nikhil_lab.silver`, and `nikhil_lab.gold`.
- Drop the full `nikhil_lab` catalog after confirming no other lab work uses it.

Do not touch `workspace.default`, `system`, or `samples` during cleanup.
