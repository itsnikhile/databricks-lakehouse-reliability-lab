# LinkedIn proof map

Status: mapping only. No draft posts yet.
Rule: GitHub first, workspace evidence second, LinkedIn only after numbers and
screenshots match saved output.

| Future post angle | Repo evidence | Screenshot needed | Exact number source |
| --- | --- | --- | --- |
| Bad rows should be quarantined, not silently dropped | `notebooks/01_silver_quality_quarantine.py`, `results/results.json` | Quarantine reasons grouped in Catalog or SQL Editor | Databricks quarantine count 490 |
| Duplicate CDC events are normal, dedupe must be explicit | `src/lakehouse_reliability_lab/engine.py`, notebook 01 checks | Valid rows before dedupe and deduped row count | Databricks dedupe check, 300 removed |
| A MERGE without a stale guardrail will rewrite history | `notebooks/02_delta_merge_scd2.py`, `sql/02_delta_merge_scd2.sql` | Accepted updates and replay rejection query | Databricks replay rejection 1,800, stale or duplicate rejected 330 derived |
| Current state is not history, SCD Type 2 proves both | `silver.orders_current`, `silver.orders_history_scd2` | One order with multiple SCD2 versions | Databricks history rows 13,470 and current rows 12,100 |
| Gold metrics must reconcile to silver or they are decoration | Notebook 03 reconciliation query | Silver revenue, gold revenue, diff | Databricks reconciliation diff 0 |
| Liquid clustering needs a benchmark protocol, not a claim | Notebook 03 benchmark section, gold table detail | `DESCRIBE DETAIL` and query history | Repeated workspace query timings, median reported with caveat |
| Genie needs an evaluation set before business users trust it | `evals/genie_questions.json`, `gold.genie_eval_results` | Genie answer with generated SQL and eval results table | Real score across 30 workspace questions |
| Deployment should be code, with validation before deploy | `databricks.yml`, `resources/lakehouse_job.yml`, `resources/orders_pipeline.yml` | Bundle validate output and job graph, if deployed | Bundle validate result and job run id |
| Unity Catalog governance is part of engineering, not admin paperwork | `sql/01_unity_catalog_governance.sql` | Grants or row filter result, only if safely configured | Approved workspace grant check, no broad access claim |
| Lakeflow Designer versus code, same transform, different review path | Future Designer visual data prep plus notebook logic | Designer canvas and generated code | Same input and output row counts from both paths |

## Publication gate

Do not publish a post until all of these are true:

- The repo is public and the linked files render correctly.
- The screenshot shows the exact table or query named in the post.
- Every number matches saved Databricks output or `results/results.json`.
- Local simulation numbers are labeled as local if workspace numbers differ.
- Nikhil approves the exact post text and image.
