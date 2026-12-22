# Databricks Lakehouse Reliability Lab

A retail order CDC pipeline that proves reliability decisions with measured
checks, not feature lists.

Most lakehouse demos show a clean file moving from bronze to silver to gold.
Real pipelines break in less tidy ways: duplicate events, late updates, stale
replays, refunds, bad rows, and schema drift. This project builds those
problems into synthetic data on purpose, then proves how the pipeline handles
each one.

![Architecture](docs/assets/architecture-v3.gif)

Static architecture image: `docs/assets/architecture-v3.png`. Source diagram: `docs/assets/architecture.svg`.

![Measured results](docs/assets/results-visual-v2.gif)

## Status, stated plainly

- Databricks workspace run: notebooks 00 to 04 ran in order on serverless
  compute in Databricks Free Edition on Dec 21, 2026. Printed checks are
  saved in `results/databricks-run-2026-12-21.md`.
- Local proof engine: built and run separately. Local results are labeled
  as local and kept in `results/results.json`.
- Dashboard and Genie: AI/BI dashboard published Dec 21, 2026. Genie scored
  23.5 of 30, evidence in `results/genie-dashboard-2026-12-21.md`.
- Lakeflow Job: created directly through the Jobs API and run once on
  Dec 21, 2026, all 5 tasks SUCCESS. Evidence in
  `results/job-run-2026-12-21.md`.
- Lakeflow pipeline: created directly through the Pipelines API and run once
  on Dec 21, 2026, update COMPLETED, outputs in `nikhil_lab.pipeline`.
  Evidence in `results/pipeline-run-2026-12-21.md`.
- Not run yet: governance SQL, and bundle validate
  or deploy. Bundle validate timed out on the workspace files API, output in
  `results/bundle-validate-2026-12-21.txt`.
- LinkedIn: no post yet. Posts come after this repo is public and verified.

## What the Databricks run measured

Catalog `nikhil_lab`, synthetic data only, serverless compute.

| Check | Databricks result |
| --- | ---: |
| Bronze order rows | 12,790 |
| Bronze update rows | 1,800 |
| Quarantined bad rows | 490 |
| Duplicate bronze rows removed | 300 |
| Accepted order updates | 1,470 |
| Stale or duplicate updates rejected, derived | 330 |
| Current orders | 12,100 |
| SCD Type 2 history rows | 13,470 |
| SCD Type 2 current rows | 12,100 |
| Duplicate current order ids | 0 |
| SCD Type 2 interval overlaps | 0 |
| Replay updates that would be rejected | 1,800 |
| Gold daily metric rows | 4,834 |
| Silver recognized net revenue | 3,250,865.10 |
| Gold recognized net revenue | 3,250,865.10 |
| Recognized revenue reconciliation diff | 0 |

Liquid clustering was verified in table detail with clustering columns
`order_date` and `region`, and no partition columns. Catalog Explorer showed
bronze 2 tables, silver 7 objects, and gold 5 objects after the run.

One benchmark run printed region_date_filter 1835.24 ms, category_rollup
477.30 ms, and channel_refund_rate 452.95 ms. Single run timings on small
Free Edition data prove the measurement protocol, not a production speedup.

## What the local proof measured

Deterministic synthetic data, seed `20261221`, Python standard library only.

The local engine generates data with a seeded random generator and the notebooks use hash functions, so row counts match by design but values like revenue differ.

| Check | Local result |
| --- | ---: |
| Bronze order rows | 12,790 |
| Bronze update rows | 1,800 |
| Quarantined bad rows | 490 |
| Duplicate bronze rows removed | 300 |
| Updates applied to current state | 1,354 |
| New orders inserted from update stream | 100 |
| Stale or duplicate updates rejected | 346 |
| Current orders after MERGE logic | 12,100 |
| SCD Type 2 history rows | 13,454 |
| SCD Type 2 current rows | 12,100 |
| SCD Type 2 interval overlaps | 0 |
| Gold daily metric rows | 4,807 |
| Silver recognized net revenue | 4,164,073.60 |
| Gold recognized net revenue | 4,164,073.60 |
| Recognized revenue reconciliation diff | 0.00 |
| Genie expected answers prepared | 37 |
| Genie evaluation questions prepared | 30 |

Recognized revenue means delivered orders only. Cancelled and refunded
orders stay visible in status counts, but they do not count as recognized
revenue.

Quarantine reasons from the local run:

- missing_customer_id: 180
- non_positive_quantity: 120
- invalid_region: 90
- discount_out_of_range: 60
- missing_order_id: 40

The stale update count needs one honest note. The data design includes 250
stale replays and 80 duplicate update rows. The measured rejection count is
346 because 16 normal updates also arrive out of order for the same order and
lose to a newer update. That is the guardrail working as designed.

## Architecture

```text
Synthetic retail order CDC
  -> nikhil_lab.bronze.orders_raw
  -> nikhil_lab.bronze.order_updates_raw
  -> silver quality gate
       -> nikhil_lab.silver.orders_quarantine, bad rows with reason codes
       -> nikhil_lab.silver.orders_valid_deduped
       -> nikhil_lab.silver.order_updates_valid
  -> Delta MERGE with stale update guardrail
       -> nikhil_lab.silver.orders_current
       -> nikhil_lab.silver.orders_history_scd2
       -> nikhil_lab.silver.accepted_order_updates
  -> nikhil_lab.gold.daily_order_metrics, liquid clustered by order_date and region
  -> Genie evaluation, dashboard views, Lakeflow Job, Declarative Automation Bundle
```

## Design decisions

1. **Quarantine beats silent drop.** Bad rows are stored with reason codes.
   Dropping them would make row counts look clean while hiding source defects.
2. **MERGE has a stale guardrail.** An update wins only when
   `source.updated_at > target.updated_at`. Equal timestamps are rejected, so
   a replayed batch changes nothing.
3. **Current state and history are separate.** `orders_current` answers what
   is true now. `orders_history_scd2` answers what was true at a point in
   time, with one current row per order and zero interval overlaps in both runs.
4. **Gold must reconcile to silver.** The proof fails if recognized
   revenue differs between silver and gold. The Databricks diff is 0.
5. **Genie gets an evaluation set, not a demo question.** Thirty business
   questions have expected answers, expected SQL logic, and a scoring rubric.
   Genie scored 23.5 of 30. Two failures came from missing evidence tables.
6. **Liquid clustering gets a protocol, not a claim.** The notebook records
   query shape, elapsed time, and table detail. Small Free Edition data can
   prove the method. It cannot prove a production speedup.
7. **Deployment is code, with a warning label.** Bundle YAML is included and
   parsed locally. `databricks bundle validate` and deploy still need to run
   against the workspace before anyone calls it deployed.

## Run the local proof

No third-party packages are required.

```bash
python scripts/run_local_proof.py --results-dir results
python -m unittest discover -s tests -v
```

The proof engine writes:

- `results/results.json`, machine-readable metrics and Genie expected answers
- `results/results.md`, a short human-readable results table

## Deploy to Databricks Free Edition

Target catalog: `nikhil_lab`. Target schemas: `bronze`, `silver`, `gold`.
Use serverless compute and synthetic data only.

Manual run order:

1. Import `notebooks/00_setup_synthetic_bronze.py` and run it.
2. Import `notebooks/01_silver_quality_quarantine.py` and run it.
3. Import `notebooks/02_delta_merge_scd2.py` and run it.
4. Import `notebooks/03_gold_metrics_liquid_clustering.py` and run it.
5. Import `notebooks/04_genie_eval_dashboard_queries.py` and run it.
6. Compare every printed check with `results/databricks-run-2026-12-21.md`.
   Investigate any difference before quoting a number.
7. Create the Genie Agent on gold tables and views, run the 30 evaluation
   questions, and save generated SQL, answers, scores, and failure notes.
8. Only then capture screenshots for GitHub and LinkedIn.

Bundle path, after manual proof:

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
```

Bundle deploy is not run yet. The workspace host must come from a Databricks
CLI profile, not from a committed secret or personal URL.

Full run order, screenshot list, quota guardrails, and cleanup steps are in
`docs/runbook.md`.

## Repo map

```text
.
|-- README.md
|-- databricks.yml
|-- docs/
|   |-- assets/architecture.svg
|   `-- runbook.md
|-- evals/genie_questions.json
|-- notebooks/
|   |-- 00_setup_synthetic_bronze.py
|   |-- 01_silver_quality_quarantine.py
|   |-- 02_delta_merge_scd2.py
|   |-- 03_gold_metrics_liquid_clustering.py
|   `-- 04_genie_eval_dashboard_queries.py
|-- pipelines/orders_pipeline.py
|-- resources/
|   |-- lakehouse_job.yml
|   `-- orders_pipeline.yml
|-- results/
|   |-- databricks-run-2026-12-21.json
|   |-- databricks-run-2026-12-21.md
|   |-- results.json
|   `-- results.md
|-- scripts/
|   |-- make_architecture_gif.py
|   `-- run_local_proof.py
|-- sql/
|   |-- 01_unity_catalog_governance.sql
|   |-- 02_delta_merge_scd2.sql
|   `-- 03_gold_views_liquid_clustering.sql
|-- src/lakehouse_reliability_lab/
|   |-- cli.py
|   `-- engine.py
`-- tests/test_engine.py
```

## Failure modes covered

- Exact duplicate bronze rows
- Null customer, missing order id, negative quantity, invalid region, and
  discount outside the allowed range
- Late and out-of-order updates
- Stale replay after a newer update has landed
- Duplicate update replay after a successful MERGE
- New order arriving through the update stream
- Refund and cancellation status changes
- Optional `promo_code` schema drift
- Gold aggregate drift from silver current state
- Genie answering with the wrong revenue definition

## Tradeoffs

- The local engine models Delta and Unity Catalog behavior. It does not prove
  Databricks runtime performance, permissions, or Genie behavior.
- SCD2 history is rebuilt from initial state plus accepted updates in the lab
  notebook for clarity. At larger scale, incremental history maintenance or
  Auto CDC should be evaluated against the same interval checks.
- The pipeline source uses expectations plus a quarantine dataset. Expectations
  alone would count or drop bad rows. Quarantine keeps evidence.
- Governance SQL is marked review-before-run because Free Edition identity and
  group setup may differ from a company workspace.
- Free Edition limits shape the design: serverless compute, small warehouse,
  one active pipeline per type, and daily quota. The project is a proof lab,
  not a production platform claim.

## Roadmap after workspace proof

1. Connect dedupe and accepted update tables to Genie, rescore G22 and G23.
2. Validate and deploy the bundle, then screenshot the job graph.
3. Add a Lakeflow Designer comparison for one transform, canvas versus code.

## Author

Nikhil E, Senior AI and Data Engineer, [Databricks Certified Data Engineer
Professional](https://credentials.databricks.com/a89a9c2b-e152-4672-9576-d176e17a6712).

## License

MIT. See `LICENSE`.
