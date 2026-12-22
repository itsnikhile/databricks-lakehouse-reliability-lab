# Lakeflow pipeline run, Dec 21, 2026

Pipeline `orders-reliability-pipeline-dev` was created directly through the
Pipelines API and run once in Databricks Free Edition, serverless, triggered.
Outputs go to `nikhil_lab.pipeline`, separate from notebook-owned silver and
gold tables. Schema was created before deploy, and notebook 00 also creates
it for fresh setups.

- Pipeline ID: 9c898706-b862-4937-9243-55724be7bc36
- Update ID: 1e17a63a-6776-4123-9a85-6dfa56071cb3
- Result: COMPLETED
- Tables verified in nikhil_lab.pipeline:
  - daily_order_metrics, materialized view
  - orders_quarantine, materialized view
  - orders_valid_deduped, materialized view
- First update failed because the library path pointed at a .py file that did
  not exist in the workspace. Fixed to the imported notebook path, reran,
  completed. Serverless pipelines require Advanced edition.

## Row counts, queried Dec 21, 2026

- pipeline.orders_quarantine: 490
- pipeline.orders_valid_deduped: 12,000
- pipeline.daily_order_metrics: 4,834, same as gold daily rows
