# Databricks workspace run, Dec 21, 2026

Evidence level: Databricks Free Edition, serverless compute, synthetic data
only. Notebooks 00 to 04 ran in order in catalog `nikhil_lab`.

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

Quarantine reasons: missing_customer_id 180, non_positive_quantity 120,
invalid_region 90, discount_out_of_range 60, missing_order_id 40.

Liquid clustering was verified in table detail with clustering columns
`order_date` and `region`, and no partition columns.

One benchmark run printed region_date_filter 1835.24 ms, category_rollup
477.30 ms, and channel_refund_rate 452.95 ms. These are single run timings
on small Free Edition data. They prove the measurement protocol, not a
production speedup.

Catalog Explorer verification after the run: bronze 2 tables, silver 7
objects, gold 5 objects.

Not run yet: Genie Agent scoring, dashboard creation, Lakeflow Job deploy,
Lakeflow pipeline deploy, governance SQL, and bundle validate or deploy.
