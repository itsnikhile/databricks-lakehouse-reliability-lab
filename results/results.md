# Local proof results

Evidence level: local Python simulation only. Databricks workspace run is pending.

| Check | Result |
| --- | ---: |
| Bronze order rows | 12,790 |
| Bronze update rows | 1,800 |
| Quarantined rows | 490 |
| Duplicate bronze rows removed | 300 |
| Updates applied | 1,354 |
| Updates inserted as new orders | 100 |
| Stale or duplicate updates rejected | 346 |
| Current orders | 12,100 |
| SCD2 history rows | 13,454 |
| SCD2 current rows | 12,100 |
| SCD2 interval overlaps | 0 |
| Gold daily rows | 4,807 |
| Silver recognized net revenue | 4,164,073.60 |
| Gold recognized net revenue | 4,164,073.60 |
| Recognized revenue reconciliation diff | 0.00 |
| Genie expected answers | 37 |

## Boolean checks

- one_current_history_row_per_order: true
- no_scd2_interval_overlaps: true
- recognized_revenue_reconciles: true
- net_revenue_reconciles: true
- all_designed_bad_rows_quarantined: true

## Quarantine reasons

- discount_out_of_range: 60
- invalid_region: 90
- missing_customer_id: 180
- missing_order_id: 40
- non_positive_quantity: 120
