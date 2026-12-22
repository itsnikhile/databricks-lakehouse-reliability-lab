# Dashboard and Genie Evaluation, Dec 21, 2026

## Dashboard

AI/BI dashboard `Lakehouse Reliability Lab` was created and published in Databricks Free Edition with embedded credentials, no subscribers notified, not shared externally.

Datasets: `nikhil_lab.gold.vw_daily_recognized_revenue`, `nikhil_lab.gold.vw_recognized_revenue_by_region`, `nikhil_lab.gold.vw_order_status_summary`.

Charts verified showing data:
- Daily recognized revenue trend, monthly bars Sep 2026 about 1.1M, Oct about 1.1M, Nov about 1.09M. View covers last 90 days.
- Recognized revenue by region, East highest about 838K.
- Order status summary, delivered 4,703, refunded 1,964, cancelled 1,849, placed about 1,870, shipped about 1,714.

## Genie Agent

Genie Agent `Lakehouse Reliability Lab Genie` connected 7 tables and views: silver orders_current, orders_quarantine, orders_history_scd2, gold daily_order_metrics, and 3 gold views.

Instruction: Recognized revenue means delivered orders only unless question says all statuses. Synthetic retail orders. Current state is silver.orders_current. Gold daily metrics already aggregates recognized revenue.

Expected answers were recomputed from Databricks tables before scoring. Local proof answers were not used.

## Score

**23.5 of 30**

- Exact: 19
- Half credit: 9, correct SQL logic, money rounded to whole dollars
- Wrong: 2

| ID | Expected | Genie | Score | Note |
|---|---:|---:|---:|---|
| G01 | 12,100 | 12,100 | 1 | Current orders |
| G02 | 3,391 | 3,391 | 1 | Unique customers |
| G03 | 2,991 | 2,991 | 1 | Repeat customers |
| G04 | 3,250,865.10 | 3,250,865 | 0.5 | Rounded |
| G05 | 9,229,673.84 | 9,229,674 | 0.5 | Rounded |
| G06 | 8,309,322.24 | 8,309,322.24 | 1 | Exact |
| G07 | 4,703 | 4,703 | 1 | Delivered |
| G08 | 1,849 | 1,849 | 1 | Cancelled |
| G09 | 1,964 | 1,964 | 1 | Refunded |
| G10 | 16.2314% | 16.23% | 1 | Refund rate |
| G11 | 691.23 | 691.23 | 1 | Average recognized order value |
| G12 | East | East | 1 | Top region |
| G13 | 838,684.77 | 838,685 | 0.5 | Rounded |
| G14 | beauty | beauty | 1 | Top category |
| G15 | 668,470.07 | 668,470 | 0.5 | Rounded |
| G16 | 2026-09-23 | 2026-09-23 | 1 | Best date |
| G17 | 37,760.27 | 37,760 | 0.5 | Rounded |
| G18 | 1,096,763.42 | 1,096,763 | 0.5 | Last 30 order days, rounded |
| G19 | 1,611 | 1,611 | 1 | Delivered last 30 order days |
| G20 | 4,834 | 4,834 | 1 | Gold rows |
| G21 | 490 | 490 | 1 | Quarantined |
| G22 | 300 | 40 | 0 | Dedupe evidence tables not connected |
| G23 | 330 | 0 | 0 | Accepted updates table not connected |
| G24 | 13,470 | 13,470 | 1 | SCD2 history |
| G25 | 12,100 | 12,100 | 1 | SCD2 current |
| G26 | 838,684.77 | 838,685 | 0.5 | East, rounded |
| G27 | 796,360.37 | 796,360 | 0.5 | West, rounded |
| G28 | 4,052 | 4,052 | 1 | Web orders |
| G29 | 4,035 | 4,035 | 1 | Mobile orders |
| G30 | 648,651.45 | 648,651 | 0.5 | Electronics, rounded |

## Failure lesson

G22 and G23 failed because Genie did not have bronze, deduped, or accepted update evidence tables. Genie can only answer what connected tables prove. Adding `silver.orders_valid_deduped`, `silver.accepted_order_updates`, and bronze update tables is the next fix, then rescore those two questions.

## Count note

Rechecked in SQL after scoring. Table and view match exactly: cancelled 1,849, delivered 4,703, placed 1,870, refunded 1,964, shipped 1,714. Region revenue: Central 790,067.62, East 838,684.77, South 825,252.08, West 796,360.78. Earlier notebook summary counts and region split were transcription errors. Total orders 12,100 and recognized revenue 3,250,865.10 were correct.
