-- Unity Catalog governance examples for nikhil_lab.
-- REVIEW BEFORE RUN: Free Edition users, groups, and service principals may
-- differ from a company workspace. Replace principal names only after checking
-- the workspace identity setup. Do not grant broad access to prove a screenshot.

-- Example read access for an analyst group on gold only.
-- GRANT USE CATALOG ON CATALOG nikhil_lab TO `data_analysts`;
-- GRANT USE SCHEMA ON SCHEMA nikhil_lab.gold TO `data_analysts`;
-- GRANT SELECT ON SCHEMA nikhil_lab.gold TO `data_analysts`;

-- Example engineer access on silver and gold.
-- GRANT USE CATALOG ON CATALOG nikhil_lab TO `data_engineers`;
-- GRANT USE SCHEMA ON SCHEMA nikhil_lab.silver TO `data_engineers`;
-- GRANT USE SCHEMA ON SCHEMA nikhil_lab.gold TO `data_engineers`;
-- GRANT SELECT, MODIFY ON SCHEMA nikhil_lab.silver TO `data_engineers`;
-- GRANT SELECT, MODIFY ON SCHEMA nikhil_lab.gold TO `data_engineers`;

-- Row filter example. Review group names and function ownership first.
-- CREATE OR REPLACE FUNCTION nikhil_lab.gold.region_filter(region STRING)
-- RETURN IF(IS_ACCOUNT_GROUP_MEMBER('data_engineers'), TRUE, region = 'East');
--
-- ALTER TABLE nikhil_lab.gold.daily_order_metrics
-- SET ROW FILTER nikhil_lab.gold.region_filter ON (region);

-- Column mask example for a customer identifier in a silver table.
-- CREATE OR REPLACE FUNCTION nikhil_lab.silver.mask_customer(customer_id STRING)
-- RETURN IF(IS_ACCOUNT_GROUP_MEMBER('data_engineers'), customer_id, '***masked***');
--
-- ALTER TABLE nikhil_lab.silver.orders_current
-- ALTER COLUMN customer_id SET MASK nikhil_lab.silver.mask_customer;

-- Verification queries after any approved grant change.
SHOW GRANTS ON CATALOG nikhil_lab;
SHOW GRANTS ON SCHEMA nikhil_lab.gold;
